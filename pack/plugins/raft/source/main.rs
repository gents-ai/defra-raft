//! Foreground Afterburner (`.afb`) WASM plugin for `gents/raft`.
//! Uses the `{argv, options}` command-tool contract so Gents's `script` JS API
//! automatically exposes chained calls:
//!   await tools.raft.kv.cas("swarm-a", "release", "v2", {request_id, expected_version: 1})
//!   await tools.raft.lock.acquire("swarm-a", "deploy", {request_id, holder_did, ttl_ticks: 30000})
//!   await tools.raft.cluster.tune("swarm-a", {request_id, tick_ms: 25, heartbeat_interval_ticks: 2})
//!
//! Writes route directly to the sibling `raft_actor` background WASM actor via
//! pack-scoped `actor_calls` RPC (zero `RaftCommand` documents in DefraDB);
//! reads query the projected DefraDB view collections directly via `data_calls`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{self, Read};

use serde_json::{json, Map, Value};

const TASK_FIELDS: &[&str] = &[
    "group_id",
    "task_id",
    "queue",
    "payload",
    "status",
    "holder_did",
    "fencing_token",
    "lease_expires_at_tick",
    "attempts",
    "result",
];

const CONFIG_FIELDS: &[&str] = &[
    "group_id",
    "tick_ms",
    "election_timeout_min_ticks",
    "election_timeout_max_ticks",
    "heartbeat_interval_ticks",
    "snapshot_threshold_entries",
    "max_entries_per_append",
    "max_append_bytes",
    "snapshot_chunk_bytes",
];

fn main() {
    let mut raw = String::new();
    if io::stdin().read_to_string(&mut raw).is_err() {
        println!("{}", json!({"error": "failed reading plugin stdin"}));
        return;
    }
    let input: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));
    println!("{}", handle(&input).unwrap_or_else(|e| e));
}

fn canonical_action(argv: &[String]) -> (&'static str, &[String]) {
    let a0 = argv.first().map(String::as_str).unwrap_or("help");
    let a1 = argv.get(1).map(String::as_str).unwrap_or("");
    let rest = argv.get(2..).unwrap_or(&[]);
    match (a0, a1) {
        ("help", _) => ("help", &[]),
        ("cluster", "peers") | ("list", "peers") | ("peers", "list") => ("cluster_peers", rest),
        ("cluster", "create") | ("create", "cluster") => ("cluster_create", rest),
        ("cluster", "config") | ("config", "cluster") => ("cluster_config", rest),
        ("cluster", "tune") | ("tune", "cluster") => ("group_tune", rest),
        ("cluster", "add-voter") | ("cluster", "add_voter") => ("conf_add_voter", rest),
        ("cluster", "add-learner") | ("cluster", "add_learner") => ("conf_add_learner", rest),
        ("cluster", "promote") | ("cluster", "promote-learner") | ("cluster", "promote_learner") => ("conf_promote_learner", rest),
        ("cluster", "remove-member") | ("cluster", "remove_member") => ("conf_remove_member", rest),
        ("cluster", "transfer-leader") | ("cluster", "transfer_leader") => ("transfer_leader", rest),
        ("cluster", "status") | ("cluster", "inspect") | ("inspect", "cluster") => ("cluster_status", rest),
        ("status", _) => ("cluster_status", argv.get(1..).unwrap_or(&[])),
        ("kv", "get") | ("get", "kv") => ("kv_get", rest),
        ("kv", "put") | ("put", "kv") => ("kv_put", rest),
        ("kv", "cas") | ("cas", "kv") => ("kv_cas", rest),
        ("kv", "del") | ("kv", "delete") | ("delete", "kv") | ("del", "kv") => ("kv_delete", rest),
        ("lock", "status") | ("lock", "inspect") | ("inspect", "lock") => ("lock_status", rest),
        ("lock", "acquire") | ("acquire", "lock") => ("lock_acquire", rest),
        ("lock", "renew") | ("renew", "lock") => ("lock_renew", rest),
        ("lock", "release") | ("release", "lock") => ("lock_release", rest),
        ("barrier", "arrive") | ("arrive", "barrier") => ("barrier_arrive", rest),
        ("vote", "propose") | ("propose", "vote") => ("vote_propose", rest),
        ("vote", "cast") | ("cast", "vote") => ("vote_cast", rest),
        ("queue", "enqueue") | ("enqueue", "task") => ("queue_enqueue", rest),
        ("queue", "claim") | ("claim", "task") => ("queue_claim", rest),
        ("queue", "heartbeat") | ("heartbeat", "task") => ("queue_heartbeat", rest),
        ("queue", "ack") | ("ack", "task") => ("queue_ack", rest),
        ("queue", "nack") | ("nack", "task") => ("queue_nack", rest),
        ("queue", "fail") | ("fail", "task") => ("queue_fail", rest),
        ("queue", "inspect") | ("queue", "status") | ("inspect", "task") => ("queue_inspect", rest),
        ("queue", "list") | ("list", "tasks") => ("queue_list", rest),
        ("recovery", "inspect") | ("inspect", "recovery") => ("recovery_inspect", rest),
        ("recovery", "checkpoint") | ("checkpoint", "recovery") | ("anchor", "checkpoint") => ("recovery_checkpoint", rest),
        ("recovery", "reconcile") | ("reconcile", "recovery") => ("recovery_reconcile", rest),
        _ => ("unknown", argv),
    }
}

fn json_str<'a>(v: &'a Value, k: &str) -> &'a str {
    v.get(k).and_then(Value::as_str).unwrap_or("")
}

fn json_u64(v: &Value, k: &str) -> u64 {
    v.get(k).and_then(Value::as_u64).unwrap_or(0)
}

fn query_view(
    input: &Value,
    collection: &str,
    filter: Value,
    limit: u32,
    fields: &[&str],
    reduce: impl FnOnce(&[Value]) -> Value,
) -> Value {
    if let Some(raw) = input
        .get("data_results")
        .and_then(Value::as_object)
        .and_then(|map| map.get("q1"))
    {
        if let Some(err) = raw.get("error") {
            return json!({ "error": err });
        }
        let rows = raw
            .get("result")
            .and_then(|r| r.get("rows"))
            .or_else(|| raw.get("rows"))
            .and_then(Value::as_array)
            .or_else(|| raw.as_array())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        return reduce(rows);
    }
    json!({
        "data_calls": {
            "requests": [{
                "id": "q1",
                "query": {
                    "collection": collection,
                    "filter": filter,
                    "limit": limit.clamp(1, 256),
                    "fields": fields
                }
            }]
        }
    })
}

fn task_row_rank(r: &Value) -> (u8, u64, u64) {
    let status_rank = match json_str(r, "status") {
        "completed" | "failed" => 3,
        "claimed" => 2,
        "pending" => 1,
        _ => 0,
    };
    (status_rank, json_u64(r, "fencing_token"), json_u64(r, "attempts"))
}

fn err_help(msg: impl Into<String>) -> Value {
    json!({ "error": msg.into(), "next_call": { "argv": ["help"] } })
}

fn require_nonempty(val: &str, field: &str) -> Result<(), Value> {
    if val.trim().is_empty() {
        Err(err_help(format!("missing required non-empty `{field}`")))
    } else {
        Ok(())
    }
}

fn pos_or_opt(args: &[String], idx: usize, opts: &Map<String, Value>, field: &str) -> String {
    args.get(idx)
        .cloned()
        .or_else(|| opts.get(field).and_then(Value::as_str).map(str::to_owned))
        .unwrap_or_default()
}

fn opt_str(opts: &Map<String, Value>, field: &str) -> String {
    opts.get(field).and_then(Value::as_str).unwrap_or("").to_owned()
}

fn opt_u64(opts: &Map<String, Value>, field: &str, default: u64) -> u64 {
    opts.get(field).and_then(Value::as_u64).unwrap_or(default)
}

fn opt_json_str(opts: &Map<String, Value>, field: &str) -> String {
    opts.get(field)
        .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
        .unwrap_or_default()
}

fn handle(input: &Value) -> Result<Value, Value> {
    let argv: Vec<String> = input
        .get("argv")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
        .unwrap_or_default();
    let opts = input
        .get("options")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let (action, args) = canonical_action(&argv);
    let pos = |idx, field| pos_or_opt(args, idx, &opts, field);
    let group_id = pos(0, "group_id");

    let out = match action {
        "help" => json!({
            "answer": "etcdctl-style Raft commands (`{argv, options}`): cluster peers|create|status|config|tune|add-voter|add-learner|promote|remove-member|transfer-leader, recovery inspect|checkpoint|reconcile, kv get|put|cas|del, lock status|acquire|renew|release, queue enqueue|claim|heartbeat|ack|nack|fail|inspect|list, barrier arrive, vote propose|cast. Writes execute synchronously via sibling `raft_actor` RPC; actor DID options default to caller_did when omitted.",
            "next_call": { "argv": ["cluster", "peers"] }
        }),
        "cluster_peers" => query_view(
            input,
            "RaftPeer",
            json!({}),
            64,
            &["name", "peer_did", "p2p_addr", "status"],
            |rows| {
                let by_did: BTreeMap<&str, Value> = rows
                    .iter()
                    .filter_map(|r| r.get("peer_did").and_then(Value::as_str).map(|d| (d, r.clone())))
                    .collect();
                json!({ "peers": by_did.into_values().collect::<Vec<_>>() })
            },
        ),
        "cluster_status" => {
            require_nonempty(&group_id, "group_id")?;
            query_view(
                input,
                "RaftGroupStatus",
                json!({ "group_id": { "_eq": group_id } }),
                64,
                &[
                    "group_id", "self_did", "role", "term", "leader_did",
                    "commit_index", "applied_index", "voters_json", "learners_json",
                ],
                |rows| {
                    let best = rows
                        .iter()
                        .max_by_key(|r| (json_u64(r, "term"), json_u64(r, "commit_index"), json_u64(r, "applied_index")))
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({ "status": best })
                },
            )
        }
        "cluster_config" => {
            require_nonempty(&group_id, "group_id")?;
            query_view(
                input,
                "RaftGroupConfig",
                json!({ "group_id": { "_eq": group_id } }),
                16,
                CONFIG_FIELDS,
                |rows| json!({ "config": rows.last().cloned().unwrap_or(Value::Null) }),
            )
        }
        "kv_get" => {
            let key = pos(1, "key");
            require_nonempty(&group_id, "group_id")?;
            require_nonempty(&key, "key")?;
            query_view(
                input,
                "RaftKvView",
                json!({ "group_id": { "_eq": group_id }, "key": { "_eq": key } }),
                64,
                &["group_id", "key", "value", "version"],
                |rows| {
                    let best = rows.iter().max_by_key(|r| json_u64(r, "version")).cloned().unwrap_or(Value::Null);
                    json!({ "entry": best })
                },
            )
        }
        "lock_status" => {
            let name = pos(1, "name");
            require_nonempty(&group_id, "group_id")?;
            require_nonempty(&name, "name")?;
            query_view(
                input,
                "RaftLeaseView",
                json!({ "group_id": { "_eq": group_id }, "name": { "_eq": name } }),
                64,
                &["group_id", "name", "holder_did", "fencing_token", "expires_at_tick"],
                |rows| {
                    let best = rows
                        .iter()
                        .max_by_key(|r| {
                            (
                                json_u64(r, "fencing_token"),
                                json_u64(r, "expires_at_tick"),
                                usize::from(json_str(r, "holder_did").is_empty()),
                            )
                        })
                        .filter(|r| !json_str(r, "holder_did").is_empty())
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({ "lease": best })
                },
            )
        }
        "queue_inspect" => {
            let task_id = pos(1, "task_id");
            require_nonempty(&group_id, "group_id")?;
            require_nonempty(&task_id, "task_id")?;
            query_view(
                input,
                "RaftTaskView",
                json!({ "group_id": { "_eq": group_id }, "task_id": { "_eq": task_id } }),
                64,
                TASK_FIELDS,
                |rows| json!({ "task": rows.iter().max_by_key(|r| task_row_rank(r)).cloned().unwrap_or(Value::Null) }),
            )
        }
        "queue_list" => {
            require_nonempty(&group_id, "group_id")?;
            let queue = pos(1, "queue");
            let limit = opt_u64(&opts, "limit", 256).clamp(1, 256) as u32;
            let filter = if queue.is_empty() {
                json!({ "group_id": { "_eq": group_id } })
            } else {
                json!({ "group_id": { "_eq": group_id }, "queue": { "_eq": queue } })
            };
            query_view(input, "RaftTaskView", filter, limit, TASK_FIELDS, |rows| {
                let mut best: BTreeMap<&str, Value> = BTreeMap::new();
                for r in rows {
                    if let Some(tid) = r.get("task_id").and_then(Value::as_str) {
                        if best.get(tid).is_none_or(|cur| task_row_rank(r) >= task_row_rank(cur)) {
                            best.insert(tid, r.clone());
                        }
                    }
                }
                json!({ "tasks": best.into_values().collect::<Vec<_>>() })
            })
        }
        "recovery_inspect" => {
            require_nonempty(&group_id, "group_id")?;
            query_view(
                input,
                "RaftCheckpoint",
                json!({ "group_id": { "_eq": group_id } }),
                256,
                &["group_id", "checkpoint_id", "parent_checkpoint_id", "term", "last_index", "voters_json", "state_sha256"],
                |rows| analyze_checkpoint_rows(&group_id, rows),
            )
        }
        write_op => {
            let cmd = build_write_command(write_op, &argv, args, &opts)?;
            submit_command(input, &group_id, &opts, cmd)?
        }
    };
    Ok(out)
}

fn build_write_command(
    action: &str,
    argv: &[String],
    args: &[String],
    opts: &Map<String, Value>,
) -> Result<Value, Value> {
    let pos = |idx, field| pos_or_opt(args, idx, opts, field);
    let body = match action {
        "cluster_create" => {
            let mut body = Map::from_iter([
                ("op".into(), Value::String("cluster_create".into())),
                ("voters".into(), opts.get("voters").cloned().unwrap_or(Value::Null)),
            ]);
            if let Some(peer_addrs) = opts.get("peer_addrs").filter(|v| v.is_object()) {
                body.insert("peer_addrs".into(), peer_addrs.clone());
            }
            Value::Object(body)
        }
        "conf_add_voter" | "conf_add_learner" | "conf_promote_learner" | "conf_remove_member" => {
            let target_did = pos(1, "target_did");
            require_nonempty(&target_did, "target_did")?;
            let cc_action = match action {
                "conf_add_voter" => "add_voter",
                "conf_add_learner" => "add_learner",
                "conf_promote_learner" => "promote_learner",
                _ => "remove_member",
            };
            let mut body = Map::from_iter([
                ("op".into(), Value::String("conf_change".into())),
                ("action".into(), Value::String(cc_action.into())),
                ("target_did".into(), Value::String(target_did)),
            ]);
            let target_addr = pos(2, "target_addr");
            if !target_addr.is_empty() {
                body.insert("target_addr".into(), Value::String(target_addr));
            }
            Value::Object(body)
        }
        "transfer_leader" => {
            let target_did = pos(1, "target_did");
            require_nonempty(&target_did, "target_did")?;
            json!({ "op": "transfer_leader", "target_did": target_did })
        }
        "group_tune" => {
            let mut body = Map::from_iter([("op".into(), Value::String("group_tune".into()))]);
            for &field in &CONFIG_FIELDS[1..] {
                if let Some(val) = opts.get(field) {
                    let n = val.as_u64().ok_or_else(|| json!({ "error": format!("`options.{field}` must be a non-negative integer") }))?;
                    body.insert(field.into(), json!(n));
                }
            }
            Value::Object(body)
        }
        "kv_put" | "kv_cas" | "kv_delete" => {
            let key = pos(1, "key");
            require_nonempty(&key, "key")?;
            match action {
                "kv_put" => json!({ "op": "kv_put", "key": key, "value": pos(2, "value") }),
                "kv_cas" => json!({ "op": "kv_cas", "key": key, "value": pos(2, "value"), "expected_version": opt_u64(opts, "expected_version", 0) }),
                _ => {
                    let expected_version = match opts.get("expected_version") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(v.as_u64().ok_or_else(|| json!({ "error": "`options.expected_version` must be a non-negative integer" }))?),
                    };
                    json!({ "op": "kv_delete", "key": key, "expected_version": expected_version })
                }
            }
        }
        "lock_acquire" => json!({
            "op": "lock_acquire", "name": pos(1, "name"), "holder_did": opt_str(opts, "holder_did"),
            "ttl_ticks": opt_u64(opts, "ttl_ticks", 30_000), "now_tick": opt_u64(opts, "now_tick", 0)
        }),
        "lock_renew" => json!({
            "op": "lock_renew", "name": pos(1, "name"), "holder_did": opt_str(opts, "holder_did"),
            "fencing_token": opt_u64(opts, "fencing_token", 0), "ttl_ticks": opt_u64(opts, "ttl_ticks", 30_000),
            "now_tick": opt_u64(opts, "now_tick", 0)
        }),
        "lock_release" => json!({
            "op": "lock_release", "name": pos(1, "name"), "holder_did": opt_str(opts, "holder_did"),
            "fencing_token": opt_u64(opts, "fencing_token", 0)
        }),
        "barrier_arrive" => json!({
            "op": "barrier_arrive", "name": pos(1, "name"), "participant_did": opt_str(opts, "participant_did"),
            "payload": opt_str(opts, "payload"), "required_count": opt_u64(opts, "required_count", 1)
        }),
        "vote_propose" => json!({
            "op": "vote_propose", "proposal_id": pos(1, "proposal_id"), "proposer_did": opt_str(opts, "proposer_did"),
            "threshold": opt_u64(opts, "threshold", 1), "payload": opt_str(opts, "payload")
        }),
        "vote_cast" => json!({
            "op": "vote_cast", "proposal_id": pos(1, "proposal_id"), "voter_did": opt_str(opts, "voter_did"),
            "approve": opts.get("approve").and_then(Value::as_bool).unwrap_or(false)
        }),
        "queue_enqueue" => json!({ "op": "task_enqueue", "task_id": pos(2, "task_id"), "queue": pos(1, "queue"), "payload": opt_json_str(opts, "payload") }),
        "queue_claim" => json!({
            "op": "task_claim", "queue": pos(1, "queue"), "worker_did": opt_str(opts, "worker_did"),
            "ttl_ticks": opt_u64(opts, "ttl_ticks", 30_000), "now_tick": opt_u64(opts, "now_tick", 0)
        }),
        "queue_heartbeat" => json!({
            "op": "task_heartbeat", "task_id": pos(1, "task_id"), "worker_did": opt_str(opts, "worker_did"),
            "fencing_token": opt_u64(opts, "fencing_token", 0), "ttl_ticks": opt_u64(opts, "ttl_ticks", 30_000),
            "now_tick": opt_u64(opts, "now_tick", 0)
        }),
        "queue_ack" => json!({
            "op": "task_ack", "task_id": pos(1, "task_id"), "worker_did": opt_str(opts, "worker_did"),
            "fencing_token": opt_u64(opts, "fencing_token", 0), "result": opt_json_str(opts, "result")
        }),
        "queue_nack" => json!({
            "op": "task_nack", "task_id": pos(1, "task_id"), "worker_did": opt_str(opts, "worker_did"),
            "fencing_token": opt_u64(opts, "fencing_token", 0)
        }),
        "queue_fail" => json!({
            "op": "task_fail", "task_id": pos(1, "task_id"), "worker_did": opt_str(opts, "worker_did"),
            "fencing_token": opt_u64(opts, "fencing_token", 0), "error": opt_json_str(opts, "error")
        }),
        "recovery_checkpoint" => json!({ "op": "recovery_checkpoint" }),
        "recovery_reconcile" => json!({
            "op": "recovery_reconcile",
            "head_a_id": opts.get("head_a_id").and_then(Value::as_str).map(str::to_owned),
            "head_b_id": opts.get("head_b_id").and_then(Value::as_str).map(str::to_owned)
        }),
        _ => return Err(err_help(format!("unknown raft command `{}`", argv.join(" ")))),
    };
    Ok(body)
}

fn submit_command(
    input: &Value,
    group_id: &str,
    opts: &Map<String, Value>,
    cmd: Value,
) -> Result<Value, Value> {
    require_nonempty(group_id, "group_id")?;
    let request_id = opts
        .get("request_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| err_help("missing required unique `options.request_id` for Raft command submission"))?;
    if let Some(raw) = input
        .get("actor_results")
        .and_then(Value::as_object)
        .and_then(|map| map.get("c1"))
    {
        if raw.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(raw
                .get("payload")
                .cloned()
                .unwrap_or_else(|| json!({ "status": "committed", "group_id": group_id, "request_id": request_id })));
        }
        let msg = raw
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("raft_actor call failed");
        return Ok(json!({ "error": msg }));
    }
    Ok(json!({
        "actor_calls": {
            "requests": [{
                "id": "c1",
                "actor": "raft_actor",
                "payload": {
                    "group_id": group_id,
                    "request_id": request_id,
                    "command": cmd
                }
            }]
        }
    }))
}

fn analyze_checkpoint_rows(group_id: &str, rows: &[Value]) -> Value {
    let mut parents: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut checkpoints: Vec<Value> = Vec::new();
    for row in rows {
        let Some(cid) = row.get("checkpoint_id").and_then(Value::as_str) else { continue };
        if parents.contains_key(cid) {
            continue;
        }
        let ps = json_str(row, "parent_checkpoint_id")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        parents.insert(cid.to_owned(), ps);
        checkpoints.push(row.clone());
    }
    let referenced: BTreeSet<&str> = parents.values().flatten().map(String::as_str).collect();
    let heads: Vec<String> = parents
        .keys()
        .filter(|id| !referenced.contains(id.as_str()))
        .cloned()
        .collect();

    let ancestors_of = |start: &str| -> Vec<String> {
        let (mut out, mut visited, mut q) = (Vec::new(), BTreeSet::new(), VecDeque::from([start.to_owned()]));
        while let Some(cur) = q.pop_front() {
            if !visited.insert(cur.clone()) {
                continue;
            }
            if let Some(ps) = parents.get(&cur) {
                q.extend(ps.iter().cloned());
            }
            out.push(cur);
        }
        out
    };

    let (kind, head_ids, lca_id) = match heads.as_slice() {
        [] if parents.is_empty() => ("empty", Vec::new(), None),
        [] => ("forked", parents.keys().cloned().collect(), None),
        [single] => ("linear", vec![single.clone()], None),
        [h1, h2, ..] => {
            let anc_b: BTreeSet<String> = ancestors_of(h2).into_iter().collect();
            let lca = ancestors_of(h1).into_iter().find(|id| anc_b.contains(id));
            ("forked", heads.clone(), lca)
        }
    };
    json!({
        "group_id": group_id,
        "lineage": { "kind": kind, "head_ids": head_ids, "lca_id": lca_id },
        "checkpoints": checkpoints
    })
}
