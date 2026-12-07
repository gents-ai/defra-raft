//! Pure document-driven Afterburner (`.afb`) WASM plugin for `gents/defra_raft`.
//! Uses the `{argv, options}` command-tool contract so Gents's `script` JS API
//! automatically exposes chained calls:
//!   await tools.raft.kv.cas("swarm-a", "release", "v2", {request_id, expected_version: 1})
//!   await tools.raft.lock.acquire("swarm-a", "deploy", {request_id, holder_did, ttl_ticks: 30000})
//!   await tools.raft.cluster.tune("swarm-a", {request_id, tick_ms: 25, heartbeat_interval_ticks: 2})
//!
//! Zero sidecars, zero HTTP, zero raw sockets:
//! - Reads local non-`@branchable` DefraDB views via Gents `data_calls.requests` / `data_results`
//! - Submits commands via Gents deferred `writes` (`op: "insert"`, `fields: {...}`), with
//!   `principal_did` cryptographically stamped to `caller_did` by the Gents host.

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

const TUNE_NUMERIC_FIELDS: &[&str] = &[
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
    println!("{}", handle(&input));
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
        ("cluster", "status") | ("cluster", "inspect") | ("inspect", "cluster") => ("cluster_status", rest),
        ("status", _) => ("cluster_status", argv.get(1..).unwrap_or(&[])),
        ("command", "status") | ("inspect", "command") => ("command_status", rest),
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
    let status_rank = match r.get("status").and_then(Value::as_str) {
        Some("completed" | "failed") => 3,
        Some("claimed") => 2,
        Some("pending") => 1,
        _ => 0,
    };
    (
        status_rank,
        r.get("fencing_token").and_then(Value::as_u64).unwrap_or(0),
        r.get("attempts").and_then(Value::as_u64).unwrap_or(0),
    )
}

fn require_nonempty(val: &str, field: &str) -> Result<(), Value> {
    if val.trim().is_empty() {
        Err(json!({
            "error": format!("missing required non-empty `{field}`"),
            "next_call": { "argv": ["help"] }
        }))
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

fn handle(input: &Value) -> Value {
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
    let g = || pos_or_opt(args, 0, &opts, "group_id");

    match action {
        "help" => json!({
            "answer": "etcdctl-style Raft commands (`{argv, options}`): cluster peers|create|status|config|tune, recovery inspect|checkpoint|reconcile, kv get|put|cas|del, lock status|acquire|renew|release, queue enqueue|claim|heartbeat|ack|nack|fail|inspect|list, barrier arrive, vote propose|cast, command status. Actor DID options default to caller_did when omitted.",
            "next_call": { "argv": ["cluster", "peers"] }
        }),
        "cluster_peers" => query_view(
            input,
            "RaftPeer",
            json!({}),
            64,
            &["name", "peer_did", "p2p_addr", "status"],
            |rows| {
                let mut by_did: BTreeMap<String, Value> = BTreeMap::new();
                for r in rows {
                    if let Some(did) = r.get("peer_did").and_then(Value::as_str) {
                        by_did.insert(did.to_owned(), r.clone());
                    }
                }
                json!({ "peers": by_did.into_values().collect::<Vec<_>>() })
            },
        ),
        "cluster_status" => {
            let group_id = g();
            if let Err(err) = require_nonempty(&group_id, "group_id") {
                return err;
            }
            query_view(
                input,
                "RaftGroupStatus",
                json!({ "group_id": { "_eq": group_id } }),
                64,
                &[
                    "group_id",
                    "self_did",
                    "role",
                    "term",
                    "leader_did",
                    "commit_index",
                    "applied_index",
                    "voters_json",
                    "learners_json",
                ],
                |rows| {
                    let best = rows
                        .iter()
                        .max_by_key(|r| {
                            (
                                r.get("term").and_then(Value::as_u64).unwrap_or(0),
                                r.get("commit_index").and_then(Value::as_u64).unwrap_or(0),
                                r.get("applied_index").and_then(Value::as_u64).unwrap_or(0),
                            )
                        })
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({ "status": best })
                },
            )
        }
        "cluster_config" => {
            let group_id = g();
            if let Err(err) = require_nonempty(&group_id, "group_id") {
                return err;
            }
            query_view(
                input,
                "RaftGroupConfig",
                json!({ "group_id": { "_eq": group_id } }),
                16,
                CONFIG_FIELDS,
                |rows| json!({ "config": rows.last().cloned().unwrap_or(Value::Null) }),
            )
        }
        "command_status" => {
            let request_id = pos_or_opt(args, 0, &opts, "request_id");
            if let Err(err) = require_nonempty(&request_id, "request_id") {
                return err;
            }
            let group_id = pos_or_opt(args, 1, &opts, "group_id");
            let filter = if group_id.is_empty() {
                json!({ "request_id": { "_eq": request_id } })
            } else {
                json!({ "request_id": { "_eq": request_id }, "group_id": { "_eq": group_id } })
            };
            query_view(
                input,
                "RaftCommand",
                filter,
                16,
                &["group_id", "request_id", "principal_did", "status", "result_json"],
                |rows| {
                    let best = rows
                        .iter()
                        .find(|r| r.get("status").and_then(Value::as_str) != Some("pending"))
                        .or_else(|| rows.first())
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({ "command": best })
                },
            )
        }
        "kv_get" => {
            let (group_id, key) = (g(), pos_or_opt(args, 1, &opts, "key"));
            if let Err(err) = require_nonempty(&group_id, "group_id").and_then(|()| require_nonempty(&key, "key")) {
                return err;
            }
            query_view(
                input,
                "RaftKvView",
                json!({ "group_id": { "_eq": group_id }, "key": { "_eq": key } }),
                64,
                &["group_id", "key", "value", "version"],
                |rows| {
                    let best = rows
                        .iter()
                        .max_by_key(|r| r.get("version").and_then(Value::as_u64).unwrap_or(0))
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({ "entry": best })
                },
            )
        }
        "lock_status" => {
            let (group_id, name) = (g(), pos_or_opt(args, 1, &opts, "name"));
            if let Err(err) = require_nonempty(&group_id, "group_id").and_then(|()| require_nonempty(&name, "name")) {
                return err;
            }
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
                                r.get("fencing_token").and_then(Value::as_u64).unwrap_or(0),
                                r.get("expires_at_tick").and_then(Value::as_u64).unwrap_or(0),
                                usize::from(r.get("holder_did").and_then(Value::as_str).unwrap_or("").is_empty()),
                            )
                        })
                        .filter(|r| !r.get("holder_did").and_then(Value::as_str).unwrap_or("").is_empty())
                        .cloned()
                        .unwrap_or(Value::Null);
                    json!({ "lease": best })
                },
            )
        }
        "queue_inspect" => {
            let (group_id, task_id) = (g(), pos_or_opt(args, 1, &opts, "task_id"));
            if let Err(err) = require_nonempty(&group_id, "group_id").and_then(|()| require_nonempty(&task_id, "task_id")) {
                return err;
            }
            query_view(
                input,
                "RaftTaskView",
                json!({ "group_id": { "_eq": group_id }, "task_id": { "_eq": task_id } }),
                64,
                TASK_FIELDS,
                |rows| {
                    let best = rows.iter().max_by_key(|r| task_row_rank(r)).cloned().unwrap_or(Value::Null);
                    json!({ "task": best })
                },
            )
        }
        "queue_list" => {
            let group_id = g();
            if let Err(err) = require_nonempty(&group_id, "group_id") {
                return err;
            }
            let queue = pos_or_opt(args, 1, &opts, "queue");
            let limit = opt_u64(&opts, "limit", 256).clamp(1, 256) as u32;
            let filter = if queue.is_empty() {
                json!({ "group_id": { "_eq": group_id } })
            } else {
                json!({ "group_id": { "_eq": group_id }, "queue": { "_eq": queue } })
            };
            query_view(input, "RaftTaskView", filter, limit, TASK_FIELDS, |rows| {
                let mut best_by_id: BTreeMap<String, Value> = BTreeMap::new();
                for r in rows {
                    if let Some(tid) = r.get("task_id").and_then(Value::as_str) {
                        if best_by_id.get(tid).is_none_or(|cur| task_row_rank(r) >= task_row_rank(cur)) {
                            best_by_id.insert(tid.to_owned(), r.clone());
                        }
                    }
                }
                json!({ "tasks": best_by_id.into_values().collect::<Vec<_>>() })
            })
        }
        "recovery_inspect" => {
            let group_id = g();
            if let Err(err) = require_nonempty(&group_id, "group_id") {
                return err;
            }
            query_view(
                input,
                "RaftCheckpoint",
                json!({ "group_id": { "_eq": group_id } }),
                256,
                &[
                    "group_id",
                    "checkpoint_id",
                    "parent_checkpoint_id",
                    "term",
                    "last_index",
                    "voters_json",
                    "state_sha256",
                ],
                |rows| analyze_checkpoint_rows(&group_id, rows),
            )
        }
        "cluster_create" => submit_command(
            &g(),
            &opts,
            json!({ "op": "cluster_create", "voters": opts.get("voters").cloned().unwrap_or(Value::Null) }),
        ),
        "group_tune" => {
            let mut body = Map::new();
            body.insert("op".to_owned(), Value::String("group_tune".to_owned()));
            for &field in TUNE_NUMERIC_FIELDS {
                if let Some(val) = opts.get(field) {
                    let Some(n) = val.as_u64() else {
                        return json!({ "error": format!("`options.{field}` must be a non-negative integer") });
                    };
                    body.insert(field.to_owned(), json!(n));
                }
            }
            submit_command(&g(), &opts, Value::Object(body))
        }
        "kv_put" => {
            let (group_id, key, value) = (g(), pos_or_opt(args, 1, &opts, "key"), pos_or_opt(args, 2, &opts, "value"));
            if let Err(err) = require_nonempty(&key, "key") {
                return err;
            }
            submit_command(&group_id, &opts, json!({ "op": "kv_put", "key": key, "value": value }))
        }
        "kv_cas" => {
            let (group_id, key, value) = (g(), pos_or_opt(args, 1, &opts, "key"), pos_or_opt(args, 2, &opts, "value"));
            if let Err(err) = require_nonempty(&key, "key") {
                return err;
            }
            submit_command(
                &group_id,
                &opts,
                json!({ "op": "kv_cas", "key": key, "value": value, "expected_version": opt_u64(&opts, "expected_version", 0) }),
            )
        }
        "kv_delete" => {
            let (group_id, key) = (g(), pos_or_opt(args, 1, &opts, "key"));
            if let Err(err) = require_nonempty(&key, "key") {
                return err;
            }
            let expected_version = match opts.get("expected_version") {
                None | Some(Value::Null) => None,
                Some(v) => match v.as_u64() {
                    Some(n) => Some(n),
                    None => return json!({ "error": "`options.expected_version` must be a non-negative integer" }),
                },
            };
            submit_command(
                &group_id,
                &opts,
                json!({ "op": "kv_delete", "key": key, "expected_version": expected_version }),
            )
        }
        "lock_acquire" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "lock_acquire",
                "name": pos_or_opt(args, 1, &opts, "name"),
                "holder_did": opt_str(&opts, "holder_did"),
                "ttl_ticks": opt_u64(&opts, "ttl_ticks", 30_000),
                "now_tick": opt_u64(&opts, "now_tick", 0)
            }),
        ),
        "lock_renew" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "lock_renew",
                "name": pos_or_opt(args, 1, &opts, "name"),
                "holder_did": opt_str(&opts, "holder_did"),
                "fencing_token": opt_u64(&opts, "fencing_token", 0),
                "ttl_ticks": opt_u64(&opts, "ttl_ticks", 30_000),
                "now_tick": opt_u64(&opts, "now_tick", 0)
            }),
        ),
        "lock_release" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "lock_release",
                "name": pos_or_opt(args, 1, &opts, "name"),
                "holder_did": opt_str(&opts, "holder_did"),
                "fencing_token": opt_u64(&opts, "fencing_token", 0)
            }),
        ),
        "barrier_arrive" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "barrier_arrive",
                "name": pos_or_opt(args, 1, &opts, "name"),
                "participant_did": opt_str(&opts, "participant_did"),
                "payload": opt_str(&opts, "payload"),
                "required_count": opt_u64(&opts, "required_count", 1)
            }),
        ),
        "vote_propose" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "vote_propose",
                "proposal_id": pos_or_opt(args, 1, &opts, "proposal_id"),
                "proposer_did": opt_str(&opts, "proposer_did"),
                "threshold": opt_u64(&opts, "threshold", 1),
                "payload": opt_str(&opts, "payload")
            }),
        ),
        "vote_cast" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "vote_cast",
                "proposal_id": pos_or_opt(args, 1, &opts, "proposal_id"),
                "voter_did": opt_str(&opts, "voter_did"),
                "approve": opts.get("approve").and_then(Value::as_bool).unwrap_or(false)
            }),
        ),
        "queue_enqueue" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "task_enqueue",
                "task_id": pos_or_opt(args, 2, &opts, "task_id"),
                "queue": pos_or_opt(args, 1, &opts, "queue"),
                "payload": opt_json_str(&opts, "payload")
            }),
        ),
        "queue_claim" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "task_claim",
                "queue": pos_or_opt(args, 1, &opts, "queue"),
                "worker_did": opt_str(&opts, "worker_did"),
                "ttl_ticks": opt_u64(&opts, "ttl_ticks", 30_000),
                "now_tick": opt_u64(&opts, "now_tick", 0)
            }),
        ),
        "queue_heartbeat" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "task_heartbeat",
                "task_id": pos_or_opt(args, 1, &opts, "task_id"),
                "worker_did": opt_str(&opts, "worker_did"),
                "fencing_token": opt_u64(&opts, "fencing_token", 0),
                "ttl_ticks": opt_u64(&opts, "ttl_ticks", 30_000),
                "now_tick": opt_u64(&opts, "now_tick", 0)
            }),
        ),
        "queue_ack" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "task_ack",
                "task_id": pos_or_opt(args, 1, &opts, "task_id"),
                "worker_did": opt_str(&opts, "worker_did"),
                "fencing_token": opt_u64(&opts, "fencing_token", 0),
                "result": opt_json_str(&opts, "result")
            }),
        ),
        "queue_nack" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "task_nack",
                "task_id": pos_or_opt(args, 1, &opts, "task_id"),
                "worker_did": opt_str(&opts, "worker_did"),
                "fencing_token": opt_u64(&opts, "fencing_token", 0)
            }),
        ),
        "queue_fail" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "task_fail",
                "task_id": pos_or_opt(args, 1, &opts, "task_id"),
                "worker_did": opt_str(&opts, "worker_did"),
                "fencing_token": opt_u64(&opts, "fencing_token", 0),
                "error": opt_json_str(&opts, "error")
            }),
        ),
        "recovery_checkpoint" => submit_command(&g(), &opts, json!({ "op": "recovery_checkpoint" })),
        "recovery_reconcile" => submit_command(
            &g(),
            &opts,
            json!({
                "op": "recovery_reconcile",
                "head_a_id": opts.get("head_a_id").and_then(Value::as_str).map(str::to_owned),
                "head_b_id": opts.get("head_b_id").and_then(Value::as_str).map(str::to_owned)
            }),
        ),
        _ => json!({
            "error": format!("unknown raft command `{}`", argv.join(" ")),
            "next_call": { "argv": ["help"] }
        }),
    }
}

fn submit_command(group_id: &str, opts: &Map<String, Value>, cmd: Value) -> Value {
    if let Err(err) = require_nonempty(group_id, "group_id") {
        return err;
    }
    let Some(request_id) = opts
        .get("request_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return json!({
            "error": "missing required unique `options.request_id` for Raft command submission",
            "next_call": { "argv": ["help"] }
        });
    };
    let request_id = request_id.to_owned();
    let op = cmd.get("op").and_then(Value::as_str).unwrap_or("command");
    json!({
        "answer": format!("Submitted `{op}` (`{request_id}`) to Raft group `{group_id}`."),
        "next_call": { "argv": ["command", "status", request_id, group_id] },
        "writes": [{
            "op": "insert",
            "collection": "RaftCommand",
            "fields": {
                "group_id": group_id,
                "request_id": request_id,
                "command_json": cmd.to_string(),
                "status": "pending",
                "result_json": ""
            }
        }]
    })
}

fn analyze_checkpoint_rows(group_id: &str, rows: &[Value]) -> Value {
    let mut parents: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut checkpoints: Vec<Value> = Vec::new();
    for row in rows {
        let Some(cid) = row.get("checkpoint_id").and_then(Value::as_str) else {
            continue;
        };
        if parents.contains_key(cid) {
            continue;
        }
        let parent_list: Vec<String> = row
            .get("parent_checkpoint_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        parents.insert(cid.to_owned(), parent_list);
        checkpoints.push(row.clone());
    }
    let referenced: BTreeSet<String> = parents.values().flat_map(|ps| ps.iter().cloned()).collect();
    let heads: Vec<String> = parents
        .keys()
        .filter(|id| !referenced.contains(*id))
        .cloned()
        .collect();

    let ancestors_of = |start: &str| -> Vec<String> {
        let mut out = Vec::new();
        let mut visited = BTreeSet::new();
        let mut q = VecDeque::new();
        q.push_back(start.to_owned());
        let mut fuel = parents.len() * 4 + 4;
        while fuel > 0 {
            let Some(cur) = q.pop_front() else {
                break;
            };
            fuel -= 1;
            if !visited.insert(cur.clone()) {
                continue;
            }
            out.push(cur.clone());
            if let Some(ps) = parents.get(&cur) {
                for p in ps {
                    q.push_back(p.clone());
                }
            }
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
