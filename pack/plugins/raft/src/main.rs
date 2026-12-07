//! Pure document-driven Afterburner (`.afb`) WASM plugin for `gents/defra_raft`.
//! Uses the `{argv, options}` command-tool contract so Gents's `script` JS API
//! automatically exposes chained calls:
//!   await tools.raft.kv.cas("swarm-a", "release", "v2", {expected_version: 1})
//!   await tools.raft.lock.acquire("swarm-a", "deploy", {holder_did, ttl_ticks: 50, now_tick: 10})
//!   await tools.raft.acquire.lock("swarm-a", "deploy", {holder_did, ttl_ticks: 50, now_tick: 10})
//!
//! Zero sidecars, zero HTTP, zero raw sockets: reads local non-`@branchable`
//! DefraDB views via `data_calls` and submits commands via deferred `writes`.

use std::io::{self, Read};

use serde_json::{json, Map, Value};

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
    match (a0, a1) {
        ("help", _) => ("help", &[]),
        ("cluster", "status") | ("cluster", "inspect") | ("inspect", "cluster") | ("status", _) => {
            if a0 == "status" {
                ("cluster_status", &argv[1..])
            } else {
                ("cluster_status", &argv[2..])
            }
        }
        ("command", "status") | ("inspect", "command") => ("command_status", &argv[2..]),
        ("kv", "get") | ("get", "kv") => ("kv_get", &argv[2..]),
        ("kv", "put") | ("put", "kv") => ("kv_put", &argv[2..]),
        ("kv", "cas") | ("cas", "kv") => ("kv_cas", &argv[2..]),
        ("kv", "del") | ("kv", "delete") | ("delete", "kv") | ("del", "kv") => {
            ("kv_delete", &argv[2..])
        }
        ("lock", "status") | ("lock", "inspect") | ("inspect", "lock") => {
            ("lock_status", &argv[2..])
        }
        ("lock", "acquire") | ("acquire", "lock") => ("lock_acquire", &argv[2..]),
        ("lock", "renew") | ("renew", "lock") => ("lock_renew", &argv[2..]),
        ("lock", "release") | ("release", "lock") => ("lock_release", &argv[2..]),
        ("barrier", "arrive") | ("arrive", "barrier") => ("barrier_arrive", &argv[2..]),
        ("vote", "propose") | ("propose", "vote") => ("vote_propose", &argv[2..]),
        ("vote", "cast") | ("cast", "vote") => ("vote_cast", &argv[2..]),
        _ => ("unknown", argv),
    }
}

fn handle(input: &Value) -> Value {
    let argv: Vec<String> = input
        .get("argv")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let opts = input
        .get("options")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let data_results = input.get("data_results").and_then(Value::as_array);

    let (action, args) = canonical_action(&argv);
    match action {
        "help" => json!({
            "answer": "etcdctl-style Raft commands (`{argv, options}`): cluster status, kv get|put|cas|del, lock status|acquire|renew|release, barrier arrive, vote propose|cast, command status. Verb-first aliases (`acquire lock`, `cas kv`, `inspect cluster`) also accepted.",
            "next_call": { "argv": ["cluster", "status", "<group_id>"] }
        }),
        "cluster_status" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            if let Some(results) = data_results {
                return json!({ "status": results.first().cloned().unwrap_or(Value::Null) });
            }
            json!({
                "data_calls": [{
                    "collection": "RaftGroupStatus",
                    "filter": { "group_id": { "_eq": group_id } }
                }]
            })
        }
        "command_status" => {
            let request_id = pos_or_opt(args, 0, &opts, "request_id");
            if let Some(results) = data_results {
                return json!({ "command": results.first().cloned().unwrap_or(Value::Null) });
            }
            json!({
                "data_calls": [{
                    "collection": "RaftCommand",
                    "filter": { "request_id": { "_eq": request_id } }
                }]
            })
        }
        "kv_get" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let key = pos_or_opt(args, 1, &opts, "key");
            if let Some(results) = data_results {
                return json!({ "entry": results.first().cloned().unwrap_or(Value::Null) });
            }
            json!({
                "data_calls": [{
                    "collection": "RaftKvView",
                    "filter": { "group_id": { "_eq": group_id }, "key": { "_eq": key } }
                }]
            })
        }
        "lock_status" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let name = pos_or_opt(args, 1, &opts, "name");
            if let Some(results) = data_results {
                return json!({ "lease": results.first().cloned().unwrap_or(Value::Null) });
            }
            json!({
                "data_calls": [{
                    "collection": "RaftLeaseView",
                    "filter": { "group_id": { "_eq": group_id }, "name": { "_eq": name } }
                }]
            })
        }
        "kv_put" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let key = pos_or_opt(args, 1, &opts, "key");
            let value = pos_or_opt(args, 2, &opts, "value");
            submit_command(
                &group_id,
                &opts,
                json!({ "op": "kv_put", "key": key, "value": value }),
            )
        }
        "kv_cas" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let key = pos_or_opt(args, 1, &opts, "key");
            let value = pos_or_opt(args, 2, &opts, "value");
            let expected_version = opts
                .get("expected_version")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            submit_command(
                &group_id,
                &opts,
                json!({ "op": "kv_cas", "key": key, "value": value, "expected_version": expected_version }),
            )
        }
        "kv_delete" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let key = pos_or_opt(args, 1, &opts, "key");
            let expected_version = opts.get("expected_version").and_then(Value::as_u64);
            submit_command(
                &group_id,
                &opts,
                json!({ "op": "kv_delete", "key": key, "expected_version": expected_version }),
            )
        }
        "lock_acquire" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let name = pos_or_opt(args, 1, &opts, "name");
            submit_command(
                &group_id,
                &opts,
                json!({
                    "op": "lock_acquire",
                    "name": name,
                    "holder_did": opt_str(&opts, "holder_did"),
                    "ttl_ticks": opts.get("ttl_ticks").and_then(Value::as_u64).unwrap_or(50),
                    "now_tick": opts.get("now_tick").and_then(Value::as_u64).unwrap_or(0)
                }),
            )
        }
        "lock_renew" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let name = pos_or_opt(args, 1, &opts, "name");
            submit_command(
                &group_id,
                &opts,
                json!({
                    "op": "lock_renew",
                    "name": name,
                    "holder_did": opt_str(&opts, "holder_did"),
                    "fencing_token": opts.get("fencing_token").and_then(Value::as_u64).unwrap_or(0),
                    "ttl_ticks": opts.get("ttl_ticks").and_then(Value::as_u64).unwrap_or(50),
                    "now_tick": opts.get("now_tick").and_then(Value::as_u64).unwrap_or(0)
                }),
            )
        }
        "lock_release" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let name = pos_or_opt(args, 1, &opts, "name");
            submit_command(
                &group_id,
                &opts,
                json!({
                    "op": "lock_release",
                    "name": name,
                    "holder_did": opt_str(&opts, "holder_did"),
                    "fencing_token": opts.get("fencing_token").and_then(Value::as_u64).unwrap_or(0)
                }),
            )
        }
        "barrier_arrive" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let name = pos_or_opt(args, 1, &opts, "name");
            submit_command(
                &group_id,
                &opts,
                json!({
                    "op": "barrier_arrive",
                    "name": name,
                    "participant_did": opt_str(&opts, "participant_did"),
                    "payload": opt_str(&opts, "payload"),
                    "required_count": opts.get("required_count").and_then(Value::as_u64).unwrap_or(1)
                }),
            )
        }
        "vote_propose" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let proposal_id = pos_or_opt(args, 1, &opts, "proposal_id");
            submit_command(
                &group_id,
                &opts,
                json!({
                    "op": "vote_propose",
                    "proposal_id": proposal_id,
                    "proposer_did": opt_str(&opts, "proposer_did"),
                    "threshold": opts.get("threshold").and_then(Value::as_u64).unwrap_or(1),
                    "payload": opt_str(&opts, "payload")
                }),
            )
        }
        "vote_cast" => {
            let group_id = pos_or_opt(args, 0, &opts, "group_id");
            let proposal_id = pos_or_opt(args, 1, &opts, "proposal_id");
            submit_command(
                &group_id,
                &opts,
                json!({
                    "op": "vote_cast",
                    "proposal_id": proposal_id,
                    "voter_did": opt_str(&opts, "voter_did"),
                    "approve": opts.get("approve").and_then(Value::as_bool).unwrap_or(false)
                }),
            )
        }
        _ => json!({
            "error": format!("unknown raft command `{}`", argv.join(" ")),
            "next_call": { "argv": ["help"] }
        }),
    }
}

fn submit_command(group_id: &str, opts: &Map<String, Value>, cmd: Value) -> Value {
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
        "next_call": { "argv": ["command", "status", request_id] },
        "writes": [{
            "collection": "RaftCommand",
            "op": "create",
            "input": {
                "group_id": group_id,
                "request_id": request_id,
                "command_json": cmd.to_string(),
                "status": "pending",
                "result_json": ""
            }
        }]
    })
}

fn pos_or_opt(args: &[String], idx: usize, opts: &Map<String, Value>, field: &str) -> String {
    args.get(idx)
        .cloned()
        .or_else(|| opts.get(field).and_then(Value::as_str).map(str::to_owned))
        .unwrap_or_default()
}

fn opt_str(opts: &Map<String, Value>, field: &str) -> String {
    opts.get(field)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}
