use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

struct NodeProc {
    name: String,
    data_dir: PathBuf,
    did: String,
    p2p_addr: String,
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl NodeProc {
    async fn spawn(name: &str, data_dir: PathBuf) -> Self {
        let bin = env!("CARGO_BIN_EXE_defra-raft-cli");
        let args = vec![
            "node".to_owned(),
            "--data-dir".to_owned(),
            data_dir.to_str().expect("utf8 path").to_owned(),
            "--allow-client-ticks".to_owned(),
        ];
        let mut child = Command::new(bin)
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn defra-raft-cli");

        let stdin = child.stdin.take().expect("child stdin");
        let mut stdout = BufReader::new(child.stdout.take().expect("child stdout"));

        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(30), stdout.read_line(&mut line))
            .await
            .expect("node ready timeout")
            .expect("read ready line");
        let ready: Value = serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("invalid ready json `{line}`: {e}"));
        assert_eq!(ready["ready"], true, "node {name} not ready: {ready}");

        Self {
            name: name.to_owned(),
            data_dir,
            did: ready["did"].as_str().expect("did").to_owned(),
            p2p_addr: ready["p2p_addr"].as_str().expect("p2p_addr").to_owned(),
            child,
            stdin,
            stdout,
        }
    }

    async fn call(&mut self, req: Value) -> Value {
        let wire = format!("{}\n", req);
        self.stdin
            .write_all(wire.as_bytes())
            .await
            .expect("write stdin");
        self.stdin.flush().await.expect("flush stdin");

        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(20), self.stdout.read_line(&mut line))
            .await
            .unwrap_or_else(|_| panic!("timeout waiting response from {} for {req}", self.name))
            .expect("read response line");
        serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("invalid response json `{line}` from {}: {e}", self.name))
    }

    async fn call_ok(&mut self, req: Value) -> Value {
        let resp = self.call(req.clone()).await;
        assert_eq!(
            resp["ok"], true,
            "node {} failed op {}: {}",
            self.name, req, resp
        );
        resp["data"].clone()
    }

    async fn status(&mut self, group_id: &str) -> Value {
        self.call_ok(json!({ "op": "status", "group_id": group_id }))
            .await
    }

    async fn kill_hard(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }

    async fn shutdown(&mut self) {
        let _ = self.call(json!({ "op": "shutdown" })).await;
        let _ = self.child.wait().await;
    }
}

async fn wait_for_leader(nodes: &mut [NodeProc], group_id: &str, timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let mut leader_idx = None;
        for (i, n) in nodes.iter_mut().enumerate() {
            let st = n.status(group_id).await;
            if st["role"] == "leader" {
                leader_idx = Some(i);
                break;
            }
        }
        if let Some(idx) = leader_idx {
            // Confirm leader has committed a current-term entry (Ongaro §5.4.2 / 2015
            // single-server reconfiguration safety guard) before issuing proposals/reconfigs.
            let st = nodes[idx].status(group_id).await;
            if st["committed_in_current_term"] == true {
                return idx;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for leader in group {group_id}"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

macro_rules! wait_until {
    ($timeout:expr, $desc:expr, $body:expr) => {{
        let deadline = Instant::now() + $timeout;
        loop {
            if ($body).await {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for: {}", $desc);
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }};
}

fn dir(base: &Path, name: &str) -> PathBuf {
    base.join(name)
}

#[tokio::test]
async fn real_three_process_cluster_crash_failover_and_doc_commands() {
    let tmp = TempDir::new().expect("tempdir");
    let group_id = "swarm-alpha";

    let mut nodes = vec![
        NodeProc::spawn("A", dir(tmp.path(), "node-a")).await,
        NodeProc::spawn("B", dir(tmp.path(), "node-b")).await,
        NodeProc::spawn("C", dir(tmp.path(), "node-c")).await,
    ];

    let voters: Vec<Value> = nodes
        .iter()
        .map(|n| json!([n.did, n.p2p_addr]))
        .collect();
    for n in &mut nodes {
        n.call_ok(json!({
            "op": "cluster_init",
            "group_id": group_id,
            "voters": voters,
        }))
        .await;
    }

    // 1. Real 3-process leader election over defra-pinc with STREAM_IDENTITY DID verification
    let leader_idx = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 2. Linearizable KV CAS via etcdctl-style `{argv, options}` grammar
    //    (exact shape generated by Gents `script` JS API: `tools.raft.kv.cas(...)` & `tools.raft.acquire.lock(...)`)
    let r1 = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["kv", "cas", group_id, "release/tag", "v1.0.0"],
            "options": { "expected_version": 0 },
        }))
        .await;
    assert_eq!(r1["output"]["outcome"], "applied");
    let v1 = r1["output"]["version"].as_u64().unwrap();

    let r_bad = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["cas", "kv", group_id, "release/tag", "v-stale"],
            "options": { "expected_version": 0 },
        }))
        .await;
    assert_eq!(r_bad["output"]["outcome"], "version_mismatch");

    // 3. Fenced Lease acquisition via verb-first alias (`acquire lock`) + contention rejection
    let l1 = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["acquire", "lock", group_id, "deploy-lock"],
            "options": {
                "holder_did": "did:key:agent-1",
                "ttl_ticks": 50,
                "now_tick": 10,
            },
        }))
        .await;
    assert_eq!(l1["output"]["outcome"], "acquired");
    let tok1 = l1["output"]["fencing_token"].as_u64().unwrap();
    assert!(tok1 > 0);

    let l_contend = nodes[leader_idx]
        .call_ok(json!({
            "op": "lock_acquire",
            "group_id": group_id,
            "name": "deploy-lock",
            "holder_did": "did:key:agent-2",
            "ttl_ticks": 50,
            "now_tick": 25,
        }))
        .await;
    assert_eq!(l_contend["output"]["outcome"], "already_held");

    // 4. Document-driven pack loop: create a `pending` RaftCommand via GraphQL on leader
    //    and verify MultiRaftHost commits it and writes back status="committed" + RaftKvView!
    let cmd_json = r#"{\"op\":\"kv_put\",\"key\":\"doc/driven\",\"value\":\"from_defra_doc\"}"#;
    let create_cmd = format!(
        r#"mutation {{ create_RaftCommand(input: {{ group_id: "{group_id}", request_id: "req-doc-1", command_json: "{cmd_json}", status: "pending", result_json: "" }}) {{ _docID }} }}"#
    );
    nodes[leader_idx]
        .call_ok(json!({ "op": "graphql", "query": create_cmd }))
        .await;

    wait_until!(
        Duration::from_secs(10),
        "RaftCommand doc committed by watcher",
        async {
            let res = nodes[leader_idx]
                .call_ok(json!({
                    "op": "graphql",
                    "query": r#"query { RaftCommand(filter: { request_id: { _eq: "req-doc-1" } }) { status result_json } }"#,
                }))
                .await;
            res["RaftCommand"]
                .as_array()
                .and_then(|a| a.first())
                .is_some_and(|r| r["status"] == "committed")
        }
    );

    // Verify RaftKvView projected into local non-@branchable DefraDB on ALL 3 nodes!
    for node in nodes.iter_mut().take(3) {
        wait_until!(
            Duration::from_secs(10),
            "RaftKvView replicated to follower",
            async {
                let res = node
                    .call_ok(json!({
                        "op": "graphql",
                        "query": format!(
                            r#"query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{group_id}" }}, key: {{ _eq: "doc/driven" }} }}) {{ value }} }}"#
                        ),
                    }))
                    .await;
                res["RaftKvView"]
                    .as_array()
                    .and_then(|a| a.first())
                    .is_some_and(|r| r["value"] == "from_defra_doc")
            }
        );
    }

    // 5. SIGKILL the active leader OS process!
    let dead_name = nodes[leader_idx].name.clone();
    let dead_dir = nodes[leader_idx].data_dir.clone();
    let dead_did = nodes[leader_idx].did.clone();
    nodes[leader_idx].kill_hard().await;
    nodes.remove(leader_idx);

    // 6. Remaining 2 OS processes must elect a new leader and commit new linearizable writes!
    let new_leader_idx = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;
    let r2 = nodes[new_leader_idx]
        .call_ok(json!({
            "op": "kv_cas",
            "group_id": group_id,
            "key": "release/tag",
            "value": "v2.0.0",
            "expected_version": v1,
        }))
        .await;
    assert_eq!(r2["output"]["outcome"], "applied");

    // 7. Restart killed process from its persisted Regolith WAL -> auto-resumes group & catches up!
    let mut revived = NodeProc::spawn(&dead_name, dead_dir).await;
    assert_eq!(revived.did, dead_did, "restarted node keeps its DID");
    // Update its new ephemeral PINC port on survivors (demonstrating DID address mobility!)
    for survivor in &mut nodes {
        survivor
            .call_ok(json!({
                "op": "update_peer_addr",
                "group_id": group_id,
                "did": revived.did,
                "addr": revived.p2p_addr,
            }))
            .await;
    }
    wait_until!(
        Duration::from_secs(15),
        "revived process catches up v2.0.0 after SIGKILL",
        async {
            let res = revived
                .call_ok(json!({
                    "op": "kv_get",
                    "group_id": group_id,
                    "key": "release/tag",
                    "linearizable": false,
                }))
                .await;
            res["entry"]["value"] == "v2.0.0"
        }
    );

    revived.shutdown().await;
    for n in &mut nodes {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn real_six_process_rolling_did_migration_with_snapshot_install() {
    let tmp = TempDir::new().expect("tempdir");
    let group_id = "migrate-demo";

    // Start 3-process cluster {A, B, C}
    let mut active = vec![
        NodeProc::spawn("A", dir(tmp.path(), "a")).await,
        NodeProc::spawn("B", dir(tmp.path(), "b")).await,
        NodeProc::spawn("C", dir(tmp.path(), "c")).await,
    ];
    let init_voters: Vec<Value> = active
        .iter()
        .map(|n| json!([n.did, n.p2p_addr]))
        .collect();
    for n in &mut active {
        n.call_ok(json!({
            "op": "cluster_init",
            "group_id": group_id,
            "voters": init_voters,
        }))
        .await;
    }

    let leader_idx = wait_for_leader(&mut active, group_id, Duration::from_secs(15)).await;

    // Commit authoritative KV + Fenced Lease, then compact WAL so new learners MUST InstallSnapshot!
    active[leader_idx]
        .call_ok(json!({
            "op": "kv_put",
            "group_id": group_id,
            "key": "org/motto",
            "value": "strangelove",
        }))
        .await;
    let lease = active[leader_idx]
        .call_ok(json!({
            "op": "lock_acquire",
            "group_id": group_id,
            "name": "migration-guard",
            "holder_did": "did:key:old-agent",
            "ttl_ticks": 10,
            "now_tick": 1,
        }))
        .await;
    let tok1 = lease["output"]["fencing_token"].as_u64().unwrap();

    let snap = active[leader_idx]
        .call_ok(json!({ "op": "compact", "group_id": group_id }))
        .await;
    assert!(
        snap["snapshot_index"].as_u64().unwrap() >= 2,
        "expected compacted snapshot index >= 2: {snap}"
    );

    // Roll completely from {A, B, C} -> {D, E, F} with zero downtime!
    let new_names = ["D", "E", "F"];
    for new_name in new_names {
        let mut fresh = NodeProc::spawn(new_name, dir(tmp.path(), new_name)).await;
        let known_peers: Vec<Value> = active
            .iter()
            .map(|n| json!([n.did, n.p2p_addr]))
            .collect();
        fresh
            .call_ok(json!({
                "op": "cluster_join",
                "group_id": group_id,
                "peers": known_peers,
            }))
            .await;

        // Share fresh peer's address with all active nodes so whichever becomes leader can dial it
        for n in &mut active {
            n.call_ok(json!({
                "op": "update_peer_addr",
                "group_id": group_id,
                "did": fresh.did,
                "addr": fresh.p2p_addr,
            }))
            .await;
        }

        // 1. AddLearner on current leader
        let l_idx = wait_for_leader(&mut active, group_id, Duration::from_secs(15)).await;
        active[l_idx]
            .call_ok(json!({
                "op": "member_add_learner",
                "group_id": group_id,
                "target_did": fresh.did,
                "target_addr": fresh.p2p_addr,
            }))
            .await;

        // 2. Wait for fresh learner to catch up via InstallSnapshot + log over /gents/raft-snap/1
        wait_until!(
            Duration::from_secs(15),
            format!("learner {new_name} caught up via InstallSnapshot"),
            async {
                let res = fresh
                    .call_ok(json!({
                        "op": "kv_get",
                        "group_id": group_id,
                        "key": "org/motto",
                        "linearizable": false,
                    }))
                    .await;
                res["entry"]["value"] == "strangelove"
            }
        );

        // 3. PromoteVoter
        let l_idx = wait_for_leader(&mut active, group_id, Duration::from_secs(15)).await;
        active[l_idx]
            .call_ok(json!({
                "op": "member_promote",
                "group_id": group_id,
                "target_did": fresh.did,
            }))
            .await;

        // 4. Push fresh node into active set, then retire the oldest original node (index 0)!
        active.push(fresh);
        let old_did = active[0].did.clone();
        let l_idx = wait_for_leader(&mut active, group_id, Duration::from_secs(15)).await;
        active[l_idx]
            .call_ok(json!({
                "op": "member_remove",
                "group_id": group_id,
                "target_did": old_did,
            }))
            .await;

        let mut retired = active.remove(0);
        retired.shutdown().await;
    }

    // All 3 original nodes {A, B, C} are dead & retired!
    // Verify brand-new cluster {D, E, F} has a healthy leader, intact KV, and strictly monotonic fencing token!
    assert_eq!(active.len(), 3);
    let final_leader = wait_for_leader(&mut active, group_id, Duration::from_secs(15)).await;

    let read_kv = active[final_leader]
        .call_ok(json!({
            "op": "kv_get",
            "group_id": group_id,
            "key": "org/motto",
            "linearizable": true,
        }))
        .await;
    assert_eq!(read_kv["entry"]["value"], "strangelove");

    let lease2 = active[final_leader]
        .call_ok(json!({
            "op": "lock_acquire",
            "group_id": group_id,
            "name": "migration-guard",
            "holder_did": "did:key:new-agent",
            "ttl_ticks": 50,
            "now_tick": 100, // expired
        }))
        .await;
    assert_eq!(lease2["output"]["outcome"], "acquired");
    let tok2 = lease2["output"]["fencing_token"].as_u64().unwrap();
    assert!(tok2 > tok1, "fencing token must strictly increase after full cluster migration");

    for n in &mut active {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn real_three_process_durable_task_queue_idempotency_and_chunked_snapshot() {
    let tmp = TempDir::new().expect("tempdir");
    let group_id = "amygdala-jobs";

    // Boot 3 real OS processes with ZERO Raft protocol boot flags, then hot-tune
    // `snapshot_chunk_bytes: 256` and `tick_ms: 35` via replicated `cluster tune`
    // to force multi-chunk SHA-256 verified InstallSnapshot over real defra-pinc TCP sockets.
    let mut nodes = vec![
        NodeProc::spawn("A", dir(tmp.path(), "a")).await,
        NodeProc::spawn("B", dir(tmp.path(), "b")).await,
        NodeProc::spawn("C", dir(tmp.path(), "c")).await,
    ];
    let voters: Vec<Value> = nodes
        .iter()
        .map(|n| json!([n.did, n.p2p_addr]))
        .collect();
    for n in &mut nodes {
        n.call_ok(json!({
            "op": "cluster_init",
            "group_id": group_id,
            "voters": voters,
        }))
        .await;
    }

    let leader_idx = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 0. Live replicated Raft tuning (zero node-boot flags) + Lean liveness guard check.
    let tuned = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["cluster", "tune", group_id],
            "options": {
                "tick_ms": 35,
                "heartbeat_interval_ticks": 2,
                "election_timeout_min_ticks": 6,
                "election_timeout_max_ticks": 12,
                "snapshot_chunk_bytes": 256,
            },
        }))
        .await;
    assert_eq!(tuned["output"]["outcome"], "applied");
    assert_eq!(tuned["output"]["tuning"]["snapshot_chunk_bytes"], 256);
    assert_eq!(tuned["output"]["tuning"]["tick_ms"], 35);

    // Invalid election-storm bounds must be rejected while preserving active tuning.
    let bad_tune = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["cluster", "tune", group_id],
            "options": {
                "heartbeat_interval_ticks": 5,
                "election_timeout_min_ticks": 10,
            },
        }))
        .await;
    assert_eq!(bad_tune["output"]["outcome"], "invalid_tuning");
    assert_eq!(bad_tune["output"]["tuning"]["snapshot_chunk_bytes"], 256);
    assert_eq!(bad_tune["output"]["tuning"]["heartbeat_interval_ticks"], 2);

    // Verify `RaftGroupConfig` is projected into DefraDB on the leader.
    wait_until!(
        Duration::from_secs(10),
        "RaftGroupConfig projected in DefraDB with live tuned values",
        async {
            let res = nodes[leader_idx]
                .call_ok(json!({
                    "op": "graphql",
                    "query": format!(r#"query {{ RaftGroupConfig(filter: {{ group_id: {{ _eq: "{group_id}" }} }}) {{ tick_ms snapshot_chunk_bytes election_timeout_min_ticks }} }}"#),
                }))
                .await;
            res["RaftGroupConfig"]
                .as_array()
                .is_some_and(|rows| {
                    rows.iter().any(|r| {
                        r["tick_ms"] == 35
                            && r["snapshot_chunk_bytes"] == 256
                            && r["election_timeout_min_ticks"] == 6
                    })
                })
        }
    );

    // 1. Enqueue task with explicit `request_id` (proves snapshotted idempotency across retries!)
    let enq1 = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["queue", "enqueue", group_id, "amygdala", "job-001"],
            "options": {
                "request_id": "req-enq-job-001",
                "payload": "{\"pipeline\":\"summarize\",\"doc\":\"mem-42\",\"padding\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}",
            },
        }))
        .await;
    assert_eq!(enq1["output"]["outcome"], "enqueued");
    let enq1_idx = enq1["index"].as_u64().unwrap();

    // Retry with the exact same request_id -> returns original (index, enqueued), NOT duplicate_task_id!
    let enq1_retry = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["queue", "enqueue", group_id, "amygdala", "job-001"],
            "options": {
                "request_id": "req-enq-job-001",
                "payload": "{\"pipeline\":\"summarize\",\"doc\":\"mem-42\",\"padding\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}",
            },
        }))
        .await;
    assert_eq!(enq1_retry["output"]["outcome"], "enqueued");
    assert_eq!(enq1_retry["index"].as_u64().unwrap(), enq1_idx);

    // 2. Worker A claims job-001 (with principal_did binding check!)
    let bad_principal = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": {
                "worker_did": "did:key:worker-a",
                "principal_did": "did:key:impostor",
                "ttl_ticks": 50,
                "now_tick": 1000,
            },
        }))
        .await;
    assert_eq!(bad_principal["output"]["kind"], "unauthorized_principal");

    let claim1 = nodes[leader_idx]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": {
                "worker_did": "did:key:worker-a",
                "principal_did": "did:key:worker-a",
                "ttl_ticks": 50,
                "now_tick": 1000,
            },
        }))
        .await;
    assert_eq!(claim1["output"]["outcome"], "claimed");
    assert_eq!(claim1["output"]["task_id"], "job-001");
    let tok1 = claim1["output"]["fencing_token"].as_u64().unwrap();
    assert!(tok1 > 0);

    // 3. SIGKILL the active leader while job-001 is claimed!
    nodes[leader_idx].kill_hard().await;
    nodes.remove(leader_idx);
    let new_leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 4. After lease expires (tick 1200 >= 1050), Worker B reclaims job-001 with strictly higher token!
    let claim2 = nodes[new_leader]
        .call_ok(json!({
            "argv": ["claim", "task", group_id, "amygdala"],
            "options": {
                "worker_did": "did:key:worker-b",
                "principal_did": "did:key:worker-b",
                "ttl_ticks": 100,
                "now_tick": 1200,
            },
        }))
        .await;
    assert_eq!(claim2["output"]["outcome"], "claimed");
    assert_eq!(claim2["output"]["task_id"], "job-001");
    assert_eq!(claim2["output"]["attempts"], 2);
    let tok2 = claim2["output"]["fencing_token"].as_u64().unwrap();
    assert!(tok2 > tok1, "reclaimed fencing token must strictly increase");

    // 5. Zombie Worker A tries to ack with stale tok1 -> REJECTED!
    let stale_ack = nodes[new_leader]
        .call_ok(json!({
            "argv": ["queue", "ack", group_id, "job-001"],
            "options": {
                "worker_did": "did:key:worker-a",
                "principal_did": "did:key:worker-a",
                "fencing_token": tok1,
                "now_tick": 1250,
                "result": "stale-overwrite",
            },
        }))
        .await;
    assert_eq!(stale_ack["output"]["outcome"], "stale_token");

    // 6. Worker B acks with tok2 (while lease is still valid at tick 1250 < 1300) -> completed!
    let good_ack = nodes[new_leader]
        .call_ok(json!({
            "argv": ["queue", "ack", group_id, "job-001"],
            "options": {
                "request_id": "req-ack-job-001",
                "worker_did": "did:key:worker-b",
                "principal_did": "did:key:worker-b",
                "fencing_token": tok2,
                "now_tick": 1250,
                "result": "{\"summary\":\"all_clear\"}",
            },
        }))
        .await;
    assert_eq!(good_ack["output"]["outcome"], "acked");

    // Verify RaftTaskView projected into local non-@branchable DefraDB on the leader!
    wait_until!(
        Duration::from_secs(10),
        "RaftTaskView projected with completed status",
        async {
            let res = nodes[new_leader]
                .call_ok(json!({
                    "op": "graphql",
                    "query": format!(
                        r#"query {{ RaftTaskView(filter: {{ group_id: {{ _eq: "{group_id}" }}, task_id: {{ _eq: "job-001" }} }}) {{ status attempts fencing_token result }} }}"#
                    ),
                }))
                .await;
            res["RaftTaskView"]
                .as_array()
                .and_then(|a| a.first())
                .is_some_and(|r| {
                    r["status"] == "completed"
                        && r["attempts"] == 2
                        && r["fencing_token"] == tok2
                })
        }
    );

    // 7. Compact log on leader (>700B CoordState -> >=3 real 256B PINC chunks with SHA-256!)
    //    and join a blank 4th process D to verify multi-chunk InstallSnapshot restores task & dedup!
    let snap = nodes[new_leader]
        .call_ok(json!({ "op": "compact", "group_id": group_id }))
        .await;
    assert!(snap["snapshot_index"].as_u64().unwrap() >= 4);

    let mut d = NodeProc::spawn("D", dir(tmp.path(), "d")).await;
    let known_peers: Vec<Value> = nodes
        .iter()
        .map(|n| json!([n.did, n.p2p_addr]))
        .collect();
    d.call_ok(json!({
        "op": "cluster_join",
        "group_id": group_id,
        "peers": known_peers,
    }))
    .await;
    nodes[new_leader]
        .call_ok(json!({
            "op": "member_add_learner",
            "group_id": group_id,
            "target_did": d.did,
            "target_addr": d.p2p_addr,
        }))
        .await;

    wait_until!(
        Duration::from_secs(15),
        "learner D caught up via multi-chunk SHA-256 InstallSnapshot",
        async {
            let res = d
                .call_ok(json!({
                    "argv": ["queue", "inspect", group_id, "job-001"],
                    "options": { "linearizable": false },
                }))
                .await;
            res["task"]["status"] == "completed"
                && res["task"]["fencing_token"].as_u64() == Some(tok2)
        }
    );

    // Verify blank joining node D automatically inherited the replicated GroupTuning via snapshot!
    let d_cfg = d
        .call_ok(json!({
            "argv": ["cluster", "config", group_id],
            "options": { "linearizable": false },
        }))
        .await;
    assert_eq!(d_cfg["tick_ms"], 35);
    assert_eq!(d_cfg["snapshot_chunk_bytes"], 256);

    d.shutdown().await;
    for n in &mut nodes {
        n.shutdown().await;
    }
}

async fn wait_for_leader_subset(
    nodes: &mut [NodeProc],
    subset: &[usize],
    group_id: &str,
    timeout: Duration,
) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        for &i in subset {
            let st = nodes[i].status(group_id).await;
            if st["role"] == "leader" && st["committed_in_current_term"] == true {
                return i;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for leader in group {group_id} among {subset:?}"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

#[tokio::test]
async fn real_seven_process_multiraft_four_of_seven_and_overlapping_live_migration() {
    let tmp = TempDir::new().expect("tempdir");

    // Boot 7 real OS processes sharing one physical fleet with ZERO Raft boot flags.
    let mut nodes = Vec::with_capacity(7);
    for i in 0..7 {
        nodes.push(NodeProc::spawn(&format!("N{i}"), dir(tmp.path(), &format!("n{i}"))).await);
    }

    let all_peers: Vec<Value> = nodes.iter().map(|n| json!([n.did, n.p2p_addr])).collect();
    let alpha_init: Vec<Value> = [0, 1, 2]
        .iter()
        .map(|&i| json!([nodes[i].did, nodes[i].p2p_addr]))
        .collect();
    let beta_init: Vec<Value> = [2, 3, 4]
        .iter()
        .map(|&i| json!([nodes[i].did, nodes[i].p2p_addr]))
        .collect();

    // 1. Mount THREE independent Raft groups concurrently on the SAME 7 defra-node processes:
    //    - fleet-7: 7-node group across N0..N6 (4/7 quorum)
    //    - alpha-3: 3-node group across {N0, N1, N2}
    //    - beta-3:  3-node group across {N2, N3, N4} (overlaps N2 with alpha-3, and all with fleet-7)
    for n in &mut nodes {
        n.call_ok(json!({
            "op": "cluster_init",
            "group_id": "fleet-7",
            "voters": all_peers,
        }))
        .await;
    }
    for &i in &[0usize, 1, 2] {
        nodes[i]
            .call_ok(json!({
                "op": "cluster_init",
                "group_id": "alpha-3",
                "voters": alpha_init,
            }))
            .await;
    }
    for &i in &[2usize, 3, 4] {
        nodes[i]
            .call_ok(json!({
                "op": "cluster_init",
                "group_id": "beta-3",
                "voters": beta_init,
            }))
            .await;
    }

    let fleet_l = wait_for_leader_subset(&mut nodes, &[0, 1, 2, 3, 4, 5, 6], "fleet-7", Duration::from_secs(20)).await;
    let alpha_l = wait_for_leader_subset(&mut nodes, &[0, 1, 2], "alpha-3", Duration::from_secs(15)).await;
    let beta_l = wait_for_leader_subset(&mut nodes, &[2, 3, 4], "beta-3", Duration::from_secs(15)).await;

    // 2. Commit isolated state into all 3 concurrent groups and verify zero cross-group bleed.
    let f_cas = nodes[fleet_l]
        .call_ok(json!({
            "argv": ["kv", "cas", "fleet-7", "fleet/epoch", "e1"],
            "options": { "expected_version": 0 },
        }))
        .await;
    assert_eq!(f_cas["output"]["outcome"], "applied");
    let fleet_v1 = f_cas["output"]["version"].as_u64().unwrap();

    nodes[alpha_l]
        .call_ok(json!({
            "argv": ["kv", "put", "alpha-3", "service/owner", "amygdala-alpha"],
            "options": { "request_id": "alpha-init-kv" },
        }))
        .await;
    let a_lock = nodes[alpha_l]
        .call_ok(json!({
            "argv": ["lock", "acquire", "alpha-3", "alpha-guard"],
            "options": { "holder_did": "did:key:old", "ttl_ticks": 20, "now_tick": 10 },
        }))
        .await;
    let alpha_tok1 = a_lock["output"]["fencing_token"].as_u64().unwrap();
    // Compact alpha-3 so migrating onto {N4, N5, N6} MUST stream multi-chunk SHA-256 snapshots!
    nodes[alpha_l]
        .call_ok(json!({ "op": "compact", "group_id": "alpha-3" }))
        .await;

    let b_cas0 = nodes[beta_l]
        .call_ok(json!({
            "argv": ["kv", "cas", "beta-3", "beta/counter", "0"],
            "options": { "expected_version": 0 },
        }))
        .await;
    let mut beta_ver = b_cas0["output"]["version"].as_u64().unwrap();

    // Cross-group isolation check: beta-3 must NOT see alpha-3's key.
    let leak_check = nodes[beta_l]
        .call_ok(json!({
            "argv": ["kv", "get", "beta-3", "service/owner"],
            "options": { "linearizable": true },
        }))
        .await;
    assert!(leak_check["entry"].is_null(), "groups must be strictly isolated");

    // 3. Live-migrate `alpha-3` across the 7-node fleet: {N0, N1, N2} -> {N4, N5, N6}
    //    while interleaving active CAS writes on overlapping `beta-3` ({N2, N3, N4})!
    let mut alpha_members: Vec<usize> = vec![0, 1, 2];
    for (step, &(new_idx, old_idx)) in [(4usize, 0usize), (5, 1), (6, 2)].iter().enumerate() {
        let known: Vec<Value> = alpha_members
            .iter()
            .map(|&i| json!([nodes[i].did, nodes[i].p2p_addr]))
            .collect();
        nodes[new_idx]
            .call_ok(json!({
                "op": "cluster_join",
                "group_id": "alpha-3",
                "peers": known,
            }))
            .await;

        let new_did = nodes[new_idx].did.clone();
        let new_addr = nodes[new_idx].p2p_addr.clone();
        for &m in &alpha_members {
            nodes[m]
                .call_ok(json!({
                    "op": "update_peer_addr",
                    "group_id": "alpha-3",
                    "did": new_did,
                    "addr": new_addr,
                }))
                .await;
        }

        let al = wait_for_leader_subset(&mut nodes, &alpha_members, "alpha-3", Duration::from_secs(15)).await;
        nodes[al]
            .call_ok(json!({
                "op": "member_add_learner",
                "group_id": "alpha-3",
                "target_did": new_did,
                "target_addr": new_addr,
            }))
            .await;

        wait_until!(
            Duration::from_secs(15),
            format!("alpha-3 learner N{new_idx} catches up via chunked InstallSnapshot"),
            async {
                let r = nodes[new_idx]
                    .call_ok(json!({
                        "op": "kv_get",
                        "group_id": "alpha-3",
                        "key": "service/owner",
                        "linearizable": false,
                    }))
                    .await;
                r["entry"]["value"] == "amygdala-alpha"
            }
        );

        let al = wait_for_leader_subset(&mut nodes, &alpha_members, "alpha-3", Duration::from_secs(15)).await;
        nodes[al]
            .call_ok(json!({
                "op": "member_promote",
                "group_id": "alpha-3",
                "target_did": new_did,
            }))
            .await;

        alpha_members.push(new_idx);
        let old_did = nodes[old_idx].did.clone();
        let al = wait_for_leader_subset(&mut nodes, &alpha_members, "alpha-3", Duration::from_secs(15)).await;
        nodes[al]
            .call_ok(json!({
                "op": "member_remove",
                "group_id": "alpha-3",
                "target_did": old_did,
            }))
            .await;
        alpha_members.retain(|&x| x != old_idx);

        // Interleaved concurrent write on overlapping `beta-3` must stay healthy!
        let bl = wait_for_leader_subset(&mut nodes, &[2, 3, 4], "beta-3", Duration::from_secs(15)).await;
        let b_next = nodes[bl]
            .call_ok(json!({
                "argv": ["kv", "cas", "beta-3", "beta/counter", (step + 1).to_string()],
                "options": { "expected_version": beta_ver },
            }))
            .await;
        assert_eq!(b_next["output"]["outcome"], "applied");
        beta_ver = b_next["output"]["version"].as_u64().unwrap();
    }

    assert_eq!(alpha_members, vec![4, 5, 6]);
    let alpha_final_l = wait_for_leader_subset(&mut nodes, &[4, 5, 6], "alpha-3", Duration::from_secs(15)).await;
    let a_lock2 = nodes[alpha_final_l]
        .call_ok(json!({
            "argv": ["lock", "acquire", "alpha-3", "alpha-guard"],
            "options": { "holder_did": "did:key:new", "ttl_ticks": 50, "now_tick": 100 },
        }))
        .await;
    assert_eq!(a_lock2["output"]["outcome"], "acquired");
    assert!(a_lock2["output"]["fencing_token"].as_u64().unwrap() > alpha_tok1);

    // 4. Transfer `fleet-7` leader onto N0 (if not already in {N0,N1,N2}) so our simultaneous
    //    3-node SIGKILL wipeout ({N0, N1, N2}) is GUARANTEED to kill the active 7-node leader
    //    plus 2 voters, testing genuine 4/7 quorum survival on {N3, N4, N5, N6}!
    let fl = wait_for_leader_subset(&mut nodes, &[0, 1, 2, 3, 4, 5, 6], "fleet-7", Duration::from_secs(15)).await;
    if ![0, 1, 2].contains(&fl) {
        let target_did = nodes[0].did.clone();
        let _ = nodes[fl]
            .call_ok(json!({
                "op": "transfer_leader",
                "group_id": "fleet-7",
                "target_did": target_did,
            }))
            .await;
        wait_until!(
            Duration::from_secs(10),
            "fleet-7 leadership transferred to N0 before 3-node SIGKILL",
            async {
                let st = nodes[0].status("fleet-7").await;
                st["role"] == "leader" && st["committed_in_current_term"] == true
            }
        );
    }

    // Simultaneously SIGKILL 3 of 7 OS processes (N0, N1, N2)!
    for node in nodes.iter_mut().take(3) {
        node.kill_hard().await;
    }

    // Surviving 4 processes {N3, N4, N5, N6} MUST maintain 4/7 quorum, elect a new fleet-7 leader,
    // commit linearizable CAS + kv del, AND keep migrated alpha-3 ({N4, N5, N6}) 100% live!
    let fl_after = wait_for_leader_subset(&mut nodes, &[3, 4, 5, 6], "fleet-7", Duration::from_secs(20)).await;
    let f_cas2 = nodes[fl_after]
        .call_ok(json!({
            "argv": ["kv", "cas", "fleet-7", "fleet/epoch", "e2-4of7"],
            "options": { "expected_version": fleet_v1 },
        }))
        .await;
    assert_eq!(f_cas2["output"]["outcome"], "applied");
    let fleet_v2 = f_cas2["output"]["version"].as_u64().unwrap();

    // Exercise CLI `kv del` with exact expected_version on surviving 4/7 cluster!
    let f_del = nodes[fl_after]
        .call_ok(json!({
            "argv": ["kv", "del", "fleet-7", "fleet/epoch"],
            "options": { "expected_version": fleet_v2 },
        }))
        .await;
    assert_eq!(f_del["output"]["deleted"], true);

    // Migrated alpha-3 on {N4, N5, N6} is completely unaffected by killing {N0, N1, N2}!
    let al_after = wait_for_leader_subset(&mut nodes, &[4, 5, 6], "alpha-3", Duration::from_secs(15)).await;
    let a_check = nodes[al_after]
        .call_ok(json!({
            "argv": ["kv", "get", "alpha-3", "service/owner"],
            "options": { "linearizable": true },
        }))
        .await;
    assert_eq!(a_check["entry"]["value"], "amygdala-alpha");

    for node in nodes.iter_mut().skip(3) {
        node.shutdown().await;
    }
}

/// Real multi-process OS e2e test proving DAG-anchored checkpoint fork lineage
/// and fence-safe reconciliation after catastrophic quorum loss + accidental
/// dual force-recovery:
/// 1. Boot a 3-node Raft cluster (`recovery-e2e`), commit baseline KV + tasks,
///    and anchor baseline `RaftCheckpoint` `cp_base` into DefraDB.
/// 2. Simulate catastrophic quorum loss (SIGKILL N2) + accidental dual
///    force-recovery by two disconnected operators on N0 (Branch A) and N1 (Branch B),
///    each advancing leases, KV, and tasks independently and anchoring child
///    checkpoints `cp_a` and `cp_b` pointing to `cp_base`.
/// 3. Sync the DefraDB `RaftCheckpoint` DAG onto N0 and run `recovery inspect`:
///    verifies exact `kind == "forked"`, both heads, and exact `lca_id == cp_base`.
/// 4. Run `recovery reconcile` (Lean-conformed `reconcile_forked_state`):
///    - 3-way merges non-conflicting KV (`shared`), surfaces true KV conflict (`cfg`)
///    - Preserves all disjoint tasks (`job-only-a`, `job-only-b`), requeues claimed
///      `job-2` -> `pending`, surfaces dual-completion conflict on `job-1`
///    - Invalidates all pre-fork leases (`invalidated_lease_count == 1`)
///    - Strictly raises fencing floor above BOTH branches; zombie workers from
///      Branch A and Branch B are rejected, and fresh worker C receives strictly
///      higher fencing tokens!
#[tokio::test]
async fn real_three_process_quorum_loss_dual_fork_dag_recovery_and_zombie_fencing() {
    let tmp = TempDir::new().unwrap();
    let mut nodes = vec![
        NodeProc::spawn("r0", tmp.path().join("r0")).await,
        NodeProc::spawn("r1", tmp.path().join("r1")).await,
        NodeProc::spawn("r2", tmp.path().join("r2")).await,
    ];
    let group_id = "recovery-e2e";
    let voters: Vec<Value> = nodes
        .iter()
        .map(|n| json!([n.did.clone(), n.p2p_addr.clone()]))
        .collect();
    for n in &mut nodes {
        n.call_ok(json!({
            "argv": ["cluster", "create", group_id],
            "options": { "voters": voters.clone() },
        }))
        .await;
    }

    let leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 1. Baseline committed KV + tasks before disaster.
    nodes[leader]
        .call_ok(json!({ "argv": ["kv", "put", group_id, "cfg", "v1"] }))
        .await;
    nodes[leader]
        .call_ok(json!({ "argv": ["kv", "put", group_id, "shared", "base"] }))
        .await;
    nodes[leader]
        .call_ok(json!({
            "argv": ["queue", "enqueue", group_id, "amygdala", "job-1"],
            "options": { "payload": "p1" },
        }))
        .await;
    nodes[leader]
        .call_ok(json!({
            "argv": ["queue", "enqueue", group_id, "amygdala", "job-2"],
            "options": { "payload": "p2" },
        }))
        .await;

    // Anchor baseline checkpoint into DefraDB and mirror it to N0 & N1.
    let cp_base = nodes[leader]
        .call_ok(json!({ "argv": ["recovery", "checkpoint", group_id] }))
        .await;
    let cp_base_id = cp_base["checkpoint_id"].as_str().unwrap().to_owned();
    for node in nodes.iter_mut().take(2) {
        node
            .call_ok(json!({
                "argv": ["recovery", "import", group_id],
                "options": { "checkpoints": [cp_base.clone()] },
            }))
            .await;
    }

    // Verify linear lineage before disaster.
    let pre_inspect = nodes[0]
        .call_ok(json!({ "argv": ["recovery", "inspect", group_id] }))
        .await;
    assert_eq!(pre_inspect["lineage"]["kind"], "linear");
    assert_eq!(pre_inspect["lineage"]["head_ids"], json!([cp_base_id]));

    // 2. Catastrophic quorum loss (SIGKILL N2) + accidental dual force-recovery on N0 & N1!
    nodes[2].kill_hard().await;

    let n0_voter = vec![json!([nodes[0].did.clone(), nodes[0].p2p_addr.clone()])];
    let n1_voter = vec![json!([nodes[1].did.clone(), nodes[1].p2p_addr.clone()])];

    nodes[0]
        .call_ok(json!({
            "argv": ["recovery", "force", group_id],
            "options": { "voters": n0_voter, "from_checkpoint_id": cp_base_id },
        }))
        .await;
    nodes[1]
        .call_ok(json!({
            "argv": ["recovery", "force", group_id],
            "options": { "voters": n1_voter, "from_checkpoint_id": cp_base_id },
        }))
        .await;

    wait_for_leader_subset(&mut nodes, &[0], group_id, Duration::from_secs(10)).await;
    wait_for_leader_subset(&mut nodes, &[1], group_id, Duration::from_secs(10)).await;

    // Branch A (N0) progresses independently:
    nodes[0]
        .call_ok(json!({ "argv": ["kv", "put", group_id, "cfg", "branch-a"] }))
        .await;
    let lock_a = nodes[0]
        .call_ok(json!({
            "argv": ["lock", "acquire", group_id, "cluster-lock"],
            "options": { "holder_did": "did:key:worker-a", "ttl_ticks": 500, "now_tick": 1000 },
        }))
        .await;
    let lease_tok_a = lock_a["output"]["fencing_token"].as_u64().unwrap();
    let claim_a1 = nodes[0]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": { "worker_did": "did:key:worker-a", "ttl_ticks": 500, "now_tick": 1010 },
        }))
        .await;
    assert_eq!(claim_a1["output"]["task_id"], "job-1");
    let tok_a1 = claim_a1["output"]["fencing_token"].as_u64().unwrap();
    nodes[0]
        .call_ok(json!({
            "argv": ["queue", "ack", group_id, "job-1"],
            "options": { "worker_did": "did:key:worker-a", "fencing_token": tok_a1, "now_tick": 1020, "result": "res-a" },
        }))
        .await;
    let claim_a2 = nodes[0]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": { "worker_did": "did:key:worker-a", "ttl_ticks": 500, "now_tick": 1030 },
        }))
        .await;
    assert_eq!(claim_a2["output"]["task_id"], "job-2");
    let tok_a2 = claim_a2["output"]["fencing_token"].as_u64().unwrap();
    nodes[0]
        .call_ok(json!({
            "argv": ["queue", "enqueue", group_id, "amygdala", "job-only-a"],
            "options": { "payload": "pa" },
        }))
        .await;
    let cp_a = nodes[0]
        .call_ok(json!({ "argv": ["recovery", "checkpoint", group_id] }))
        .await;
    let cp_a_id = cp_a["checkpoint_id"].as_str().unwrap().to_owned();

    // Branch B (N1) progresses independently:
    nodes[1]
        .call_ok(json!({ "argv": ["kv", "put", group_id, "shared", "branch-b-clean"] }))
        .await;
    nodes[1]
        .call_ok(json!({ "argv": ["kv", "put", group_id, "cfg", "branch-b"] }))
        .await;
    let lock_b = nodes[1]
        .call_ok(json!({
            "argv": ["lock", "acquire", group_id, "cluster-lock"],
            "options": { "holder_did": "did:key:worker-b", "ttl_ticks": 500, "now_tick": 1005 },
        }))
        .await;
    let lease_tok_b = lock_b["output"]["fencing_token"].as_u64().unwrap();
    let claim_b1 = nodes[1]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": { "worker_did": "did:key:worker-b", "ttl_ticks": 500, "now_tick": 1015 },
        }))
        .await;
    assert_eq!(claim_b1["output"]["task_id"], "job-1");
    let tok_b1 = claim_b1["output"]["fencing_token"].as_u64().unwrap();
    nodes[1]
        .call_ok(json!({
            "argv": ["queue", "ack", group_id, "job-1"],
            "options": { "worker_did": "did:key:worker-b", "fencing_token": tok_b1, "now_tick": 1025, "result": "res-b" },
        }))
        .await;
    let claim_b2 = nodes[1]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": { "worker_did": "did:key:worker-b", "ttl_ticks": 500, "now_tick": 1035 },
        }))
        .await;
    assert_eq!(claim_b2["output"]["task_id"], "job-2");
    let tok_b2 = claim_b2["output"]["fencing_token"].as_u64().unwrap();
    nodes[1]
        .call_ok(json!({
            "argv": ["queue", "enqueue", group_id, "amygdala", "job-only-b"],
            "options": { "payload": "pb" },
        }))
        .await;
    let cp_b = nodes[1]
        .call_ok(json!({ "argv": ["recovery", "checkpoint", group_id] }))
        .await;
    let cp_b_id = cp_b["checkpoint_id"].as_str().unwrap().to_owned();

    // 3. Partition heals: sync Branch B's checkpoint DAG into N0 and inspect!
    let b_inspection = nodes[1]
        .call_ok(json!({ "argv": ["recovery", "inspect", group_id] }))
        .await;
    nodes[0]
        .call_ok(json!({
            "argv": ["recovery", "import", group_id],
            "options": { "checkpoints": b_inspection["checkpoints"].clone() },
        }))
        .await;

    let fork_inspect = nodes[0]
        .call_ok(json!({ "argv": ["recovery", "inspect", group_id] }))
        .await;
    assert_eq!(fork_inspect["lineage"]["kind"], "forked");
    assert_eq!(fork_inspect["lineage"]["lca_id"], cp_base_id);
    let heads: Vec<String> = fork_inspect["lineage"]["head_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(heads.len(), 2);
    assert!(heads.contains(&cp_a_id));
    assert!(heads.contains(&cp_b_id));

    // 4. Fence-safe DAG reconciliation on N0!
    let reconcile_voters = vec![json!([nodes[0].did.clone(), nodes[0].p2p_addr.clone()])];
    let report = nodes[0]
        .call_ok(json!({
            "argv": ["recovery", "reconcile", group_id],
            "options": {
                "voters": reconcile_voters,
                "head_a_id": cp_a_id,
                "head_b_id": cp_b_id,
            },
        }))
        .await;

    assert_eq!(report["lca_id"], cp_base_id);
    assert_eq!(report["reconcile"]["invalidated_lease_count"], 1);
    assert_eq!(report["reconcile"]["kv_conflicts"].as_array().unwrap().len(), 1);
    assert_eq!(report["reconcile"]["kv_conflicts"][0]["key"], "cfg");
    assert_eq!(report["reconcile"]["task_conflicts"].as_array().unwrap().len(), 1);
    assert_eq!(report["reconcile"]["task_conflicts"][0]["task_id"], "job-1");

    // Multi-parent merge checkpoint restores the DAG back to a SINGLE linear head!
    let merged_cp_id = report["checkpoint"]["checkpoint_id"].as_str().unwrap().to_owned();
    let post_inspect = nodes[0]
        .call_ok(json!({ "argv": ["recovery", "inspect", group_id] }))
        .await;
    assert_eq!(post_inspect["lineage"]["kind"], "linear");
    assert_eq!(post_inspect["lineage"]["head_ids"], json!([merged_cp_id]));

    wait_for_leader_subset(&mut nodes, &[0], group_id, Duration::from_secs(10)).await;

    // 3-way clean merge preserved `shared = branch-b-clean` with zero conflict!
    let shared_kv = nodes[0]
        .call_ok(json!({ "argv": ["kv", "get", group_id, "shared"] }))
        .await;
    assert_eq!(shared_kv["entry"]["value"], "branch-b-clean");

    // Zero pre-fork leases survive active!
    let lock_after = nodes[0]
        .call_ok(json!({ "argv": ["lock", "status", group_id, "cluster-lock"] }))
        .await;
    assert!(lock_after["lease"].is_null());

    // Zero silent task loss: job-only-a, job-only-b, AND requeued job-2 are ALL pending!
    let all_tasks = nodes[0]
        .call_ok(json!({ "argv": ["queue", "list", group_id, "amygdala"] }))
        .await;
    let tasks_arr = all_tasks["tasks"].as_array().unwrap();
    let find_status = |tid: &str| {
        tasks_arr
            .iter()
            .find(|t| t["task_id"] == tid)
            .map(|t| t["status"].as_str().unwrap().to_owned())
    };
    assert_eq!(find_status("job-1").as_deref(), Some("completed"));
    assert_eq!(find_status("job-2").as_deref(), Some("pending"));
    assert_eq!(find_status("job-only-a").as_deref(), Some("pending"));
    assert_eq!(find_status("job-only-b").as_deref(), Some("pending"));

    // Post-rejoin zombie fencing: zombies from BOTH Branch A and Branch B are rejected!
    let zombie_renew_a = nodes[0]
        .call_ok(json!({
            "argv": ["lock", "renew", group_id, "cluster-lock"],
            "options": {
                "holder_did": "did:key:worker-a",
                "fencing_token": lease_tok_a,
                "ttl_ticks": 500,
                "now_tick": 1100,
            },
        }))
        .await;
    assert_eq!(zombie_renew_a["output"]["outcome"], "not_found");

    let zombie_ack_b = nodes[0]
        .call_ok(json!({
            "argv": ["queue", "ack", group_id, "job-2"],
            "options": {
                "worker_did": "did:key:worker-b",
                "fencing_token": tok_b2,
                "now_tick": 1100,
                "result": "zombie-b",
            },
        }))
        .await;
    assert_eq!(zombie_ack_b["output"]["outcome"], "stale_token");

    // Fresh worker C acquires lock & claims job-2 with tokens STRICTLY above BOTH branches!
    let max_pre_fork_tok = lease_tok_a.max(lease_tok_b).max(tok_a2).max(tok_b2);
    let fresh_lock = nodes[0]
        .call_ok(json!({
            "argv": ["lock", "acquire", group_id, "cluster-lock"],
            "options": { "holder_did": "did:key:worker-c", "ttl_ticks": 500, "now_tick": 1200 },
        }))
        .await;
    assert_eq!(fresh_lock["output"]["outcome"], "acquired");
    let fresh_lock_tok = fresh_lock["output"]["fencing_token"].as_u64().unwrap();
    assert!(
        fresh_lock_tok > max_pre_fork_tok,
        "post-reconcile lock token {fresh_lock_tok} must strictly exceed all pre-fork tokens ({max_pre_fork_tok})"
    );

    let fresh_claim = nodes[0]
        .call_ok(json!({
            "argv": ["queue", "claim", group_id, "amygdala"],
            "options": { "worker_did": "did:key:worker-c", "ttl_ticks": 500, "now_tick": 1210 },
        }))
        .await;
    assert_eq!(fresh_claim["output"]["outcome"], "claimed");
    let fresh_claim_tok = fresh_claim["output"]["fencing_token"].as_u64().unwrap();
    assert!(fresh_claim_tok > fresh_lock_tok);

    nodes[0].shutdown().await;
    nodes[1].shutdown().await;
}
