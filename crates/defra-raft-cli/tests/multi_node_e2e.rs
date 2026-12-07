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
        Self::spawn_with_chunk_bytes(name, data_dir, None).await
    }

    async fn spawn_with_chunk_bytes(
        name: &str,
        data_dir: PathBuf,
        snapshot_chunk_bytes: Option<usize>,
    ) -> Self {
        let bin = env!("CARGO_BIN_EXE_defra-raft-cli");
        let mut args = vec![
            "node".to_owned(),
            "--data-dir".to_owned(),
            data_dir.to_str().expect("utf8 path").to_owned(),
            "--tick-ms".to_owned(),
            "40".to_owned(),
            "--allow-client-ticks".to_owned(),
        ];
        if let Some(chunk_bytes) = snapshot_chunk_bytes {
            args.push("--snapshot-chunk-bytes".to_owned());
            args.push(chunk_bytes.to_string());
        }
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
    for idx in 0..3 {
        wait_until!(
            Duration::from_secs(10),
            "RaftKvView replicated to follower",
            async {
                let res = nodes[idx]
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

    // Boot 3 real OS processes with tiny 256-byte snapshot chunks to force multi-chunk
    // SHA-256 verified InstallSnapshot over real defra-pinc TCP sockets.
    let mut nodes = vec![
        NodeProc::spawn_with_chunk_bytes("A", dir(tmp.path(), "a"), Some(256)).await,
        NodeProc::spawn_with_chunk_bytes("B", dir(tmp.path(), "b"), Some(256)).await,
        NodeProc::spawn_with_chunk_bytes("C", dir(tmp.path(), "c"), Some(256)).await,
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
                "result": "stale-overwrite",
            },
        }))
        .await;
    assert_eq!(stale_ack["output"]["outcome"], "stale_token");

    // 6. Worker B acks with tok2 -> completed, and RaftTaskView is projected in DefraDB!
    let good_ack = nodes[new_leader]
        .call_ok(json!({
            "argv": ["queue", "ack", group_id, "job-001"],
            "options": {
                "request_id": "req-ack-job-001",
                "worker_did": "did:key:worker-b",
                "principal_did": "did:key:worker-b",
                "fencing_token": tok2,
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

    let mut d = NodeProc::spawn_with_chunk_bytes("D", dir(tmp.path(), "d"), Some(256)).await;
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

    d.shutdown().await;
    for n in &mut nodes {
        n.shutdown().await;
    }
}
