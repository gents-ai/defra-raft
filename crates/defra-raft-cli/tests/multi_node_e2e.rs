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
        let mut child = Command::new(env!("CARGO_BIN_EXE_defra-raft-cli"))
            .args([
                "node",
                "--data-dir",
                data_dir.to_str().expect("utf8 path"),
                "--allow-client-ticks",
            ])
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

    fn peer_pair(&self) -> Value {
        json!([self.did, self.p2p_addr])
    }

    async fn call(&mut self, req: Value) -> Value {
        let wire = format!("{req}\n");
        self.stdin.write_all(wire.as_bytes()).await.expect("write stdin");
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
        assert_eq!(resp["ok"], true, "node {} failed op {}: {}", self.name, req, resp);
        resp["data"].clone()
    }

    async fn argv(&mut self, args: &[&str]) -> Value {
        self.call_ok(json!({ "argv": args })).await
    }

    async fn argv_opts(&mut self, args: &[&str], options: Value) -> Value {
        self.call_ok(json!({ "argv": args, "options": options })).await
    }

    async fn graphql(&mut self, query: &str) -> Value {
        self.call_ok(json!({ "op": "graphql", "query": query })).await
    }

    async fn status(&mut self, group_id: &str) -> Value {
        self.call_ok(json!({ "op": "status", "group_id": group_id })).await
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

async fn init_group_on(nodes: &mut [NodeProc], subset: &[usize], group_id: &str) {
    let voters: Vec<Value> = subset.iter().map(|&i| nodes[i].peer_pair()).collect();
    for &i in subset {
        nodes[i]
            .argv_opts(&["cluster", "create", group_id], json!({ "voters": voters }))
            .await;
    }
}

async fn spawn_cluster(base: &Path, names: &[&str], group_id: &str) -> Vec<NodeProc> {
    let mut nodes = Vec::with_capacity(names.len());
    for &name in names {
        nodes.push(NodeProc::spawn(name, base.join(name.to_lowercase())).await);
    }
    let all: Vec<usize> = (0..nodes.len()).collect();
    init_group_on(&mut nodes, &all, group_id).await;
    nodes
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

async fn wait_for_leader(nodes: &mut [NodeProc], group_id: &str, timeout: Duration) -> usize {
    let all: Vec<usize> = (0..nodes.len()).collect();
    wait_for_leader_subset(nodes, &all, group_id, timeout).await
}

/// Join `new_idx` into `group_id` on `nodes`, wait for snapshot catchup (`kv_key == kv_val`),
/// promote it to voter, and remove `old_idx`.
async fn swap_member(
    nodes: &mut [NodeProc],
    members: &mut Vec<usize>,
    group_id: &str,
    new_idx: usize,
    old_idx: usize,
    kv_key: &str,
    kv_val: &str,
) {
    let known: Vec<Value> = members.iter().map(|&i| nodes[i].peer_pair()).collect();
    nodes[new_idx]
        .argv_opts(&["cluster", "join", group_id], json!({ "peers": known }))
        .await;
    let (new_did, new_addr) = (nodes[new_idx].did.clone(), nodes[new_idx].p2p_addr.clone());
    for &m in members.iter() {
        nodes[m]
            .argv(&["member", "move", group_id, &new_did, &new_addr])
            .await;
    }
    let l = wait_for_leader_subset(nodes, members, group_id, Duration::from_secs(15)).await;
    nodes[l]
        .argv_opts(&["member", "add", group_id, &new_did], json!({ "addr": new_addr }))
        .await;
    wait_until!(
        Duration::from_secs(15),
        format!("learner {} caught up via InstallSnapshot", nodes[new_idx].name),
        async {
            let r = nodes[new_idx]
                .argv_opts(&["kv", "get", group_id, kv_key], json!({ "linearizable": false }))
                .await;
            r["entry"]["value"] == kv_val
        }
    );
    let l = wait_for_leader_subset(nodes, members, group_id, Duration::from_secs(15)).await;
    nodes[l].argv(&["member", "promote", group_id, &new_did]).await;
    members.push(new_idx);
    let old_did = nodes[old_idx].did.clone();
    let l = wait_for_leader_subset(nodes, members, group_id, Duration::from_secs(15)).await;
    nodes[l].argv(&["member", "remove", group_id, &old_did]).await;
    members.retain(|&x| x != old_idx);
}

#[tokio::test]
async fn real_three_process_cluster_crash_failover_and_doc_commands() {
    let tmp = TempDir::new().expect("tempdir");
    let group_id = "swarm-alpha";
    let mut nodes = spawn_cluster(tmp.path(), &["A", "B", "C"], group_id).await;
    let leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 1. Linearizable KV CAS via etcdctl-style `{argv, options}` grammar
    let r1 = nodes[leader]
        .argv_opts(&["kv", "cas", group_id, "release/tag", "v1.0.0"], json!({ "expected_version": 0 }))
        .await;
    assert_eq!(r1["output"]["outcome"], "applied");
    let v1 = r1["output"]["version"].as_u64().unwrap();

    let r_bad = nodes[leader]
        .argv_opts(&["cas", "kv", group_id, "release/tag", "v-stale"], json!({ "expected_version": 0 }))
        .await;
    assert_eq!(r_bad["output"]["outcome"], "version_mismatch");

    // 2. Fenced Lease acquisition via verb-first alias + contention rejection
    let l1 = nodes[leader]
        .argv_opts(
            &["acquire", "lock", group_id, "deploy-lock"],
            json!({ "holder_did": "did:key:agent-1", "ttl_ticks": 50, "now_tick": 10 }),
        )
        .await;
    assert_eq!(l1["output"]["outcome"], "acquired");
    assert!(l1["output"]["fencing_token"].as_u64().unwrap() > 0);

    let l_contend = nodes[leader]
        .argv_opts(
            &["lock", "acquire", group_id, "deploy-lock"],
            json!({ "holder_did": "did:key:agent-2", "ttl_ticks": 50, "now_tick": 25 }),
        )
        .await;
    assert_eq!(l_contend["output"]["outcome"], "already_held");

    // 3. Document-driven pack loop: pending RaftCommand -> committed + RaftKvView on all 3 nodes
    let cmd_json = r#"{\"op\":\"kv_put\",\"key\":\"doc/driven\",\"value\":\"from_defra_doc\"}"#;
    nodes[leader]
        .graphql(&format!(
            r#"mutation {{ create_RaftCommand(input: {{ group_id: "{group_id}", request_id: "req-doc-1", command_json: "{cmd_json}", status: "pending", result_json: "" }}) {{ _docID }} }}"#
        ))
        .await;

    wait_until!(Duration::from_secs(10), "RaftCommand committed", async {
        let res = nodes[leader]
            .graphql(r#"query { RaftCommand(filter: { request_id: { _eq: "req-doc-1" } }) { status } }"#)
            .await;
        res["RaftCommand"].as_array().and_then(|a| a.first()).is_some_and(|r| r["status"] == "committed")
    });

    for node in nodes.iter_mut() {
        wait_until!(Duration::from_secs(10), "RaftKvView replicated", async {
            let res = node
                .graphql(&format!(
                    r#"query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{group_id}" }}, key: {{ _eq: "doc/driven" }} }}) {{ value }} }}"#
                ))
                .await;
            res["RaftKvView"].as_array().and_then(|a| a.first()).is_some_and(|r| r["value"] == "from_defra_doc")
        });
    }

    // 4. SIGKILL active leader -> remaining 2 elect new leader & commit v2.0.0
    let (dead_name, dead_dir, dead_did) = (
        nodes[leader].name.clone(),
        nodes[leader].data_dir.clone(),
        nodes[leader].did.clone(),
    );
    nodes[leader].kill_hard().await;
    nodes.remove(leader);

    let new_leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;
    let r2 = nodes[new_leader]
        .argv_opts(&["kv", "cas", group_id, "release/tag", "v2.0.0"], json!({ "expected_version": v1 }))
        .await;
    assert_eq!(r2["output"]["outcome"], "applied");

    // 5. Restart killed process from persisted Regolith WAL -> DID preserved, catches up v2.0.0
    let mut revived = NodeProc::spawn(&dead_name, dead_dir).await;
    assert_eq!(revived.did, dead_did, "restarted node keeps its DID");
    for survivor in &mut nodes {
        survivor
            .argv(&["member", "move", group_id, &revived.did, &revived.p2p_addr])
            .await;
    }
    wait_until!(Duration::from_secs(15), "revived catches up v2.0.0", async {
        let res = revived
            .argv_opts(&["kv", "get", group_id, "release/tag"], json!({ "linearizable": false }))
            .await;
        res["entry"]["value"] == "v2.0.0"
    });

    revived.shutdown().await;
    for n in &mut nodes {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn real_six_process_rolling_did_migration_with_snapshot_install() {
    let tmp = TempDir::new().expect("tempdir");
    let group_id = "migrate-demo";
    let mut nodes = spawn_cluster(tmp.path(), &["A", "B", "C"], group_id).await;
    let leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    nodes[leader].argv(&["kv", "put", group_id, "org/motto", "strangelove"]).await;
    let lease = nodes[leader]
        .argv_opts(
            &["lock", "acquire", group_id, "migration-guard"],
            json!({ "holder_did": "did:key:old-agent", "ttl_ticks": 10, "now_tick": 1 }),
        )
        .await;
    let tok1 = lease["output"]["fencing_token"].as_u64().unwrap();
    let snap = nodes[leader].argv(&["log", "compact", group_id]).await;
    assert!(snap["snapshot_index"].as_u64().unwrap() >= 2);

    // Roll completely from {A, B, C} -> {D, E, F} with zero downtime!
    let mut members = vec![0usize, 1, 2];
    for (step, new_name) in ["D", "E", "F"].iter().enumerate() {
        let fresh = NodeProc::spawn(new_name, tmp.path().join(new_name.to_lowercase())).await;
        let new_idx = nodes.len();
        nodes.push(fresh);
        swap_member(&mut nodes, &mut members, group_id, new_idx, step, "org/motto", "strangelove").await;
        nodes[step].shutdown().await;
    }

    assert_eq!(members, vec![3, 4, 5]);
    let final_leader = wait_for_leader_subset(&mut nodes, &members, group_id, Duration::from_secs(15)).await;
    let read_kv = nodes[final_leader].argv(&["kv", "get", group_id, "org/motto"]).await;
    assert_eq!(read_kv["entry"]["value"], "strangelove");

    let lease2 = nodes[final_leader]
        .argv_opts(
            &["lock", "acquire", group_id, "migration-guard"],
            json!({ "holder_did": "did:key:new-agent", "ttl_ticks": 50, "now_tick": 100 }),
        )
        .await;
    assert_eq!(lease2["output"]["outcome"], "acquired");
    assert!(lease2["output"]["fencing_token"].as_u64().unwrap() > tok1);

    for &m in &members {
        nodes[m].shutdown().await;
    }
}

#[tokio::test]
async fn real_three_process_durable_task_queue_idempotency_and_chunked_snapshot() {
    let tmp = TempDir::new().expect("tempdir");
    let group_id = "amygdala-jobs";
    let mut nodes = spawn_cluster(tmp.path(), &["A", "B", "C"], group_id).await;
    let leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 0. Live replicated Raft tuning + Lean liveness guard + RaftGroupConfig projection
    let tuned = nodes[leader]
        .argv_opts(
            &["cluster", "tune", group_id],
            json!({
                "tick_ms": 35,
                "heartbeat_interval_ticks": 2,
                "election_timeout_min_ticks": 6,
                "election_timeout_max_ticks": 12,
                "snapshot_chunk_bytes": 256,
            }),
        )
        .await;
    assert_eq!(tuned["output"]["outcome"], "applied");
    assert_eq!(tuned["output"]["tuning"]["snapshot_chunk_bytes"], 256);
    assert_eq!(tuned["output"]["tuning"]["tick_ms"], 35);

    let bad_tune = nodes[leader]
        .argv_opts(
            &["cluster", "tune", group_id],
            json!({ "heartbeat_interval_ticks": 5, "election_timeout_min_ticks": 10 }),
        )
        .await;
    assert_eq!(bad_tune["output"]["outcome"], "invalid_tuning");
    assert_eq!(bad_tune["output"]["tuning"]["heartbeat_interval_ticks"], 2);

    wait_until!(Duration::from_secs(10), "RaftGroupConfig projected", async {
        let res = nodes[leader]
            .graphql(&format!(
                r#"query {{ RaftGroupConfig(filter: {{ group_id: {{ _eq: "{group_id}" }} }}) {{ tick_ms snapshot_chunk_bytes election_timeout_min_ticks }} }}"#
            ))
            .await;
        res["RaftGroupConfig"].as_array().is_some_and(|rows| {
            rows.iter().any(|r| {
                r["tick_ms"] == 35 && r["snapshot_chunk_bytes"] == 256 && r["election_timeout_min_ticks"] == 6
            })
        })
    });

    // 1. Idempotent task enqueue with explicit `request_id`
    let payload = "{\"pipeline\":\"summarize\",\"doc\":\"mem-42\",\"padding\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}";
    let enq1 = nodes[leader]
        .argv_opts(
            &["queue", "enqueue", group_id, "amygdala", "job-001"],
            json!({ "request_id": "req-enq-job-001", "payload": payload }),
        )
        .await;
    assert_eq!(enq1["output"]["outcome"], "enqueued");
    let enq1_idx = enq1["index"].as_u64().unwrap();

    let enq1_retry = nodes[leader]
        .argv_opts(
            &["queue", "enqueue", group_id, "amygdala", "job-001"],
            json!({ "request_id": "req-enq-job-001", "payload": payload }),
        )
        .await;
    assert_eq!(enq1_retry["output"]["outcome"], "enqueued");
    assert_eq!(enq1_retry["index"].as_u64().unwrap(), enq1_idx);

    // 2. Principal binding check + Worker A claims job-001
    let bad_principal = nodes[leader]
        .argv_opts(
            &["queue", "claim", group_id, "amygdala"],
            json!({ "worker_did": "did:key:worker-a", "principal_did": "did:key:impostor", "ttl_ticks": 50, "now_tick": 1000 }),
        )
        .await;
    assert_eq!(bad_principal["output"]["kind"], "unauthorized_principal");

    let claim1 = nodes[leader]
        .argv_opts(
            &["queue", "claim", group_id, "amygdala"],
            json!({ "worker_did": "did:key:worker-a", "principal_did": "did:key:worker-a", "ttl_ticks": 50, "now_tick": 1000 }),
        )
        .await;
    assert_eq!(claim1["output"]["outcome"], "claimed");
    assert_eq!(claim1["output"]["task_id"], "job-001");
    let tok1 = claim1["output"]["fencing_token"].as_u64().unwrap();

    // 3. SIGKILL leader while job-001 is claimed -> Worker B reclaims after expiry; zombie A rejected
    nodes[leader].kill_hard().await;
    nodes.remove(leader);
    let new_leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    let claim2 = nodes[new_leader]
        .argv_opts(
            &["claim", "task", group_id, "amygdala"],
            json!({ "worker_did": "did:key:worker-b", "principal_did": "did:key:worker-b", "ttl_ticks": 100, "now_tick": 1200 }),
        )
        .await;
    assert_eq!(claim2["output"]["outcome"], "claimed");
    assert_eq!(claim2["output"]["attempts"], 2);
    let tok2 = claim2["output"]["fencing_token"].as_u64().unwrap();
    assert!(tok2 > tok1);

    let stale_ack = nodes[new_leader]
        .argv_opts(
            &["queue", "ack", group_id, "job-001"],
            json!({ "worker_did": "did:key:worker-a", "principal_did": "did:key:worker-a", "fencing_token": tok1, "now_tick": 1250, "result": "stale" }),
        )
        .await;
    assert_eq!(stale_ack["output"]["outcome"], "stale_token");

    let good_ack = nodes[new_leader]
        .argv_opts(
            &["queue", "ack", group_id, "job-001"],
            json!({ "request_id": "req-ack-job-001", "worker_did": "did:key:worker-b", "principal_did": "did:key:worker-b", "fencing_token": tok2, "now_tick": 1250, "result": "{\"summary\":\"all_clear\"}" }),
        )
        .await;
    assert_eq!(good_ack["output"]["outcome"], "acked");

    wait_until!(Duration::from_secs(10), "RaftTaskView projected", async {
        let res = nodes[new_leader]
            .graphql(&format!(
                r#"query {{ RaftTaskView(filter: {{ group_id: {{ _eq: "{group_id}" }}, task_id: {{ _eq: "job-001" }} }}) {{ status attempts fencing_token }} }}"#
            ))
            .await;
        res["RaftTaskView"].as_array().and_then(|a| a.first()).is_some_and(|r| {
            r["status"] == "completed" && r["attempts"] == 2 && r["fencing_token"] == tok2
        })
    });

    // 4. Compact + join blank 4th node D -> multi-chunk SHA-256 snapshot restores task & live tuning
    let snap = nodes[new_leader].argv(&["log", "compact", group_id]).await;
    assert!(snap["snapshot_index"].as_u64().unwrap() >= 4);

    let mut d = NodeProc::spawn("D", tmp.path().join("d")).await;
    let peers: Vec<Value> = nodes.iter().map(NodeProc::peer_pair).collect();
    d.argv_opts(&["cluster", "join", group_id], json!({ "peers": peers })).await;
    nodes[new_leader]
        .argv_opts(&["member", "add", group_id, &d.did], json!({ "addr": d.p2p_addr }))
        .await;

    wait_until!(Duration::from_secs(15), "learner D caught up via chunked snapshot", async {
        let r = d
            .argv_opts(&["queue", "inspect", group_id, "job-001"], json!({ "linearizable": false }))
            .await;
        r["task"]["status"] == "completed" && r["task"]["fencing_token"].as_u64() == Some(tok2)
    });
    let d_cfg = d
        .argv_opts(&["cluster", "config", group_id], json!({ "linearizable": false }))
        .await;
    assert_eq!(d_cfg["tick_ms"], 35);
    assert_eq!(d_cfg["snapshot_chunk_bytes"], 256);

    d.shutdown().await;
    for n in &mut nodes {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn real_seven_process_multiraft_four_of_seven_and_overlapping_live_migration() {
    let tmp = TempDir::new().expect("tempdir");
    let mut nodes = Vec::with_capacity(7);
    for i in 0..7 {
        nodes.push(NodeProc::spawn(&format!("N{i}"), tmp.path().join(format!("n{i}"))).await);
    }

    init_group_on(&mut nodes, &[0, 1, 2, 3, 4, 5, 6], "fleet-7").await;
    init_group_on(&mut nodes, &[0, 1, 2], "alpha-3").await;
    init_group_on(&mut nodes, &[2, 3, 4], "beta-3").await;

    let fleet_l = wait_for_leader(&mut nodes, "fleet-7", Duration::from_secs(20)).await;
    let alpha_l = wait_for_leader_subset(&mut nodes, &[0, 1, 2], "alpha-3", Duration::from_secs(15)).await;
    let beta_l = wait_for_leader_subset(&mut nodes, &[2, 3, 4], "beta-3", Duration::from_secs(15)).await;

    let f_cas = nodes[fleet_l]
        .argv_opts(&["kv", "cas", "fleet-7", "fleet/epoch", "e1"], json!({ "expected_version": 0 }))
        .await;
    assert_eq!(f_cas["output"]["outcome"], "applied");
    let fleet_v1 = f_cas["output"]["version"].as_u64().unwrap();

    nodes[alpha_l]
        .argv_opts(&["kv", "put", "alpha-3", "service/owner", "amygdala-alpha"], json!({ "request_id": "alpha-init-kv" }))
        .await;
    let a_lock = nodes[alpha_l]
        .argv_opts(&["lock", "acquire", "alpha-3", "alpha-guard"], json!({ "holder_did": "did:key:old", "ttl_ticks": 20, "now_tick": 10 }))
        .await;
    let alpha_tok1 = a_lock["output"]["fencing_token"].as_u64().unwrap();
    nodes[alpha_l].argv(&["log", "compact", "alpha-3"]).await;

    let b_cas0 = nodes[beta_l]
        .argv_opts(&["kv", "cas", "beta-3", "beta/counter", "0"], json!({ "expected_version": 0 }))
        .await;
    let mut beta_ver = b_cas0["output"]["version"].as_u64().unwrap();
    assert!(nodes[beta_l].argv(&["kv", "get", "beta-3", "service/owner"]).await["entry"].is_null());

    // Live-migrate alpha-3 ({N0,N1,N2} -> {N4,N5,N6}) while interleaving CAS writes on beta-3!
    let mut alpha_members = vec![0usize, 1, 2];
    for (step, &(new_idx, old_idx)) in [(4usize, 0usize), (5, 1), (6, 2)].iter().enumerate() {
        swap_member(&mut nodes, &mut alpha_members, "alpha-3", new_idx, old_idx, "service/owner", "amygdala-alpha").await;
        let bl = wait_for_leader_subset(&mut nodes, &[2, 3, 4], "beta-3", Duration::from_secs(15)).await;
        let val = (step + 1).to_string();
        let b_next = nodes[bl]
            .argv_opts(&["kv", "cas", "beta-3", "beta/counter", &val], json!({ "expected_version": beta_ver }))
            .await;
        assert_eq!(b_next["output"]["outcome"], "applied");
        beta_ver = b_next["output"]["version"].as_u64().unwrap();
    }
    assert_eq!(alpha_members, vec![4, 5, 6]);
    let alpha_final = wait_for_leader_subset(&mut nodes, &[4, 5, 6], "alpha-3", Duration::from_secs(15)).await;
    let a_lock2 = nodes[alpha_final]
        .argv_opts(&["lock", "acquire", "alpha-3", "alpha-guard"], json!({ "holder_did": "did:key:new", "ttl_ticks": 50, "now_tick": 100 }))
        .await;
    assert_eq!(a_lock2["output"]["outcome"], "acquired");
    assert!(a_lock2["output"]["fencing_token"].as_u64().unwrap() > alpha_tok1);

    // Transfer fleet-7 leader onto N0 if needed, then SIGKILL {N0, N1, N2} (3 of 7)!
    let fl = wait_for_leader(&mut nodes, "fleet-7", Duration::from_secs(15)).await;
    if ![0, 1, 2].contains(&fl) {
        let n0_did = nodes[0].did.clone();
        nodes[fl].argv(&["leader", "transfer", "fleet-7", &n0_did]).await;
        wait_until!(Duration::from_secs(10), "fleet-7 leader moved to N0", async {
            let st = nodes[0].status("fleet-7").await;
            st["role"] == "leader" && st["committed_in_current_term"] == true
        });
    }
    for node in nodes.iter_mut().take(3) {
        node.kill_hard().await;
    }

    // Surviving 4/7 {N3..N6} elect leader, commit CAS + kv del; migrated alpha-3 unaffected!
    let fl_after = wait_for_leader_subset(&mut nodes, &[3, 4, 5, 6], "fleet-7", Duration::from_secs(20)).await;
    let f_cas2 = nodes[fl_after]
        .argv_opts(&["kv", "cas", "fleet-7", "fleet/epoch", "e2-4of7"], json!({ "expected_version": fleet_v1 }))
        .await;
    assert_eq!(f_cas2["output"]["outcome"], "applied");
    let f_del = nodes[fl_after]
        .argv_opts(&["kv", "del", "fleet-7", "fleet/epoch"], json!({ "expected_version": f_cas2["output"]["version"] }))
        .await;
    assert_eq!(f_del["output"]["deleted"], true);

    let al_after = wait_for_leader_subset(&mut nodes, &[4, 5, 6], "alpha-3", Duration::from_secs(15)).await;
    assert_eq!(nodes[al_after].argv(&["kv", "get", "alpha-3", "service/owner"]).await["entry"]["value"], "amygdala-alpha");

    for node in nodes.iter_mut().skip(3) {
        node.shutdown().await;
    }
}

struct ForkBranchSpec<'a> {
    worker: &'a str,
    cfg_val: &'a str,
    extra_shared: Option<&'a str>,
    extra_job: (&'a str, &'a str),
    ack_res: &'a str,
    base_tick: u64,
}

async fn drive_fork_branch(
    node: &mut NodeProc,
    group_id: &str,
    spec: ForkBranchSpec<'_>,
) -> (String, u64, u64) {
    if let Some(v) = spec.extra_shared {
        node.argv(&["kv", "put", group_id, "shared", v]).await;
    }
    node.argv(&["kv", "put", group_id, "cfg", spec.cfg_val]).await;
    let lock = node
        .argv_opts(
            &["lock", "acquire", group_id, "cluster-lock"],
            json!({ "holder_did": spec.worker, "ttl_ticks": 500, "now_tick": spec.base_tick }),
        )
        .await;
    let lease_tok = lock["output"]["fencing_token"].as_u64().unwrap();
    let c1 = node
        .argv_opts(
            &["queue", "claim", group_id, "amygdala"],
            json!({ "worker_did": spec.worker, "ttl_ticks": 500, "now_tick": spec.base_tick + 10 }),
        )
        .await;
    assert_eq!(c1["output"]["task_id"], "job-1");
    let t1 = c1["output"]["fencing_token"].as_u64().unwrap();
    node.argv_opts(
        &["queue", "ack", group_id, "job-1"],
        json!({ "worker_did": spec.worker, "fencing_token": t1, "now_tick": spec.base_tick + 20, "result": spec.ack_res }),
    )
    .await;
    let c2 = node
        .argv_opts(
            &["queue", "claim", group_id, "amygdala"],
            json!({ "worker_did": spec.worker, "ttl_ticks": 500, "now_tick": spec.base_tick + 30 }),
        )
        .await;
    assert_eq!(c2["output"]["task_id"], "job-2");
    let t2 = c2["output"]["fencing_token"].as_u64().unwrap();
    node.argv_opts(
        &["queue", "enqueue", group_id, "amygdala", spec.extra_job.0],
        json!({ "payload": spec.extra_job.1 }),
    )
    .await;
    let cp = node.argv(&["recovery", "checkpoint", group_id]).await;
    (cp["checkpoint_id"].as_str().unwrap().to_owned(), lease_tok, t2)
}

#[tokio::test]
async fn real_three_process_quorum_loss_dual_fork_dag_recovery_and_zombie_fencing() {
    let tmp = TempDir::new().unwrap();
    let group_id = "recovery-e2e";
    let mut nodes = spawn_cluster(tmp.path(), &["r0", "r1", "r2"], group_id).await;
    let leader = wait_for_leader(&mut nodes, group_id, Duration::from_secs(15)).await;

    // 1. Baseline committed KV + tasks + anchored checkpoint mirrored to N0 & N1
    nodes[leader].argv(&["kv", "put", group_id, "cfg", "v1"]).await;
    nodes[leader].argv(&["kv", "put", group_id, "shared", "base"]).await;
    nodes[leader].argv_opts(&["queue", "enqueue", group_id, "amygdala", "job-1"], json!({ "payload": "p1" })).await;
    nodes[leader].argv_opts(&["queue", "enqueue", group_id, "amygdala", "job-2"], json!({ "payload": "p2" })).await;

    let cp_base = nodes[leader].argv(&["recovery", "checkpoint", group_id]).await;
    let cp_base_id = cp_base["checkpoint_id"].as_str().unwrap().to_owned();
    for node in nodes.iter_mut().take(2) {
        node.argv_opts(&["recovery", "import", group_id], json!({ "checkpoints": [cp_base] })).await;
    }
    let pre = nodes[0].argv(&["recovery", "inspect", group_id]).await;
    assert_eq!(pre["lineage"]["kind"], "linear");
    assert_eq!(pre["lineage"]["head_ids"], json!([cp_base_id]));

    // 2. Quorum loss (SIGKILL N2) + accidental dual force-recovery on N0 & N1
    nodes[2].kill_hard().await;
    for i in 0..2 {
        let voter = vec![nodes[i].peer_pair()];
        nodes[i]
            .argv_opts(
                &["recovery", "force", group_id],
                json!({ "voters": voter, "from_checkpoint_id": cp_base_id }),
            )
            .await;
        wait_for_leader_subset(&mut nodes, &[i], group_id, Duration::from_secs(10)).await;
    }

    let (cp_a_id, lease_tok_a, tok_a2) = drive_fork_branch(
        &mut nodes[0],
        group_id,
        ForkBranchSpec {
            worker: "did:key:worker-a",
            cfg_val: "branch-a",
            extra_shared: None,
            extra_job: ("job-only-a", "pa"),
            ack_res: "res-a",
            base_tick: 1000,
        },
    )
    .await;
    let (cp_b_id, lease_tok_b, tok_b2) = drive_fork_branch(
        &mut nodes[1],
        group_id,
        ForkBranchSpec {
            worker: "did:key:worker-b",
            cfg_val: "branch-b",
            extra_shared: Some("branch-b-clean"),
            extra_job: ("job-only-b", "pb"),
            ack_res: "res-b",
            base_tick: 1005,
        },
    )
    .await;

    // 3. Partition heals: sync Branch B checkpoints into N0 -> fork + exact LCA detected!
    let b_insp = nodes[1].argv(&["recovery", "inspect", group_id]).await;
    nodes[0]
        .argv_opts(&["recovery", "import", group_id], json!({ "checkpoints": b_insp["checkpoints"] }))
        .await;
    let fork_insp = nodes[0].argv(&["recovery", "inspect", group_id]).await;
    assert_eq!(fork_insp["lineage"]["kind"], "forked");
    assert_eq!(fork_insp["lineage"]["lca_id"], cp_base_id);
    let heads: Vec<&str> = fork_insp["lineage"]["head_ids"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert_eq!(heads.len(), 2);
    assert!(heads.contains(&cp_a_id.as_str()) && heads.contains(&cp_b_id.as_str()));

    // 4. Fence-safe DAG reconciliation on N0 -> linear multi-parent head + clean 3-way merge + zombie fencing
    let n0_voter = vec![nodes[0].peer_pair()];
    let report = nodes[0]
        .argv_opts(
            &["recovery", "reconcile", group_id],
            json!({ "voters": n0_voter, "head_a_id": cp_a_id, "head_b_id": cp_b_id }),
        )
        .await;
    assert_eq!(report["lca_id"], cp_base_id);
    assert_eq!(report["reconcile"]["invalidated_lease_count"], 1);
    assert_eq!(report["reconcile"]["kv_conflicts"][0]["key"], "cfg");
    assert_eq!(report["reconcile"]["task_conflicts"][0]["task_id"], "job-1");

    let merged_cp_id = report["checkpoint"]["checkpoint_id"].as_str().unwrap();
    let post = nodes[0].argv(&["recovery", "inspect", group_id]).await;
    assert_eq!(post["lineage"]["kind"], "linear");
    assert_eq!(post["lineage"]["head_ids"], json!([merged_cp_id]));

    wait_for_leader_subset(&mut nodes, &[0], group_id, Duration::from_secs(10)).await;
    assert_eq!(nodes[0].argv(&["kv", "get", group_id, "shared"]).await["entry"]["value"], "branch-b-clean");
    assert!(nodes[0].argv(&["lock", "status", group_id, "cluster-lock"]).await["lease"].is_null());

    let tasks = nodes[0].argv(&["queue", "list", group_id, "amygdala"]).await["tasks"].as_array().unwrap().clone();
    let status_of = |tid: &str| tasks.iter().find(|t| t["task_id"] == tid).and_then(|t| t["status"].as_str());
    assert_eq!(status_of("job-1"), Some("completed"));
    assert_eq!(status_of("job-2"), Some("pending"));
    assert_eq!(status_of("job-only-a"), Some("pending"));
    assert_eq!(status_of("job-only-b"), Some("pending"));

    // Zombies from BOTH branches rejected; fresh Worker C gets strictly higher fencing tokens!
    let z_a = nodes[0]
        .argv_opts(
            &["lock", "renew", group_id, "cluster-lock"],
            json!({ "holder_did": "did:key:worker-a", "fencing_token": lease_tok_a, "ttl_ticks": 500, "now_tick": 1100 }),
        )
        .await;
    assert_eq!(z_a["output"]["outcome"], "not_found");
    let z_b = nodes[0]
        .argv_opts(
            &["queue", "ack", group_id, "job-2"],
            json!({ "worker_did": "did:key:worker-b", "fencing_token": tok_b2, "now_tick": 1100, "result": "zombie" }),
        )
        .await;
    assert_eq!(z_b["output"]["outcome"], "stale_token");

    let max_pre_fork = lease_tok_a.max(lease_tok_b).max(tok_a2).max(tok_b2);
    let fresh_lock = nodes[0]
        .argv_opts(
            &["lock", "acquire", group_id, "cluster-lock"],
            json!({ "holder_did": "did:key:worker-c", "ttl_ticks": 500, "now_tick": 1200 }),
        )
        .await;
    let fresh_lock_tok = fresh_lock["output"]["fencing_token"].as_u64().unwrap();
    assert_eq!(fresh_lock["output"]["outcome"], "acquired");
    assert!(fresh_lock_tok > max_pre_fork);

    let fresh_claim = nodes[0]
        .argv_opts(
            &["queue", "claim", group_id, "amygdala"],
            json!({ "worker_did": "did:key:worker-c", "ttl_ticks": 500, "now_tick": 1210 }),
        )
        .await;
    assert_eq!(fresh_claim["output"]["outcome"], "claimed");
    assert!(fresh_claim["output"]["fencing_token"].as_u64().unwrap() > fresh_lock_tok);

    nodes[0].shutdown().await;
    nodes[1].shutdown().await;
}
