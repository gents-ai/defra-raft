mod groups;
mod host;
mod store;

use groups::MultiRaftActor;
use host::{ActorEvent, HostClient};

const MAX_CATCHUP_TICKS_PER_WAKE: u64 = 4;

pub fn run_event_loop<H>(host: &mut H) -> Result<(), String>
where
    H: HostClient,
{
    let mut actor = MultiRaftActor::boot(host)?;
    let mut last_tick_ms = host.monotonic_ms();
    loop {
        let tick_ms = actor.min_tick_ms();
        let now_mono = host.monotonic_ms();
        let elapsed = now_mono.saturating_sub(last_tick_ms);
        if elapsed >= tick_ms {
            let ticks = (elapsed / tick_ms).min(MAX_CATCHUP_TICKS_PER_WAKE);
            let wall_ms = host.wall_clock_ms();
            for _ in 0..ticks {
                actor.on_tick(host, wall_ms);
            }
            last_tick_ms = now_mono;
            continue;
        }
        let remaining_ms = (tick_ms - elapsed).max(1);
        match host.next_event(remaining_ms)? {
            ActorEvent::Tick { now_ms } => {
                last_tick_ms = host.monotonic_ms();
                actor.on_tick(host, now_ms);
            }
            ActorEvent::P2p {
                protocol,
                peer_id,
                from_did,
                payload_b64,
            } => actor.on_p2p(host, &protocol, &peer_id, &from_did, &payload_b64),
            ActorEvent::CollectionChanged { collection } => {
                actor.on_collection_changed(host, &collection)
            }
            ActorEvent::Call {
                call_id,
                caller_did,
                payload_b64,
            } => actor.on_call(host, &call_id, &caller_did, &payload_b64),
            ActorEvent::Shutdown => break,
        }
    }
    Ok(())
}

#[cfg(target_arch = "wasm32")]
fn main() {
    let mut host = host::WasmHost::new();
    if let Err(err) = run_event_loop(&mut host) {
        eprintln!("raft_actor error: {err}");
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    eprintln!("raft_actor is a wasm32-wasip1 Gents background pack actor");
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD as B64;
    use base64::Engine as _;
    use serde_json::{json, Map, Value};
    use std::collections::{BTreeMap, BTreeSet, VecDeque};

    struct SimNode {
        did: String,
        addr: String,
        kv: BTreeMap<Vec<u8>, Vec<u8>>,
        docs: BTreeMap<String, Vec<Map<String, Value>>>,
        tombstones: BTreeSet<String>,
        enforce_tombstones: bool,
        next_doc_id: u64,
        outbox: VecDeque<(String, String, Vec<u8>)>,
        call_replies: BTreeMap<String, Result<Value, String>>,
        next_call_seq: u64,
        kv_batches: usize,
        p2p_sends: usize,
        p2p_bytes: usize,
        doc_queries: usize,
        doc_mutates: usize,
    }

    impl SimNode {
        fn new(did: &str, addr: &str) -> Self {
            Self {
                did: did.to_owned(),
                addr: addr.to_owned(),
                kv: BTreeMap::new(),
                docs: BTreeMap::new(),
                tombstones: BTreeSet::new(),
                enforce_tombstones: false,
                next_doc_id: 1,
                outbox: VecDeque::new(),
                call_replies: BTreeMap::new(),
                next_call_seq: 1,
                kv_batches: 0,
                p2p_sends: 0,
                p2p_bytes: 0,
                doc_queries: 0,
                doc_mutates: 0,
            }
        }

        fn reset_counters(&mut self) {
            self.kv_batches = 0;
            self.p2p_sends = 0;
            self.p2p_bytes = 0;
            self.doc_queries = 0;
            self.doc_mutates = 0;
        }

        fn insert_doc(&mut self, col: &str, mut fields: Map<String, Value>) -> String {
            let id = format!("doc-{}", self.next_doc_id);
            self.next_doc_id += 1;
            fields.insert("_docID".into(), json!(id));
            self.docs.entry(col.to_owned()).or_default().push(fields);
            id
        }
    }

    impl HostClient for SimNode {
        fn raw_call(&mut self, req: &Value) -> Result<Value, String> {
            let op = req.get("op").and_then(Value::as_str).unwrap_or("");
            match op {
                "node_info" => Ok(json!({
                    "ok": true,
                    "self_did": self.did,
                    "listen_addrs": [self.addr],
                })),
                "kv_scan" => {
                    let prefix = B64
                        .decode(req.get("prefix_b64").and_then(Value::as_str).unwrap_or(""))
                        .unwrap();
                    let entries: Vec<[String; 2]> = self
                        .kv
                        .iter()
                        .filter(|(k, _)| k.starts_with(&prefix))
                        .map(|(k, v)| [B64.encode(k), B64.encode(v)])
                        .collect();
                    Ok(json!({ "ok": true, "entries": entries }))
                }
                "kv_batch" => {
                    self.kv_batches += 1;
                    for op in req.get("ops").and_then(Value::as_array).unwrap() {
                        match op.get("op").and_then(Value::as_str).unwrap() {
                            "put" => {
                                let k = B64.decode(op["key_b64"].as_str().unwrap()).unwrap();
                                let v = B64.decode(op["value_b64"].as_str().unwrap()).unwrap();
                                self.kv.insert(k, v);
                            }
                            "delete" => {
                                let k = B64.decode(op["key_b64"].as_str().unwrap()).unwrap();
                                self.kv.remove(&k);
                            }
                            "delete_prefix" => {
                                let p = B64.decode(op["prefix_b64"].as_str().unwrap()).unwrap();
                                self.kv.retain(|k, _| !k.starts_with(&p));
                            }
                            "delete_range" => {
                                let p = B64.decode(op["prefix_b64"].as_str().unwrap()).unwrap();
                                let s = op["start_b64"].as_str().map(|x| B64.decode(x).unwrap());
                                let e = op["end_b64"].as_str().map(|x| B64.decode(x).unwrap());
                                self.kv.retain(|k, _| {
                                    if !k.starts_with(&p) {
                                        return true;
                                    }
                                    let ge_s = s.as_ref().is_none_or(|st| k >= st);
                                    let lt_e = e.as_ref().is_none_or(|en| k < en);
                                    !(ge_s && lt_e)
                                });
                            }
                            other => return Err(format!("unknown kv op {other}")),
                        }
                    }
                    Ok(json!({ "ok": true }))
                }
                "p2p_send" => {
                    let addr = req["peer_addr"].as_str().unwrap().to_owned();
                    let proto = req["protocol"].as_str().unwrap().to_owned();
                    let payload = B64.decode(req["payload_b64"].as_str().unwrap()).unwrap();
                    self.p2p_sends += 1;
                    self.p2p_bytes += payload.len();
                    self.outbox.push_back((addr, proto, payload));
                    Ok(json!({ "ok": true }))
                }
                "doc_query" => {
                    self.doc_queries += 1;
                    let col = req["collection"].as_str().unwrap();
                    let filter = req.get("filter").and_then(Value::as_object);
                    let rows: Vec<Value> = self
                        .docs
                        .get(col)
                        .into_iter()
                        .flatten()
                        .filter(|row| match filter {
                            None => true,
                            Some(f) => f.iter().all(|(k, cond)| {
                                cond.get("_eq")
                                    .is_none_or(|expected| row.get(k) == Some(expected))
                            }),
                        })
                        .cloned()
                        .map(Value::Object)
                        .collect();
                    Ok(json!({ "ok": true, "rows": rows }))
                }
                "doc_mutate" => {
                    self.doc_mutates += 1;
                    let col = req["collection"].as_str().unwrap();
                    let action = req["action"].as_str().unwrap();
                    let fields = req["fields"].as_object().cloned().unwrap_or_default();
                    match action {
                        "create" => {
                            if self.enforce_tombstones
                                && matches!(col, "RaftKvView" | "RaftLeaseView" | "RaftTaskView")
                            {
                                let content_id = format!(
                                    "bae-{}",
                                    defra_raft_core::sha256_hex(
                                        format!("{col}:{}", Value::Object(fields.clone())).as_bytes()
                                    )
                                );
                                if self.tombstones.contains(&content_id) {
                                    return Ok(json!({
                                        "ok": false,
                                        "error": format!("tombstoned content-addressed docID {content_id}")
                                    }));
                                }
                                let mut row = fields;
                                row.insert("_docID".into(), json!(content_id));
                                self.docs.entry(col.to_owned()).or_default().push(row);
                                return Ok(json!({ "ok": true, "doc_id": content_id }));
                            }
                            let id = self.insert_doc(col, fields);
                            return Ok(json!({ "ok": true, "doc_id": id }));
                        }
                        "update" => {
                            let id = req["doc_id"].as_str().unwrap();
                            if let Some(rows) = self.docs.get_mut(col) {
                                if let Some(row) = rows
                                    .iter_mut()
                                    .find(|r| r.get("_docID").and_then(Value::as_str) == Some(id))
                                {
                                    for (k, v) in fields {
                                        row.insert(k, v);
                                    }
                                }
                            }
                        }
                        "delete" => {
                            let id = req["doc_id"].as_str().unwrap();
                            if self.enforce_tombstones {
                                self.tombstones.insert(id.to_owned());
                            }
                            if let Some(rows) = self.docs.get_mut(col) {
                                rows.retain(|r| r.get("_docID").and_then(Value::as_str) != Some(id));
                            }
                        }
                        _ => {}
                    }
                    Ok(json!({ "ok": true }))
                }
                "call_reply" => {
                    let call_id = req["call_id"].as_str().unwrap().to_owned();
                    let ok = req.get("ok").and_then(Value::as_bool).unwrap_or(true);
                    if ok {
                        let raw = req
                            .get("payload_b64")
                            .and_then(Value::as_str)
                            .map(|b| B64.decode(b).unwrap())
                            .unwrap_or_default();
                        let val: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                        self.call_replies.insert(call_id, Ok(val));
                    } else {
                        let err = req
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("error")
                            .to_owned();
                        self.call_replies.insert(call_id, Err(err));
                    }
                    Ok(json!({ "ok": true }))
                }
                _ => Ok(json!({ "ok": true, "event": { "kind": "shutdown" } })),
            }
        }
    }

    struct SimCluster {
        dids: Vec<String>,
        addrs: Vec<String>,
        hosts: Vec<SimNode>,
        actors: Vec<MultiRaftActor>,
        isolated: std::collections::BTreeSet<usize>,
        step: u64,
    }

    impl SimCluster {
        fn new(n: usize) -> Self {
            let dids: Vec<String> = (1..=n).map(|i| format!("did:key:n{i}")).collect();
            let addrs: Vec<String> = (1..=n).map(|i| format!("addr-{i}")).collect();
            let mut hosts: Vec<SimNode> = dids
                .iter()
                .zip(addrs.iter())
                .map(|(d, a)| SimNode::new(d, a))
                .collect();
            let actors: Vec<MultiRaftActor> = hosts
                .iter_mut()
                .map(|h| MultiRaftActor::boot(h).expect("boot"))
                .collect();
            Self {
                dids,
                addrs,
                hosts,
                actors,
                isolated: Default::default(),
                step: 0,
            }
        }

        fn encode_call_payload(group_id: &str, request_id: &str, cmd_body: Value) -> String {
            let bytes = serde_json::to_vec(&json!({
                "group_id": group_id,
                "request_id": request_id,
                "command": cmd_body,
            }))
            .expect("encode call payload");
            B64.encode(bytes)
        }

        fn submit_cmd(
            &mut self,
            node: usize,
            group_id: &str,
            request_id: &str,
            principal: &str,
            cmd_body: Value,
        ) -> String {
            let seq = self.hosts[node].next_call_seq;
            self.hosts[node].next_call_seq += 1;
            let call_id = format!("call-{seq}");
            let payload_b64 = Self::encode_call_payload(group_id, request_id, cmd_body);
            self.actors[node].on_call(&mut self.hosts[node], &call_id, principal, &payload_b64);
            call_id
        }

        fn create_group(&mut self, group_id: &str) {
            let mut peer_addrs = Map::new();
            for (d, a) in self.dids.iter().zip(self.addrs.iter()) {
                peer_addrs.insert(d.clone(), json!(a));
            }
            for i in 0..self.hosts.len() {
                self.submit_cmd(
                    i,
                    group_id,
                    "create-1",
                    "did:key:op",
                    json!({ "op": "cluster_create", "voters": self.dids, "peer_addrs": peer_addrs }),
                );
            }
        }

        fn drive(&mut self, ticks: u64) {
            for _ in 0..ticks {
                self.step += 1;
                let now_ms = self.step * 50;
                for i in 0..self.hosts.len() {
                    self.actors[i].on_tick(&mut self.hosts[i], now_ms);
                }
                for src in 0..self.hosts.len() {
                    let from_did = self.hosts[src].did.clone();
                    let from_addr = self.hosts[src].addr.clone();
                    while let Some((to_addr, proto, payload)) = self.hosts[src].outbox.pop_front() {
                        if self.isolated.contains(&src) {
                            continue;
                        }
                        if let Some(dst) = self.addrs.iter().position(|a| *a == to_addr) {
                            if !self.isolated.contains(&dst) {
                                self.actors[dst].on_p2p(
                                    &mut self.hosts[dst],
                                    &proto,
                                    &from_addr,
                                    &from_did,
                                    &B64.encode(&payload),
                                );
                            }
                        }
                    }
                }
            }
        }

        fn leader(&self, group_id: &str) -> Option<usize> {
            (0..self.hosts.len()).find(|&i| {
                !self.isolated.contains(&i)
                    && self.hosts[i]
                        .docs
                        .get("RaftGroupStatus")
                        .is_some_and(|rows| {
                            rows.iter().any(|r| {
                                r.get("group_id").and_then(Value::as_str) == Some(group_id)
                                    && r.get("role").and_then(Value::as_str) == Some("leader")
                            })
                        })
            })
        }

        fn wait_leader(&mut self, group_id: &str) -> usize {
            for _ in 0..80 {
                if let Some(l) = self.leader(group_id) {
                    return l;
                }
                self.drive(1);
            }
            panic!("no leader elected for {group_id}");
        }

        fn call_reply(&self, node: usize, call_id: &str) -> &Result<Value, String> {
            self.hosts[node]
                .call_replies
                .get(call_id)
                .unwrap_or_else(|| panic!("missing call_reply for {call_id}"))
        }

        fn call_ok(&self, node: usize, call_id: &str) -> &Value {
            self.call_reply(node, call_id)
                .as_ref()
                .unwrap_or_else(|e| panic!("call {call_id} failed unexpectedly: {e}"))
        }
    }

    #[test]
    fn three_node_wasm_actor_elects_leader_replicates_kv_and_survives_restart() {
        let mut c = SimCluster::new(3);
        c.create_group("swarm-a");
        let leader = c.wait_leader("swarm-a");

        let cmd_id = c.submit_cmd(
            leader,
            "swarm-a",
            "req-kv-1",
            "did:key:agent1",
            json!({ "op": "kv_cas", "key": "release", "value": "v1", "expected_version": 0 }),
        );
        c.drive(20);

        assert_eq!(c.call_ok(leader, &cmd_id)["status"], "committed");
        assert!(
            !c.hosts[leader].docs.contains_key("RaftCommand"),
            "sibling actor_calls must never write RaftCommand docs to DefraDB"
        );
        for i in 0..3 {
            let kv_rows = c.hosts[i].docs.get("RaftKvView").expect("RaftKvView projected");
            assert!(
                kv_rows.iter().any(|r| {
                    r.get("key").and_then(Value::as_str) == Some("release")
                        && r.get("value").and_then(Value::as_str) == Some("v1")
                        && r.get("version").and_then(Value::as_i64).is_some_and(|v| v >= 1)
                }),
                "node {i} missing replicated kv entry: {kv_rows:?}"
            );
        }

        c.hosts[0].docs.clear();
        let rebooted = MultiRaftActor::boot(&mut c.hosts[0]).expect("reboot node 0");
        assert!(rebooted.min_tick_ms() >= 10);
        assert!(c.hosts[0].docs.contains_key("RaftGroupStatus"));
    }

    #[test]
    fn lease_and_task_queue_fencing_across_cluster() {
        let mut c = SimCluster::new(3);
        c.create_group("jobs");
        let leader = c.wait_leader("jobs");

        let lock_id = c.submit_cmd(
            leader,
            "jobs",
            "lock-1",
            "did:key:worker-a",
            json!({ "op": "lock_acquire", "name": "deploy", "holder_did": "", "ttl_ticks": 30_000, "now_tick": 0 }),
        );
        let enq_id = c.submit_cmd(
            leader,
            "jobs",
            "enq-1",
            "did:key:worker-a",
            json!({ "op": "task_enqueue", "queue": "amygdala", "task_id": "t-1", "payload": "{\"k\":1}" }),
        );
        let claim_id = c.submit_cmd(
            leader,
            "jobs",
            "claim-1",
            "did:key:worker-a",
            json!({ "op": "task_claim", "queue": "amygdala", "worker_did": "", "ttl_ticks": 30_000, "now_tick": 0 }),
        );
        c.drive(25);

        assert_eq!(c.call_ok(leader, &lock_id)["status"], "committed");
        assert_eq!(c.call_ok(leader, &enq_id)["status"], "committed");
        let claim_res = c.call_ok(leader, &claim_id);
        let token = claim_res["output"]["fencing_token"].as_u64().expect("fencing_token");

        // Stale token ack must be rejected; valid token ack completes task across all 3 nodes.
        let bad_ack = c.submit_cmd(
            leader,
            "jobs",
            "ack-bad",
            "did:key:worker-a",
            json!({ "op": "task_ack", "task_id": "t-1", "worker_did": "", "fencing_token": token + 99, "result": "stale" }),
        );
        let good_ack = c.submit_cmd(
            leader,
            "jobs",
            "ack-ok",
            "did:key:worker-a",
            json!({ "op": "task_ack", "task_id": "t-1", "worker_did": "", "fencing_token": token, "result": "done" }),
        );
        c.drive(25);

        let bad_res = c.call_ok(leader, &bad_ack);
        assert_eq!(bad_res["output"]["outcome"], "stale_token");
        for i in 0..3 {
            let tasks = c.hosts[i].docs.get("RaftTaskView").expect("RaftTaskView");
            assert!(tasks.iter().any(|t| {
                t["task_id"] == "t-1" && t["status"] == "completed" && t["result"] == "done"
            }));
        }
        assert_eq!(c.call_ok(leader, &good_ack)["status"], "committed");
    }

    #[test]
    fn leader_failover_and_checkpoint_anchoring() {
        let mut c = SimCluster::new(3);
        c.create_group("ha");
        let first_leader = c.wait_leader("ha");

        c.submit_cmd(
            first_leader,
            "ha",
            "kv-before",
            "did:key:op",
            json!({ "op": "kv_put", "key": "epoch", "value": "1" }),
        );
        c.drive(20);

        // Isolate the first leader; the remaining quorum elects a new leader and commits.
        c.isolated.insert(first_leader);
        let next_leader = c.wait_leader("ha");
        assert_ne!(next_leader, first_leader);

        let cp_id = c.submit_cmd(
            next_leader,
            "ha",
            "cp-1",
            "did:key:op",
            json!({ "op": "recovery_checkpoint" }),
        );
        c.drive(10);
        assert_eq!(c.call_ok(next_leader, &cp_id)["status"], "committed");
        let cps = c.hosts[next_leader]
            .docs
            .get("RaftCheckpoint")
            .expect("RaftCheckpoint anchored");
        assert_eq!(cps.len(), 1);
    }

    #[test]
    fn rejects_spoofed_and_unauthorized_p2p_rpcs() {
        let mut c = SimCluster::new(3);
        c.create_group("sec");
        let leader = c.wait_leader("sec");

        // Spoofed CBOR envelope where verified_from_did != envelope.from_did is dropped silently.
        let spoof = groups::RaftEnvelope {
            group_id: "sec".into(),
            from_did: "did:key:n1".into(),
            to_did: c.dids[leader].clone(),
            msg: defra_raft_core::RaftMessage::TimeoutNow {
                term: 999,
                from_did: "did:key:n1".into(),
            },
        };
        let bytes = store::cbor_encode(&spoof).expect("encode spoof");
        c.actors[leader].on_p2p(
            &mut c.hosts[leader],
            groups::RAFT_RPC_PROTOCOL,
            "addr-evil",
            "did:key:attacker",
            &B64.encode(&bytes),
        );
        assert_eq!(c.leader("sec"), Some(leader));
    }

    #[test]
    fn actor_survives_packet_loss_crash_restarts_and_snapshot_install_with_identical_state() {
        let mut c = SimCluster::new(3);
        c.create_group("chaos");
        let first_leader = c.wait_leader("chaos");

        // Lower snapshot_threshold_entries to 6 via replicated GroupTune so compaction + InstallSnapshot fire!
        let tune_id = c.submit_cmd(
            first_leader,
            "chaos",
            "tune-snap",
            "did:key:op",
            json!({
                "op": "group_tune",
                "snapshot_threshold_entries": 6,
                "snapshot_chunk_bytes": 256
            }),
        );
        c.drive(20);
        assert_eq!(c.call_ok(first_leader, &tune_id)["status"], "committed");

        // Isolate follower 2 while writing 25 KV entries so the leader compacts past its log.
        let lagging = (0..3).find(|&i| i != first_leader).unwrap();
        c.isolated.insert(lagging);
        for k in 0..25u64 {
            let leader = c.wait_leader("chaos");
            let id = c.submit_cmd(
                leader,
                "chaos",
                &format!("put-{k}"),
                "did:key:op",
                json!({ "op": "kv_put", "key": format!("k{k}"), "value": format!("v{k}") }),
            );
            c.drive(12);
            assert_eq!(c.call_ok(leader, &id)["status"], "committed");
        }

        // Crash and reboot the leader from its Regolith KV WAL (`kv_batch` persisted state)!
        let pre_crash_leader = c.wait_leader("chaos");
        c.hosts[pre_crash_leader].docs.clear();
        c.actors[pre_crash_leader] =
            MultiRaftActor::boot(&mut c.hosts[pre_crash_leader]).expect("reboot leader from WAL");

        // Reconnect lagging follower (must catch up via chunked SHA-256 InstallSnapshot + tail)!
        c.isolated.remove(&lagging);
        c.drive(80);

        // Crash and reboot the newly caught-up follower from its snapshot + WAL too!
        c.hosts[lagging].docs.clear();
        c.actors[lagging] =
            MultiRaftActor::boot(&mut c.hosts[lagging]).expect("reboot lagging follower from WAL");
        c.drive(40);

        // Every node MUST project the exact same 25 KV entries into RaftKvView!
        for i in 0..3 {
            let rows = c.hosts[i].docs.get("RaftKvView").expect("RaftKvView");
            for k in 0..25u64 {
                let key = format!("k{k}");
                let val = format!("v{k}");
                assert!(
                    rows.iter().any(|r| {
                        r.get("key").and_then(Value::as_str) == Some(key.as_str())
                            && r.get("value").and_then(Value::as_str) == Some(val.as_str())
                    }),
                    "node {i} missing {key}={val} after compaction, InstallSnapshot, and WAL reboots"
                );
            }
        }
    }

    #[test]
    fn batched_commands_and_incremental_views_minimize_host_calls_and_wire_bytes() {
        let mut c = SimCluster::new(3);
        c.create_group("perf");
        let leader = c.wait_leader("perf");
        c.drive(4);
        for h in &mut c.hosts {
            h.reset_counters();
        }

        // Deliver 40 sibling actor_calls in one batch -> ONE kv_batch + ONE broadcast + ZERO RaftCommand docs!
        let mut call_ids = Vec::new();
        let mut batch = Vec::new();
        for k in 0..40u64 {
            let seq = c.hosts[leader].next_call_seq;
            c.hosts[leader].next_call_seq += 1;
            let call_id = format!("call-{seq}");
            let payload_b64 = SimCluster::encode_call_payload(
                "perf",
                &format!("batch-k{k}"),
                json!({ "op": "kv_put", "key": format!("k{k}"), "value": format!("v{k}") }),
            );
            call_ids.push(call_id.clone());
            batch.push((call_id, "did:key:op".to_owned(), payload_b64));
        }

        c.actors[leader].on_calls(&mut c.hosts[leader], batch);
        let kv_batches_after_propose = c.hosts[leader].kv_batches;
        let p2p_sends_after_propose = c.hosts[leader].p2p_sends;
        let p2p_bytes_after_propose = c.hosts[leader].p2p_bytes;

        c.drive(6);

        for id in &call_ids {
            assert_eq!(c.call_ok(leader, id)["status"], "committed");
        }
        // All 3 nodes project all 40 KV entries identically, with ZERO RaftCommand docs!
        for i in 0..3 {
            let rows = c.hosts[i].docs.get("RaftKvView").expect("RaftKvView");
            assert_eq!(rows.len(), 40, "node {i} must project all 40 KV rows");
            assert!(!c.hosts[i].docs.contains_key("RaftCommand"));
        }

        // Verify batching: 1 WAL kv_batch & 2 P2P sends (1 per follower) for all 40 commands!
        assert_eq!(
            kv_batches_after_propose, 1,
            "40 queued commands must commit in 1 batched WAL kv_batch"
        );
        assert_eq!(
            p2p_sends_after_propose, 2,
            "40 queued commands must broadcast in 2 P2P sends (1 per follower)"
        );
        assert!(
            p2p_bytes_after_propose < 14_000,
            "CBOR-encoded 40-command AppendEntries to 2 peers should stay compact (got {p2p_bytes_after_propose} B)"
        );
        // Verify incremental views: ~40 RaftKvView creates + status, ZERO RaftCommand mutates!
        assert!(
            c.hosts[leader].doc_mutates <= 45,
            "incremental view projection without RaftCommand should stay <= 45 doc_mutates (got {})",
            c.hosts[leader].doc_mutates
        );

        // Now update 1 single key out of 40 and verify incremental update takes <= 2 doc_mutates!
        c.hosts[leader].reset_counters();
        let upd_id = c.submit_cmd(
            leader,
            "perf",
            "upd-k7",
            "did:key:op",
            json!({ "op": "kv_put", "key": "k7", "value": "updated-7" }),
        );
        c.drive(4);
        assert_eq!(c.call_ok(leader, &upd_id)["status"], "committed");
        // 1 RaftKvView update + at most 1 status update = <= 2 mutates (ZERO RaftCommand docs)!
        assert!(
            c.hosts[leader].doc_mutates <= 2,
            "updating 1 key out of 40 must NOT rewrite the other 39 view rows (got {} doc_mutates)",
            c.hosts[leader].doc_mutates
        );
    }

    #[test]
    fn crash_reboot_and_delete_recreate_never_collide_with_defradb_tombstones() {
        let mut c = SimCluster::new(3);
        for h in &mut c.hosts {
            h.enforce_tombstones = true;
        }
        c.create_group("tomb");
        let leader = c.wait_leader("tomb");

        // Lower snapshot_threshold_entries to 16 so failover + writes trigger InstallSnapshot.
        let tune_id = c.submit_cmd(
            leader,
            "tomb",
            "tune",
            "did:key:op",
            json!({
                "op": "group_tune",
                "tuning": {
                    "tick_ms": 50,
                    "election_timeout_min_ticks": 6,
                    "election_timeout_max_ticks": 12,
                    "heartbeat_interval_ticks": 2,
                    "snapshot_threshold_entries": 16,
                    "max_entries_per_append": 32,
                    "max_append_bytes": 65536,
                    "snapshot_chunk_bytes": 512
                }
            }),
        );
        c.drive(10);
        assert_eq!(c.call_ok(leader, &tune_id)["status"], "committed");

        // Commit 10 KV entries (below compaction threshold 16).
        for k in 0..10u64 {
            let id = c.submit_cmd(
                leader,
                "tomb",
                &format!("pre-{k}"),
                "did:key:op",
                json!({ "op": "kv_put", "key": format!("k{k}"), "value": format!("v{k}") }),
            );
            c.drive(6);
            assert_eq!(c.call_ok(leader, &id)["status"], "committed");
        }

        // Delete k3 and recreate k3 with the EXACT same value: must mint a fresh docID via updated_at_index!
        let del_id = c.submit_cmd(
            leader,
            "tomb",
            "del-k3",
            "did:key:op",
            json!({ "op": "kv_delete", "key": "k3" }),
        );
        c.drive(6);
        assert_eq!(c.call_ok(leader, &del_id)["status"], "committed");

        let rec_id = c.submit_cmd(
            leader,
            "tomb",
            "recreate-k3",
            "did:key:op",
            json!({ "op": "kv_put", "key": "k3", "value": "v3" }),
        );
        c.drive(6);
        assert_eq!(c.call_ok(leader, &rec_id)["status"], "committed");

        // Crash & isolate the old leader BEFORE compaction (preserving its DefraDB docs & WAL).
        c.isolated.insert(leader);
        let new_leader = c.wait_leader("tomb");
        assert_ne!(new_leader, leader);

        // Commit 10 more KV writes on surviving majority to cross snapshot_threshold_entries=16.
        for k in 10..20u64 {
            let id = c.submit_cmd(
                new_leader,
                "tomb",
                &format!("post-{k}"),
                "did:key:op",
                json!({ "op": "kv_put", "key": format!("k{k}"), "value": format!("v{k}") }),
            );
            c.drive(6);
            assert_eq!(c.call_ok(new_leader, &id)["status"], "committed");
        }

        // Reboot crashed former leader with its existing DefraDB docs intact + WAL intact, then reconnect!
        c.actors[leader] = MultiRaftActor::boot(&mut c.hosts[leader]).expect("reboot crashed leader");
        assert_eq!(
            c.hosts[leader].docs.get("RaftKvView").map_or(0, Vec::len),
            10,
            "cold boot before WAL replay must NOT delete & tombstone existing RaftKvView rows"
        );
        c.isolated.remove(&leader);
        c.drive(80);

        // All 3 nodes MUST project all 20 KV entries with zero tombstone collisions!
        for i in 0..3 {
            let rows = c.hosts[i].docs.get("RaftKvView").expect("RaftKvView");
            assert_eq!(rows.len(), 20, "node {i} must project all 20 keys (got {})", rows.len());
            for k in 0..20u64 {
                let key = format!("k{k}");
                let val = format!("v{k}");
                assert!(
                    rows.iter().any(|r| {
                        r.get("key").and_then(Value::as_str) == Some(key.as_str())
                            && r.get("value").and_then(Value::as_str) == Some(val.as_str())
                    }),
                    "node {i} missing {key}={val} after tombstone-checked delete+recreate and crash recovery"
                );
            }
        }
    }

    #[test]
    fn actor_prunes_checkpoints_and_tasks_with_zero_command_docs() {
        let mut c = SimCluster::new(3);
        c.create_group("prune");
        let leader = c.wait_leader("prune");
        c.drive(4);

        // Submit 300 KV puts in batches of 30 via sibling actor_calls -> 0 RaftCommand docs!
        for batch in 0..10u64 {
            let mut calls = Vec::new();
            for k in 0..30u64 {
                let n = batch * 30 + k;
                let seq = c.hosts[leader].next_call_seq;
                c.hosts[leader].next_call_seq += 1;
                let payload_b64 = SimCluster::encode_call_payload(
                    "prune",
                    &format!("p-{n}"),
                    json!({ "op": "kv_put", "key": format!("k{}", n % 16), "value": format!("v-{n}") }),
                );
                calls.push((format!("call-{seq}"), "did:key:op".to_owned(), payload_b64));
            }
            c.actors[leader].on_calls(&mut c.hosts[leader], calls);
            c.drive(6);
        }
        assert_eq!(
            c.hosts[leader].docs.get("RaftCommand").map_or(0, Vec::len),
            0,
            "sibling actor_calls must create zero RaftCommand docs"
        );
        // Active KV working set stays exactly 16 keys on every node!
        for i in 0..3 {
            assert_eq!(c.hosts[i].docs.get("RaftKvView").map_or(0, Vec::len), 16);
        }

        // Trigger 12 distinct recovery checkpoints -> RaftCheckpoint must stay pruned <= 8!
        for cp in 0..12u64 {
            c.submit_cmd(
                leader,
                "prune",
                &format!("cp-kv-{cp}"),
                "did:key:op",
                json!({ "op": "kv_put", "key": "k0", "value": format!("cp-{cp}") }),
            );
            c.drive(4);
            c.submit_cmd(
                leader,
                "prune",
                &format!("cp-{cp}"),
                "did:key:op",
                json!({ "op": "recovery_checkpoint" }),
            );
            c.drive(2);
        }
        let cp_rows = c.hosts[leader].docs.get("RaftCheckpoint").map_or(0, Vec::len);
        assert!(
            cp_rows <= 8,
            "RaftCheckpoint rows must be pruned <= 8 (got {cp_rows})"
        );

        // Enqueue, claim, and ack MAX_TERMINAL_TASKS + 20 tasks -> RaftTaskView must stay <= 128!
        for t in 0..148u64 {
            let tid = format!("pt-{t}");
            c.submit_cmd(
                leader,
                "prune",
                &format!("enq-{t}"),
                "did:key:op",
                json!({ "op": "task_enqueue", "task_id": tid, "queue": "pq", "payload": "p" }),
            );
            c.drive(4);
            let claim_id = c.submit_cmd(
                leader,
                "prune",
                &format!("clm-{t}"),
                "did:key:w",
                json!({ "op": "task_claim", "queue": "pq", "worker_did": "did:key:w", "ttl_ticks": 5000 }),
            );
            c.drive(4);
            let tok = c.call_ok(leader, &claim_id)["output"]["fencing_token"]
                .as_u64()
                .unwrap();
            let ack_id = c.submit_cmd(
                leader,
                "prune",
                &format!("ack-{t}"),
                "did:key:w",
                json!({ "op": "task_ack", "task_id": format!("pt-{t}"), "worker_did": "did:key:w", "fencing_token": tok, "result": "ok" }),
            );
            c.drive(4);
            assert_eq!(c.call_ok(leader, &ack_id)["status"], "committed");
        }
        for i in 0..3 {
            let tv = c.hosts[i].docs.get("RaftTaskView").map_or(0, Vec::len);
            assert!(
                tv <= 128,
                "node {i} RaftTaskView must be pruned <= 128 (got {tv})"
            );
        }
    }

    #[test]
    fn continuous_non_tick_events_do_not_starve_election_ticks() {
        struct BurstHost {
            sim: SimNode,
            mono_ms: u64,
            sent_create: bool,
            remaining_bursts: usize,
        }

        impl HostClient for BurstHost {
            fn monotonic_ms(&self) -> u64 {
                self.mono_ms
            }

            fn wall_clock_ms(&self) -> u64 {
                1_000 + self.mono_ms
            }

            fn raw_call(&mut self, req: &Value) -> Result<Value, String> {
                if req.get("op").and_then(Value::as_str) == Some("next_event") {
                    if !self.sent_create {
                        self.sent_create = true;
                        let payload_b64 = SimCluster::encode_call_payload(
                            "starve",
                            "create",
                            json!({
                                "op": "cluster_create",
                                "voters": ["did:key:n1", "did:key:n2", "did:key:n3"],
                                "peer_addrs": {
                                    "did:key:n1": "p1@127.0.0.1:4101",
                                    "did:key:n2": "p2@127.0.0.1:4102",
                                    "did:key:n3": "p3@127.0.0.1:4103",
                                }
                            }),
                        );
                        return Ok(json!({
                            "ok": true,
                            "event": {
                                "kind": "call",
                                "call_id": "call-create",
                                "caller_did": "did:key:op",
                                "payload_b64": payload_b64
                            }
                        }));
                    }
                    if self.remaining_bursts == 0 {
                        return Ok(json!({ "ok": true, "event": { "kind": "shutdown" } }));
                    }
                    self.remaining_bursts -= 1;
                    // Advance monotonic clock by 10ms per CollectionChanged (< 50ms tick_ms),
                    // so the host never emits ActorEvent::Tick.
                    self.mono_ms += 10;
                    return Ok(json!({
                        "ok": true,
                        "event": { "kind": "collection_changed", "collection": "RaftPeer" }
                    }));
                }
                self.sim.raw_call(req)
            }
        }

        let sim = SimNode::new("did:key:n1", "p1@127.0.0.1:4101");

        // 150 bursts * 10ms = 1500ms (>= 30 ticks at 50ms), well past max election timeout (20 ticks).
        let mut host = BurstHost {
            sim,
            mono_ms: 0,
            sent_create: false,
            remaining_bursts: 150,
        };
        run_event_loop(&mut host).expect("event loop should exit cleanly on shutdown");

        assert!(
            host.sim.p2p_sends > 0,
            "election ticks must fire and send PreVote/RequestVote even when non-tick events arrive every 10ms without ActorEvent::Tick"
        );
    }
}
