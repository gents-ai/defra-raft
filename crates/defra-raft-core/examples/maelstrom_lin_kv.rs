//! Maelstrom (`jepsen-io/maelstrom`) `lin-kv` workload driver for `defra-raft-core`.
//!
//! Zero `tokio`, zero extra crates: pure `std::thread` + `std::sync::mpsc` driving
//! `defra_raft_core::RaftNode` with linearizable `ReadIndex` reads, replicated
//! `write`/`cas`, and follower-to-leader forwarding over Maelstrom's JSON stdin/stdout
//! network. Verified by Aphyr's Knossos linearizability checker under `--nemesis partition`.

use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use defra_raft_core::{
    sha256_hex, ConfState, EntryPayload, HardState, RaftAction, RaftConfig, RaftMessage, RaftNode,
    Role, SnapshotData,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const TICK_MS: u64 = 50;
const HEARTBEAT_TICKS: u64 = 2;
const ELECTION_MIN_TICKS: u64 = 6;
const ELECTION_MAX_TICKS: u64 = 12;
const COMPACT_EVERY_APPLIED: u64 = 128;

// Maelstrom standard error codes:
// 11 = temporarily-unavailable (definite -> Jepsen :fail; safe ONLY before log append or on reads)
// 13 = crash (indefinite -> Jepsen :info; REQUIRED after log append when outcome is unknown)
// 20 = key-does-not-exist (definite -> Jepsen :fail)
// 22 = precondition-failed (definite -> Jepsen :fail)
const ERR_TEMP_UNAVAILABLE: i64 = 11;
const ERR_INDETERMINATE: i64 = 13;
const ERR_KEY_NOT_FOUND: i64 = 20;
const ERR_PRECONDITION_FAILED: i64 = 22;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum LinKvCmd {
    Write { key: String, value: Value },
    Cas { key: String, from: Value, to: Value },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CmdOutcome {
    WriteOk,
    CasOk,
    Err { code: i64, text: String },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct KvState {
    last_applied: u64,
    data: BTreeMap<String, Value>,
}

impl KvState {
    fn apply(&mut self, index: u64, cmd: LinKvCmd) -> CmdOutcome {
        self.last_applied = index;
        match cmd {
            LinKvCmd::Write { key, value } => {
                self.data.insert(key, value);
                CmdOutcome::WriteOk
            }
            LinKvCmd::Cas { key, from, to } => match self.data.get(&key) {
                None => CmdOutcome::Err {
                    code: ERR_KEY_NOT_FOUND,
                    text: "key does not exist".into(),
                },
                Some(cur) if *cur == from => {
                    self.data.insert(key, to);
                    CmdOutcome::CasOk
                }
                Some(_) => CmdOutcome::Err {
                    code: ERR_PRECONDITION_FAILED,
                    text: "precondition failed".into(),
                },
            },
        }
    }
}

struct Rng64(u64);

impl Rng64 {
    fn from_seed(seed: &str) -> Self {
        let hex = sha256_hex(seed.as_bytes());
        let v = u64::from_str_radix(&hex[..16], 16).unwrap_or(0x9e37_79b9_7f4a_7c15);
        Self(v.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            lo
        } else {
            lo + (self.next_u64() % (hi - lo + 1))
        }
    }
}

struct ReplyTarget {
    dest: String,
    in_reply_to: Value,
    /// When set, wrap the client reply inside `fwd_reply` back to the forwarding follower.
    fwd_via: Option<String>,
}

struct PendingRead {
    target: ReplyTarget,
    key: String,
    ready_index: Option<u64>,
}

struct NodeDriver {
    self_id: String,
    raft: RaftNode,
    kv: KvState,
    rng: Rng64,
    next_read_id: u64,
    pending_writes: BTreeMap<(u64, u64), ReplyTarget>,
    pending_reads: BTreeMap<u64, PendingRead>,
    uncompacted: u64,
    compact_every: u64,
    stdout: io::BufWriter<io::Stdout>,
}

impl NodeDriver {
    fn new(self_id: String, node_ids: Vec<String>) -> Self {
        let mut rng = Rng64::from_seed(&self_id);
        let mut cfg = RaftConfig::new(&self_id);
        cfg.election_timeout_ticks = rng.range(ELECTION_MIN_TICKS, ELECTION_MAX_TICKS);
        cfg.heartbeat_interval_ticks = HEARTBEAT_TICKS;
        if let Ok(raw) = std::env::var("DEFRA_RAFT_SNAP_CHUNK_BYTES") {
            if let Ok(v) = raw.parse::<usize>() {
                cfg.snapshot_chunk_bytes = v.max(32);
            }
        }
        let compact_every = std::env::var("DEFRA_RAFT_COMPACT_EVERY")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(COMPACT_EVERY_APPLIED);
        let raft = RaftNode::new(
            cfg,
            HardState::default(),
            None,
            Vec::new(),
            ConfState::with_voters(node_ids),
        );
        Self {
            self_id,
            raft,
            kv: KvState::default(),
            rng,
            next_read_id: 1,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            uncompacted: 0,
            compact_every,
            stdout: io::BufWriter::new(io::stdout()),
        }
    }

    fn send_raw(&mut self, dest: &str, body: Value) {
        let msg = json!({
            "src": self.self_id,
            "dest": dest,
            "body": body,
        });
        let _ = writeln!(self.stdout, "{msg}");
        let _ = self.stdout.flush();
    }

    fn reply_client(&mut self, target: ReplyTarget, mut body: Value) {
        if let Some(obj) = body.as_object_mut() {
            obj.insert("in_reply_to".into(), target.in_reply_to.clone());
        }
        match target.fwd_via {
            Some(via) => self.send_raw(
                &via,
                json!({
                    "type": "fwd_reply",
                    "client_dest": target.dest,
                    "client_body": body,
                }),
            ),
            None => self.send_raw(&target.dest, body),
        }
    }

    fn reply_err(&mut self, target: ReplyTarget, code: i64, text: &str) {
        self.reply_client(
            target,
            json!({ "type": "error", "code": code, "text": text }),
        );
    }

    fn handle_message(&mut self, env: Value) {
        let src = env.get("src").and_then(Value::as_str).unwrap_or("").to_owned();
        let Some(body) = env.get("body") else { return };
        let msg_type = body.get("type").and_then(Value::as_str).unwrap_or("");

        match msg_type {
            "raft_rpc" => {
                let Some(raw_msg) = body.get("msg").cloned() else { return };
                let Ok(rpc) = serde_json::from_value::<RaftMessage>(raw_msg) else { return };
                if rpc.sender_did() != src {
                    return;
                }
                let actions = self.raft.step_message_with_validator(rpc, |snap| {
                    serde_json::from_slice::<KvState>(&snap.bytes)
                        .is_ok_and(|s| s.last_applied == snap.meta.index)
                });
                self.execute_actions(actions);
            }
            "fwd_reply" => {
                if let (Some(dest), Some(client_body)) = (
                    body.get("client_dest").and_then(Value::as_str),
                    body.get("client_body").cloned(),
                ) {
                    self.send_raw(dest, client_body);
                }
            }
            "fwd_req" => {
                let client_src = body
                    .get("client_src")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let Some(inner) = body.get("inner") else { return };
                let msg_id = inner.get("msg_id").cloned().unwrap_or(Value::Null);
                let target = ReplyTarget {
                    dest: client_src,
                    in_reply_to: msg_id,
                    fwd_via: Some(src),
                };
                self.handle_client_op(target, inner);
            }
            "read" | "write" | "cas" => {
                let msg_id = body.get("msg_id").cloned().unwrap_or(Value::Null);
                if self.raft.role() != Role::Leader {
                    if let Some(leader) = self.raft.leader_did().map(str::to_owned) {
                        if leader != self.self_id {
                            self.send_raw(
                                &leader,
                                json!({
                                    "type": "fwd_req",
                                    "client_src": src,
                                    "inner": body,
                                }),
                            );
                            return;
                        }
                    }
                }
                let target = ReplyTarget {
                    dest: src,
                    in_reply_to: msg_id,
                    fwd_via: None,
                };
                self.handle_client_op(target, body);
            }
            _ => {}
        }
    }

    fn handle_client_op(&mut self, target: ReplyTarget, body: &Value) {
        let op = body.get("type").and_then(Value::as_str).unwrap_or("");
        let key = body
            .get("key")
            .map(|v| v.to_string())
            .unwrap_or_default();
        match op {
            "read" => {
                let req_id = self.next_read_id;
                self.next_read_id += 1;
                match self.raft.request_read_index(req_id) {
                    Ok(actions) => {
                        self.pending_reads.insert(
                            req_id,
                            PendingRead {
                                target,
                                key,
                                ready_index: None,
                            },
                        );
                        self.execute_actions(actions);
                    }
                    Err(err) => self.reply_err(target, ERR_TEMP_UNAVAILABLE, &err.to_string()),
                }
            }
            "write" => {
                let value = body.get("value").cloned().unwrap_or(Value::Null);
                let cmd = LinKvCmd::Write { key, value };
                self.propose(target, cmd);
            }
            "cas" => {
                let from = body.get("from").cloned().unwrap_or(Value::Null);
                let to = body.get("to").cloned().unwrap_or(Value::Null);
                let cmd = LinKvCmd::Cas { key, from, to };
                self.propose(target, cmd);
            }
            _ => self.reply_err(target, ERR_TEMP_UNAVAILABLE, "unsupported op"),
        }
    }

    fn propose(&mut self, target: ReplyTarget, cmd: LinKvCmd) {
        let bytes = match serde_json::to_vec(&cmd) {
            Ok(b) => b,
            Err(e) => {
                self.reply_err(target, ERR_TEMP_UNAVAILABLE, &e.to_string());
                return;
            }
        };
        let term = self.raft.current_term();
        match self.raft.propose_command(bytes) {
            Ok((idx, actions)) => {
                self.pending_writes.insert((term, idx), target);
                self.execute_actions(actions);
            }
            Err(err) => self.reply_err(target, ERR_TEMP_UNAVAILABLE, &err.to_string()),
        }
    }

    fn on_tick(&mut self) {
        let actions = self.raft.tick();
        self.execute_actions(actions);
    }

    fn execute_actions(&mut self, actions: Vec<RaftAction>) {
        let mut outbound = Vec::new();
        let mut commit_target: Option<u64> = None;

        for action in actions {
            match action {
                RaftAction::PersistHardState(_) => {}
                RaftAction::PersistEntries { truncate_from, .. } => {
                    if let Some(from_idx) = truncate_from {
                        let displaced: Vec<_> = self
                            .pending_writes
                            .keys()
                            .copied()
                            .filter(|&(_, idx)| idx >= from_idx)
                            .collect();
                        for k in displaced {
                            if let Some(target) = self.pending_writes.remove(&k) {
                                self.reply_err(target, ERR_INDETERMINATE, "log truncated (outcome unknown)");
                            }
                        }
                    }
                }
                RaftAction::PersistSnapshot { snapshot, .. } => {
                    if let Ok(state) = serde_json::from_slice::<KvState>(&snapshot.bytes) {
                        if state.last_applied == snapshot.meta.index {
                            self.kv = state;
                        }
                    }
                }
                RaftAction::Send { to_did, msg } => outbound.push((to_did, msg)),
                RaftAction::CommitUpTo(idx) => {
                    commit_target = Some(commit_target.map_or(idx, |c| c.max(idx)));
                }
                RaftAction::ReadIndexReady {
                    request_id,
                    read_index,
                } => {
                    if let Some(pr) = self.pending_reads.get_mut(&request_id) {
                        pr.ready_index = Some(read_index);
                    }
                }
                RaftAction::ReadIndexFailed { request_id, reason } => {
                    if let Some(pr) = self.pending_reads.remove(&request_id) {
                        self.reply_err(pr.target, ERR_TEMP_UNAVAILABLE, &reason);
                    }
                }
                RaftAction::RedrawElectionTimeout | RaftAction::LeaderChanged(_) => {
                    let next = self.rng.range(ELECTION_MIN_TICKS, ELECTION_MAX_TICKS);
                    self.raft.set_election_timeout_ticks(next);
                }
            }
        }

        for (to_did, msg) in outbound {
            self.send_raw(&to_did, json!({ "type": "raft_rpc", "msg": msg }));
        }

        if let Some(target_idx) = commit_target {
            for idx in (self.kv.last_applied + 1)..=target_idx {
                let Some(entry) = self.raft.entry_at(idx).cloned() else {
                    break;
                };
                match entry.payload {
                    EntryPayload::Noop | EntryPayload::ConfChange { .. } => {
                        self.kv.last_applied = entry.index;
                    }
                    EntryPayload::Command { data } => {
                        if let Ok(cmd) = serde_json::from_slice::<LinKvCmd>(&data) {
                            let outcome = self.kv.apply(entry.index, cmd);
                            self.uncompacted += 1;
                            if let Some(target) = self.pending_writes.remove(&(entry.term, entry.index)) {
                                match outcome {
                                    CmdOutcome::WriteOk => {
                                        self.reply_client(target, json!({ "type": "write_ok" }));
                                    }
                                    CmdOutcome::CasOk => {
                                        self.reply_client(target, json!({ "type": "cas_ok" }));
                                    }
                                    CmdOutcome::Err { code, text } => {
                                        self.reply_err(target, code, &text);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if self.uncompacted >= self.compact_every
                && !self.raft.has_inflight_snapshot_transfers()
            {
                let applied = self.kv.last_applied.min(self.raft.commit_index());
                let min_gap = (self.compact_every / 4).max(2);
                if applied > self.raft.snapshot_index().saturating_add(min_gap) {
                    if let Ok(bytes) = serde_json::to_vec(&self.kv) {
                        if let Some(snap) = self.raft.prepare_snapshot(applied, bytes) {
                            let snap: SnapshotData = snap;
                            self.raft.commit_compaction(snap);
                            self.uncompacted = 0;
                        }
                    }
                }
            }
        }

        // Serve any linearizable reads whose ReadIndex has been applied.
        let satisfied: Vec<u64> = self
            .pending_reads
            .iter()
            .filter(|(_, pr)| pr.ready_index.is_some_and(|ri| self.kv.last_applied >= ri))
            .map(|(&id, _)| id)
            .collect();
        for id in satisfied {
            if let Some(pr) = self.pending_reads.remove(&id) {
                match self.kv.data.get(&pr.key).cloned() {
                    Some(val) => {
                        self.reply_client(pr.target, json!({ "type": "read_ok", "value": val }));
                    }
                    None => {
                        self.reply_err(pr.target, ERR_KEY_NOT_FOUND, "key does not exist");
                    }
                }
            }
        }

        // Fail pending writes with indefinite `crash` (:info) if we stepped down after appending;
        // read-only ReadIndex ops had no side effect so definite `temporarily-unavailable` is safe.
        if self.raft.role() != Role::Leader {
            for (_, target) in std::mem::take(&mut self.pending_writes) {
                self.reply_err(target, ERR_INDETERMINATE, "stepped down from leader (outcome unknown)");
            }
            for (_, pr) in std::mem::take(&mut self.pending_reads) {
                self.reply_err(pr.target, ERR_TEMP_UNAVAILABLE, "stepped down from leader");
            }
        }
    }
}

fn main() {
    let (tx, rx) = mpsc::channel::<Value>();
    thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines().map_while(Result::ok) {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(&line) {
                if tx.send(val).is_err() {
                    break;
                }
            }
        }
    });

    // Wait for Maelstrom `init`.
    let mut driver: Option<NodeDriver> = None;
    let mut buffered = Vec::new();
    while driver.is_none() {
        let Ok(env) = rx.recv() else { return };
        let is_init = env
            .get("body")
            .and_then(|b| b.get("type"))
            .and_then(Value::as_str)
            == Some("init");
        if is_init {
            let src = env.get("src").and_then(Value::as_str).unwrap_or("").to_owned();
            let body = &env["body"];
            let msg_id = body.get("msg_id").cloned().unwrap_or(Value::Null);
            let node_id = body
                .get("node_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let node_ids: Vec<String> = body
                .get("node_ids")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let mut d = NodeDriver::new(node_id, node_ids);
            d.send_raw(&src, json!({ "type": "init_ok", "in_reply_to": msg_id }));
            driver = Some(d);
        } else {
            buffered.push(env);
        }
    }

    let mut driver = driver.unwrap();
    for env in buffered {
        driver.handle_message(env);
    }

    let tick_dur = Duration::from_millis(TICK_MS);
    let mut next_tick = Instant::now() + tick_dur;
    loop {
        let wait = next_tick.saturating_duration_since(Instant::now());
        match rx.recv_timeout(wait) {
            Ok(env) => driver.handle_message(env),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                driver.on_tick();
                next_tick = Instant::now() + tick_dur;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        if Instant::now() >= next_tick {
            driver.on_tick();
            next_tick = Instant::now() + tick_dur;
        }
    }
}
