//! Deterministic Raft chaos simulator + Porcupine-style WGL linearizability checker.
//!
//! Runs across dozens of PRNG seeds injecting:
//! - Symmetric & asymmetric network partitions
//! - Packet drops, duplicates, and out-of-order delivery
//! - Node crashes & reboots reloading persisted HardState, WAL entries, and snapshots
//! - Aggressive log compaction + chunked InstallSnapshot mid-chaos
//! - Concurrent linearizable `Read` (via `ReadIndex`), `Write`, and `Cas` client ops
//!
//! Continuously asserts:
//! 1. ElectionSafety (at most one leader per term across the entire run)
//! 2. LogMatching / StateMachineSafety (identical committed entries at every index)
//! 3. Strict real-time linearizability via backtracking WGL search with memoized visited states.

use std::collections::{BTreeMap, BTreeSet};

use defra_raft_core::{
    ConfState, EntryPayload, HardState, RaftAction, RaftConfig, RaftEntry, RaftMessage, RaftNode,
    Role, SnapshotData,
};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Deterministic PRNG (splitmix64)
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, lo: u64, hi_excl: u64) -> u64 {
        lo + (self.next_u64() % (hi_excl - lo).max(1))
    }

    fn chance(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

// ---------------------------------------------------------------------------
// Linearizable CAS-Register History & Porcupine/WGL Linearizability Checker
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum RegOp {
    Read,
    Write(u8),
    Cas { from: u8, to: u8 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegRes {
    ReadVal(Option<u8>),
    WriteOk,
    CasOk,
    CasFail,
    /// Indefinite outcome (leader stepped down / crashed after log append).
    /// May linearize as having happened at any point during `[invoke, end]` OR not at all.
    Indeterminate,
}

#[derive(Debug, Clone)]
struct HistoryOp {
    op: RegOp,
    res: RegRes,
    invoke: u64,
    complete: u64,
}

fn step_model(state: Option<u8>, op: RegOp, res: RegRes) -> Option<Option<u8>> {
    match (op, res) {
        (RegOp::Read, RegRes::ReadVal(v)) => (state == v).then_some(state),
        (RegOp::Write(v), RegRes::WriteOk) => Some(Some(v)),
        (RegOp::Cas { from, to }, RegRes::CasOk) => (state == Some(from)).then_some(Some(to)),
        (RegOp::Cas { from, .. }, RegRes::CasFail) => (state != Some(from)).then_some(state),
        (RegOp::Write(v), RegRes::Indeterminate) => Some(Some(v)),
        (RegOp::Cas { from, to }, RegRes::Indeterminate) => {
            if state == Some(from) {
                Some(Some(to))
            } else {
                Some(state)
            }
        }
        _ => None,
    }
}

/// Porcupine-style backtracking linearizability verifier for a single CAS register.
/// Definite operations (`res != Indeterminate`) MUST each linearize exactly once
/// respecting real-time order (`a.complete < b.invoke => a before b`).
/// Indeterminate operations MAY linearize at most once (or be omitted if never committed).
fn check_linearizable(ops: &[HistoryOp]) -> Result<(), String> {
    let n = ops.len();
    assert!(n <= 128, "history slice exceeded 128 ops ({n})");
    let mut definite_mask: u128 = 0;
    for (i, h) in ops.iter().enumerate() {
        if h.res != RegRes::Indeterminate {
            definite_mask |= 1u128 << i;
        }
    }

    let mut visited: BTreeSet<(u128, Option<u8>)> = BTreeSet::new();
    let mut stack: Vec<(u128, Option<u8>)> = vec![(0u128, None)];

    while let Some((done, state)) = stack.pop() {
        if (done & definite_mask) == definite_mask {
            return Ok(());
        }
        if !visited.insert((done, state)) {
            continue;
        }

        // Minimum completion time among all remaining *definite* operations:
        // any next op `i` that linearizes now must have `ops[i].invoke <= min_complete`
        // (otherwise it started strictly after some unlinearized definite op already finished).
        let mut min_complete = u64::MAX;
        for (i, h) in ops.iter().enumerate() {
            if (done & (1u128 << i)) == 0 && h.res != RegRes::Indeterminate {
                min_complete = min_complete.min(h.complete);
            }
        }

        for (i, h) in ops.iter().enumerate() {
            if (done & (1u128 << i)) != 0 {
                continue;
            }
            if h.invoke > min_complete {
                continue;
            }
            if let Some(next_state) = step_model(state, h.op, h.res) {
                let next_done = done | (1u128 << i);
                if !visited.contains(&(next_done, next_state)) {
                    stack.push((next_done, next_state));
                }
            }
        }
    }

    Err(format!(
        "linearizability violation across {} operations (explored {} states):\n{:#?}",
        ops.len(),
        visited.len(),
        ops
    ))
}

// ---------------------------------------------------------------------------
// Simulated Persistent Disk + Chaos Network + Raft Cluster
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RegState {
    last_applied: u64,
    value: Option<u8>,
}

#[derive(Debug, Clone, Default)]
struct DurableDisk {
    hard_state: HardState,
    snapshot: Option<SnapshotData>,
    entries: BTreeMap<u64, RaftEntry>,
}

struct PendingWrite {
    hist_idx: usize,
}

struct PendingRead {
    hist_idx: usize,
    ready_index: Option<u64>,
}

struct SimNode {
    did: String,
    disk: DurableDisk,
    raft: RaftNode,
    sm: RegState,
    pending_writes: BTreeMap<(u64, u64), PendingWrite>,
    pending_reads: BTreeMap<u64, PendingRead>,
    next_read_id: u64,
    uncompacted: u64,
    crashed: bool,
}

struct InFlight {
    deliver_at: u64,
    from: usize,
    to: usize,
    msg: RaftMessage,
}

struct ChaosCluster {
    dids: Vec<String>,
    nodes: Vec<SimNode>,
    net: Vec<InFlight>,
    /// Directed link matrix: `blocked[from][to] == true` drops messages `from -> to`.
    blocked: Vec<Vec<bool>>,
    rng: Rng,
    time: u64,
    leaders_by_term: BTreeMap<u64, String>,
    committed_log: BTreeMap<u64, (u64, Vec<u8>)>,
    history: Vec<HistoryOp>,
}

impl ChaosCluster {
    fn new(n: usize, seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let dids: Vec<String> = (0..n).map(|i| format!("did:key:n{i}")).collect();
        let mut nodes = Vec::with_capacity(n);
        for did in &dids {
            let mut cfg = RaftConfig::new(did);
            cfg.election_timeout_ticks = rng.gen_range(5, 11);
            cfg.heartbeat_interval_ticks = 2;
            cfg.snapshot_chunk_bytes = 64; // force multi-chunk snapshots!
            let raft = RaftNode::new(
                cfg,
                HardState::default(),
                None,
                Vec::new(),
                ConfState::with_voters(dids.clone()),
            );
            nodes.push(SimNode {
                did: did.clone(),
                disk: DurableDisk::default(),
                raft,
                sm: RegState::default(),
                pending_writes: BTreeMap::new(),
                pending_reads: BTreeMap::new(),
                next_read_id: 1,
                uncompacted: 0,
                crashed: false,
            });
        }
        Self {
            dids,
            nodes,
            net: Vec::new(),
            blocked: vec![vec![false; n]; n],
            rng,
            time: 0,
            leaders_by_term: BTreeMap::new(),
            committed_log: BTreeMap::new(),
            history: Vec::new(),
        }
    }

    fn check_invariants(&mut self) {
        // 1. ElectionSafety: at most one leader per term across the entire execution.
        for node in &self.nodes {
            if !node.crashed && node.raft.role() == Role::Leader {
                let term = node.raft.current_term();
                if let Some(prev) = self.leaders_by_term.get(&term) {
                    assert_eq!(
                        prev, &node.did,
                        "ElectionSafety violated in term {term}: both {prev} and {} elected leader",
                        node.did
                    );
                } else {
                    self.leaders_by_term.insert(term, node.did.clone());
                }
            }
        }
    }

    fn execute_actions(&mut self, idx: usize, actions: Vec<RaftAction>) {
        let mut outbound = Vec::new();
        let mut commit_target: Option<u64> = None;

        // Phase 1: Durable disk persistence FIRST.
        for action in actions {
            match action {
                RaftAction::PersistHardState(hs) => {
                    self.nodes[idx].disk.hard_state = hs;
                }
                RaftAction::PersistEntries {
                    truncate_from,
                    entries,
                } => {
                    if let Some(from) = truncate_from {
                        self.nodes[idx].disk.entries.retain(|&k, _| k < from);
                        let displaced: Vec<_> = self.nodes[idx]
                            .pending_writes
                            .keys()
                            .copied()
                            .filter(|&(_, log_idx)| log_idx >= from)
                            .collect();
                        for key in displaced {
                            if let Some(pw) = self.nodes[idx].pending_writes.remove(&key) {
                                self.history[pw.hist_idx].res = RegRes::Indeterminate;
                                self.history[pw.hist_idx].complete = self.time;
                            }
                        }
                    }
                    for entry in entries {
                        self.nodes[idx].disk.entries.insert(entry.index, entry);
                    }
                }
                RaftAction::PersistSnapshot {
                    snapshot,
                    clear_all_entries,
                } => {
                    let state: RegState =
                        serde_json::from_slice(&snapshot.bytes).expect("valid snapshot");
                    assert_eq!(state.last_applied, snapshot.meta.index);
                    if clear_all_entries {
                        self.nodes[idx].disk.entries.clear();
                    } else {
                        let snap_idx = snapshot.meta.index;
                        self.nodes[idx].disk.entries.retain(|&k, _| k > snap_idx);
                    }
                    self.nodes[idx].disk.snapshot = Some(snapshot);
                    self.nodes[idx].sm = state;
                }
                RaftAction::Send { to_did, msg } => outbound.push((to_did, msg)),
                RaftAction::CommitUpTo(c) => {
                    commit_target = Some(commit_target.map_or(c, |prev| prev.max(c)));
                }
                RaftAction::ReadIndexReady {
                    request_id,
                    read_index,
                } => {
                    if let Some(pr) = self.nodes[idx].pending_reads.get_mut(&request_id) {
                        pr.ready_index = Some(read_index);
                    }
                }
                RaftAction::ReadIndexFailed { request_id, .. } => {
                    if let Some(pr) = self.nodes[idx].pending_reads.remove(&request_id) {
                        self.history[pr.hist_idx].res = RegRes::Indeterminate;
                        self.history[pr.hist_idx].complete = self.time;
                    }
                }
                RaftAction::RedrawElectionTimeout | RaftAction::LeaderChanged(_) => {
                    let next = self.rng.gen_range(5, 11);
                    self.nodes[idx].raft.set_election_timeout_ticks(next);
                }
            }
        }

        // Phase 2: Enqueue outbound RPCs into the chaos network (drops, reordering, duplicates).
        for (to_did, msg) in outbound {
            let Some(dst) = self.dids.iter().position(|d| d == &to_did) else {
                continue;
            };
            if self.blocked[idx][dst] {
                continue;
            }
            if self.rng.chance(1, 12) {
                continue; // random packet drop
            }
            let delay = self.rng.gen_range(0, 3);
            self.net.push(InFlight {
                deliver_at: self.time + delay,
                from: idx,
                to: dst,
                msg: msg.clone(),
            });
            if self.rng.chance(1, 15) {
                // occasional duplicate delivery
                self.net.push(InFlight {
                    deliver_at: self.time + delay + self.rng.gen_range(1, 4),
                    from: idx,
                    to: dst,
                    msg,
                });
            }
        }

        // Phase 3: Apply committed entries & verify StateMachineSafety.
        if let Some(target) = commit_target {
            for log_idx in (self.nodes[idx].sm.last_applied + 1)..=target {
                let entry = self.nodes[idx]
                    .raft
                    .entry_at(log_idx)
                    .expect("committed entry present")
                    .clone();
                match entry.payload {
                    EntryPayload::Noop | EntryPayload::ConfChange { .. } => {
                        self.nodes[idx].sm.last_applied = entry.index;
                    }
                    EntryPayload::Command { data } => {
                        // StateMachineSafety: every node applying `log_idx` MUST see the exact same (term, data).
                        if let Some((prev_term, prev_data)) = self.committed_log.get(&entry.index) {
                            assert_eq!(
                                (*prev_term, prev_data.as_slice()),
                                (entry.term, data.as_slice()),
                                "StateMachineSafety violated at index {}",
                                entry.index
                            );
                        } else {
                            self.committed_log
                                .insert(entry.index, (entry.term, data.clone()));
                        }

                        let op: RegOp = serde_json::from_slice(&data).expect("decode RegOp");
                        self.nodes[idx].sm.last_applied = entry.index;
                        let res = match op {
                            RegOp::Write(v) => {
                                self.nodes[idx].sm.value = Some(v);
                                RegRes::WriteOk
                            }
                            RegOp::Cas { from, to } => {
                                if self.nodes[idx].sm.value == Some(from) {
                                    self.nodes[idx].sm.value = Some(to);
                                    RegRes::CasOk
                                } else {
                                    RegRes::CasFail
                                }
                            }
                            RegOp::Read => RegRes::ReadVal(self.nodes[idx].sm.value),
                        };
                        self.nodes[idx].uncompacted += 1;
                        if let Some(pw) = self.nodes[idx]
                            .pending_writes
                            .remove(&(entry.term, entry.index))
                        {
                            self.history[pw.hist_idx].res = res;
                            self.history[pw.hist_idx].complete = self.time;
                        }
                    }
                }
            }

            // Aggressive log compaction every 8 applied entries to exercise InstallSnapshot under chaos!
            if self.nodes[idx].uncompacted >= 8
                && !self.nodes[idx].raft.has_inflight_snapshot_transfers()
            {
                let applied = self.nodes[idx]
                    .sm
                    .last_applied
                    .min(self.nodes[idx].raft.commit_index());
                if applied > self.nodes[idx].raft.snapshot_index().saturating_add(2) {
                    let bytes = serde_json::to_vec(&self.nodes[idx].sm).unwrap();
                    if let Some(snap) = self.nodes[idx].raft.prepare_snapshot(applied, bytes) {
                        let snap_idx = snap.meta.index;
                        self.nodes[idx].disk.entries.retain(|&k, _| k > snap_idx);
                        self.nodes[idx].disk.snapshot = Some(snap.clone());
                        self.nodes[idx].raft.commit_compaction(snap);
                        self.nodes[idx].uncompacted = 0;
                    }
                }
            }
        }

        // Complete satisfied ReadIndex reads.
        let applied = self.nodes[idx].sm.last_applied;
        let ready: Vec<u64> = self.nodes[idx]
            .pending_reads
            .iter()
            .filter(|(_, pr)| pr.ready_index.is_some_and(|ri| applied >= ri))
            .map(|(&id, _)| id)
            .collect();
        for id in ready {
            if let Some(pr) = self.nodes[idx].pending_reads.remove(&id) {
                self.history[pr.hist_idx].res = RegRes::ReadVal(self.nodes[idx].sm.value);
                self.history[pr.hist_idx].complete = self.time;
            }
        }

        // Step-down clears pending client ops as indeterminate.
        if self.nodes[idx].raft.role() != Role::Leader {
            for (_, pw) in std::mem::take(&mut self.nodes[idx].pending_writes) {
                self.history[pw.hist_idx].res = RegRes::Indeterminate;
                self.history[pw.hist_idx].complete = self.time;
            }
            for (_, pr) in std::mem::take(&mut self.nodes[idx].pending_reads) {
                self.history[pr.hist_idx].res = RegRes::Indeterminate;
                self.history[pr.hist_idx].complete = self.time;
            }
        }

        self.check_invariants();
    }

    fn crash_node(&mut self, idx: usize) {
        self.nodes[idx].crashed = true;
        for (_, pw) in std::mem::take(&mut self.nodes[idx].pending_writes) {
            self.history[pw.hist_idx].res = RegRes::Indeterminate;
            self.history[pw.hist_idx].complete = self.time;
        }
        for (_, pr) in std::mem::take(&mut self.nodes[idx].pending_reads) {
            self.history[pr.hist_idx].res = RegRes::Indeterminate;
            self.history[pr.hist_idx].complete = self.time;
        }
    }

    fn reboot_node(&mut self, idx: usize) {
        let did = self.nodes[idx].did.clone();
        let disk = self.nodes[idx].disk.clone();
        let mut sm = RegState::default();
        if let Some(snap) = &disk.snapshot {
            sm = serde_json::from_slice(&snap.bytes).expect("valid disk snapshot");
        }
        let mut cfg = RaftConfig::new(&did);
        cfg.election_timeout_ticks = self.rng.gen_range(5, 11);
        cfg.heartbeat_interval_ticks = 2;
        cfg.snapshot_chunk_bytes = 64;
        let entries: Vec<RaftEntry> = disk.entries.values().cloned().collect();
        let raft = RaftNode::new(
            cfg,
            disk.hard_state,
            disk.snapshot,
            entries,
            ConfState::with_voters(self.dids.clone()),
        );
        self.nodes[idx].raft = raft;
        self.nodes[idx].sm = sm;
        self.nodes[idx].uncompacted = 0;
        self.nodes[idx].crashed = false;
    }

    fn submit_random_op(&mut self) {
        if self.history.len() >= 100 {
            return;
        }
        // Pick a live leader if one exists.
        let leaders: Vec<usize> = (0..self.nodes.len())
            .filter(|&i| !self.nodes[i].crashed && self.nodes[i].raft.role() == Role::Leader)
            .collect();
        if leaders.is_empty() {
            return;
        }
        let target = leaders[self.rng.gen_range(0, leaders.len() as u64) as usize];
        let kind = self.rng.gen_range(0, 3);
        let op = match kind {
            0 => RegOp::Read,
            1 => RegOp::Write(self.rng.gen_range(0, 4) as u8),
            _ => RegOp::Cas {
                from: self.rng.gen_range(0, 4) as u8,
                to: self.rng.gen_range(0, 4) as u8,
            },
        };

        match op {
            RegOp::Read => {
                let req_id = self.nodes[target].next_read_id;
                self.nodes[target].next_read_id += 1;
                if let Ok(actions) = self.nodes[target].raft.request_read_index(req_id) {
                    let hist_idx = self.history.len();
                    self.history.push(HistoryOp {
                        op,
                        res: RegRes::Indeterminate,
                        invoke: self.time,
                        complete: u64::MAX,
                    });
                    self.nodes[target].pending_reads.insert(
                        req_id,
                        PendingRead {
                            hist_idx,
                            ready_index: None,
                        },
                    );
                    self.execute_actions(target, actions);
                }
            }
            RegOp::Write(_) | RegOp::Cas { .. } => {
                let bytes = serde_json::to_vec(&op).unwrap();
                let term = self.nodes[target].raft.current_term();
                if let Ok((log_idx, actions)) = self.nodes[target].raft.propose_command(bytes) {
                    let hist_idx = self.history.len();
                    self.history.push(HistoryOp {
                        op,
                        res: RegRes::Indeterminate,
                        invoke: self.time,
                        complete: u64::MAX,
                    });
                    self.nodes[target]
                        .pending_writes
                        .insert((term, log_idx), PendingWrite { hist_idx });
                    self.execute_actions(target, actions);
                }
            }
        }
    }

    fn inject_fault(&mut self) {
        let n = self.nodes.len();
        match self.rng.gen_range(0, 5) {
            0 => {
                // Heal all partitions & reboot all crashed nodes.
                self.blocked = vec![vec![false; n]; n];
                for i in 0..n {
                    if self.nodes[i].crashed {
                        self.reboot_node(i);
                    }
                }
            }
            1 => {
                // Isolate one node (symmetric partition).
                let victim = self.rng.gen_range(0, n as u64) as usize;
                self.blocked = vec![vec![false; n]; n];
                for i in 0..n {
                    if i != victim {
                        self.blocked[victim][i] = true;
                        self.blocked[i][victim] = true;
                    }
                }
            }
            2 => {
                // Asymmetric partition: drop one directed link.
                let a = self.rng.gen_range(0, n as u64) as usize;
                let b = (a + 1) % n;
                self.blocked[a][b] = true;
            }
            3 => {
                // Crash one node (at most 1 crashed in 3-node or 2 in 5-node so quorum survives).
                let max_crashed = (n - 1) / 2;
                let cur_crashed = self.nodes.iter().filter(|x| x.crashed).count();
                if cur_crashed < max_crashed {
                    let victim = self.rng.gen_range(0, n as u64) as usize;
                    if !self.nodes[victim].crashed {
                        self.crash_node(victim);
                    }
                }
            }
            _ => {
                // Reboot a crashed node if any.
                if let Some(i) = self.nodes.iter().position(|x| x.crashed) {
                    self.reboot_node(i);
                }
            }
        }
    }

    fn step_tick(&mut self) {
        self.time += 1;

        // Deliver due messages in randomized order.
        let mut due = Vec::new();
        let mut later = Vec::new();
        for pkt in std::mem::take(&mut self.net) {
            if pkt.deliver_at <= self.time {
                due.push(pkt);
            } else {
                later.push(pkt);
            }
        }
        self.net = later;

        // Fisher-Yates shuffle due packets deterministically.
        for i in (1..due.len()).rev() {
            let j = self.rng.gen_range(0, (i + 1) as u64) as usize;
            due.swap(i, j);
        }
        for pkt in due {
            if self.nodes[pkt.to].crashed || self.blocked[pkt.from][pkt.to] {
                continue;
            }
            let actions = self.nodes[pkt.to]
                .raft
                .step_message_with_validator(pkt.msg, |snap| {
                    serde_json::from_slice::<RegState>(&snap.bytes)
                        .is_ok_and(|s| s.last_applied == snap.meta.index)
                });
            self.execute_actions(pkt.to, actions);
        }

        // Tick all live nodes.
        for i in 0..self.nodes.len() {
            if !self.nodes[i].crashed {
                let actions = self.nodes[i].raft.tick();
                self.execute_actions(i, actions);
            }
        }
    }

    fn run_chaos(&mut self, ticks: u64) -> usize {
        for t in 0..ticks {
            if t > 0 && t % 25 == 0 {
                self.inject_fault();
            }
            if t % 3 == 0 {
                self.submit_random_op();
            }
            self.step_tick();
        }
        // Final heal & settle so trailing ops complete.
        let n = self.nodes.len();
        self.blocked = vec![vec![false; n]; n];
        for i in 0..n {
            if self.nodes[i].crashed {
                self.reboot_node(i);
            }
        }
        for _ in 0..40 {
            self.step_tick();
        }
        // Any op still open at end of run is indeterminate.
        for h in &mut self.history {
            if h.complete == u64::MAX {
                h.res = RegRes::Indeterminate;
                h.complete = self.time;
            }
        }
        self.history
            .iter()
            .filter(|h| h.res != RegRes::Indeterminate)
            .count()
    }
}

#[test]
fn wgl_linearizability_checker_catches_stale_read_bug() {
    // Non-vacuous test: prove our WGL checker actually REJECTS a stale read!
    let bad_history = vec![
        HistoryOp { op: RegOp::Write(1), res: RegRes::WriteOk, invoke: 1, complete: 2 },
        HistoryOp { op: RegOp::Write(2), res: RegRes::WriteOk, invoke: 3, complete: 4 },
        HistoryOp { op: RegOp::Read, res: RegRes::ReadVal(Some(1)), invoke: 5, complete: 6 },
    ];
    assert!(
        check_linearizable(&bad_history).is_err(),
        "WGL linearizability checker must reject stale read of 1 after write(2) completed"
    );
}

#[test]
fn chaos_linearizability_3_node_across_50_seeds() {
    let mut total_definite = 0usize;
    for seed in 1..=50u64 {
        let mut cluster = ChaosCluster::new(3, seed);
        let definite = cluster.run_chaos(220);
        assert!(definite >= 5, "seed {seed} made too little progress ({definite} ops)");
        check_linearizable(&cluster.history)
            .unwrap_or_else(|err| panic!("3-node chaos seed {seed} failed:\n{err}"));
        total_definite += definite;
    }
    assert!(total_definite >= 800, "expected >=800 total definite ops, got {total_definite}");
}

#[test]
fn chaos_linearizability_5_node_across_50_seeds() {
    let mut total_definite = 0usize;
    for seed in 101..=150u64 {
        let mut cluster = ChaosCluster::new(5, seed);
        let definite = cluster.run_chaos(220);
        assert!(definite >= 5, "seed {seed} made too little progress ({definite} ops)");
        check_linearizable(&cluster.history)
            .unwrap_or_else(|err| panic!("5-node chaos seed {seed} failed:\n{err}"));
        total_definite += definite;
    }
    assert!(total_definite >= 700, "expected >=700 total definite ops, got {total_definite}");
}

#[test]
fn mit_6824_figure8_unreliable_leader_kill_storm_is_linearizable() {
    // Repeatedly kills the active leader under heavy packet drop/reordering while
    // proposing concurrent Write/Cas/ReadIndex ops and forcing log compaction.
    for seed in 500..=519u64 {
        let mut cluster = ChaosCluster::new(5, seed);
        for t in 0..240u64 {
            if t > 0 && t % 20 == 0 {
                // Reboot any previously killed node first, then kill the current leader.
                for i in 0..5 {
                    if cluster.nodes[i].crashed {
                        cluster.reboot_node(i);
                    }
                }
                if let Some(leader) = (0..5).find(|&i| {
                    !cluster.nodes[i].crashed && cluster.nodes[i].raft.role() == Role::Leader
                }) {
                    cluster.crash_node(leader);
                }
            }
            if t % 2 == 0 {
                cluster.submit_random_op();
            }
            cluster.step_tick();
        }
        for i in 0..5 {
            if cluster.nodes[i].crashed {
                cluster.reboot_node(i);
            }
        }
        for _ in 0..40 {
            cluster.step_tick();
        }
        for h in &mut cluster.history {
            if h.complete == u64::MAX {
                h.res = RegRes::Indeterminate;
                h.complete = cluster.time;
            }
        }
        let definite = cluster
            .history
            .iter()
            .filter(|h| h.res != RegRes::Indeterminate)
            .count();
        assert!(definite >= 5, "leader-kill seed {seed} made too little progress ({definite})");
        check_linearizable(&cluster.history)
            .unwrap_or_else(|err| panic!("leader-kill storm seed {seed} failed:\n{err}"));
    }
}

#[test]
fn live_membership_rotation_under_chaos_preserves_linearizability() {
    use defra_raft_core::ConfChangeAction;

    // Start with 3 active voters {n0, n1, n2} and 3 standby nodes {n3, n4, n5}.
    // Rotate membership one server at a time (AddLearner -> PromoteVoter -> RemoveMember)
    // while driving concurrent linearizable Read/Write/Cas ops + packet drops + snapshots!
    let mut rng = Rng::new(9001);
    let all_dids: Vec<String> = (0..6).map(|i| format!("did:key:n{i}")).collect();
    let init_voters = all_dids[0..3].to_vec();
    let mut cluster = ChaosCluster::new(6, 9001);
    for (i, did) in all_dids.iter().enumerate() {
        let mut cfg = RaftConfig::new(did);
        cfg.election_timeout_ticks = rng.gen_range(5, 11);
        cfg.heartbeat_interval_ticks = 2;
        cfg.snapshot_chunk_bytes = 64;
        let init = if i < 3 {
            ConfState::with_voters(init_voters.clone())
        } else {
            ConfState::default()
        };
        cluster.nodes[i].raft = RaftNode::new(cfg, HardState::default(), None, Vec::new(), init);
    }

    let steps: Vec<(ConfChangeAction, usize)> = vec![
        (ConfChangeAction::AddLearner, 3),
        (ConfChangeAction::PromoteVoter, 3),
        (ConfChangeAction::RemoveMember, 0),
        (ConfChangeAction::AddLearner, 4),
        (ConfChangeAction::PromoteVoter, 4),
        (ConfChangeAction::RemoveMember, 1),
        (ConfChangeAction::AddLearner, 5),
        (ConfChangeAction::PromoteVoter, 5),
        (ConfChangeAction::RemoveMember, 2),
    ];
    let mut step_idx = 0usize;

    for t in 0..450u64 {
        if t % 5 == 0 {
            cluster.submit_random_op();
        }
        if step_idx < steps.len() && t % 12 == 0 {
            if let Some(leader) = (0..6).find(|&i| {
                !cluster.nodes[i].crashed && cluster.nodes[i].raft.role() == Role::Leader
            }) {
                let (action, target) = steps[step_idx];
                let target_did = all_dids[target].clone();
                if let Ok((_, actions)) = cluster.nodes[leader]
                    .raft
                    .propose_conf_change(action, target_did)
                {
                    cluster.execute_actions(leader, actions);
                    step_idx += 1;
                }
            }
        }
        cluster.step_tick();
    }
    for _ in 0..50 {
        cluster.step_tick();
    }
    for h in &mut cluster.history {
        if h.complete == u64::MAX {
            h.res = RegRes::Indeterminate;
            h.complete = cluster.time;
        }
    }

    assert_eq!(step_idx, steps.len(), "all 9 membership transitions should complete");
    let final_voters: BTreeSet<String> = all_dids[3..6].iter().cloned().collect();
    let new_leader = (3..6)
        .find(|&i| cluster.nodes[i].raft.role() == Role::Leader)
        .expect("new quorum {n3,n4,n5} has an active leader");
    let actual_voters: BTreeSet<String> = cluster.nodes[new_leader]
        .raft
        .conf()
        .voters
        .iter()
        .cloned()
        .collect();
    assert_eq!(actual_voters, final_voters);
    check_linearizable(&cluster.history).expect("membership rotation history must be linearizable");
}

#[test]
fn asymmetric_partition_bridge_chaos_is_linearizable() {
    // Non-transitive bridge & one-way link partitions (e.g. n0 <-> n1 <-> n2 with n0 <-/-> n2,
    // rotating which link is broken or one-way blackholed) verified by exact WGL linearizability!
    for seed in 1u64..=20 {
        let n = if seed % 2 == 0 { 5 } else { 3 };
        let mut cluster = ChaosCluster::new(n, 70_000 + seed);
        for t in 0..260u64 {
            if t % 4 == 0 {
                cluster.submit_random_op();
            }
            if t % 20 == 0 {
                for row in &mut cluster.blocked {
                    row.fill(false);
                }
                // Create non-transitive / asymmetric link failures (not simple symmetric cuts!).
                let a = (cluster.rng.next_u64() as usize) % n;
                let b = (a + 1 + ((cluster.rng.next_u64() as usize) % (n - 1))) % n;
                if seed % 3 == 0 {
                    // One-way blackhole: a -> b dropped while b -> a still arrives!
                    cluster.blocked[a][b] = true;
                } else {
                    // Non-transitive bridge cut: a <-/-> b while both still talk to remaining peers!
                    cluster.blocked[a][b] = true;
                    cluster.blocked[b][a] = true;
                }
            }
            if t % 55 == 0 {
                for row in &mut cluster.blocked {
                    row.fill(false);
                }
            }
            cluster.step_tick();
        }
        for row in &mut cluster.blocked {
            row.fill(false);
        }
        for _ in 0..45 {
            cluster.step_tick();
        }
        for h in &mut cluster.history {
            if h.complete == u64::MAX {
                h.res = RegRes::Indeterminate;
                h.complete = cluster.time;
            }
        }
        let definite = cluster
            .history
            .iter()
            .filter(|h| h.res != RegRes::Indeterminate)
            .count();
        assert!(
            definite >= 8,
            "asymmetric seed {seed} (n={n}) made too little progress ({definite})"
        );
        check_linearizable(&cluster.history)
            .unwrap_or_else(|err| panic!("asymmetric seed {seed} (n={n}) failed:\n{err}"));
    }
}
