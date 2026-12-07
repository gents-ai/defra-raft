//! Adversarial wire-RPC fuzzer + end-to-end `CoordinationStateMachine` chaos suite
//! + quorum-loss fork-reconciliation chaos harness for `defra-raft-core`.

use std::collections::{BTreeMap, BTreeSet};

use defra_raft_core::{
    inspect_checkpoints, reconcile_forked_state, sha256_hex, AppendReq, AppendResp,
    CheckpointNode, ConfChangeAction, ConfState, CoordCommand, CoordOutput, CoordState,
    CoordinationStateMachine, EntryPayload, HardState, InstallSnapReq, InstallSnapResp,
    LeaseOutcome, LineageKind, RaftAction, RaftConfig, RaftEntry, RaftMessage, RaftNode,
    ReplicatedCommand, Role, SnapshotData, SnapshotMeta, StateMachine, TaskOutcome, TaskStatus,
    VoteReq, VoteResp, MAX_SNAPSHOT_REASSEMBLY_BYTES,
};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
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

    fn chance(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

fn assert_node_invariants(node: &RaftNode, prev_term: u64, prev_snap: u64, prev_commit: u64) {
    assert!(
        node.current_term() >= prev_term,
        "current_term regressed: {} < {}",
        node.current_term(),
        prev_term
    );
    assert!(
        node.snapshot_index() >= prev_snap,
        "snapshot_index regressed: {} < {}",
        node.snapshot_index(),
        prev_snap
    );
    assert!(
        node.commit_index() >= prev_commit,
        "commit_index regressed: {} < {}",
        node.commit_index(),
        prev_commit
    );
    assert!(
        node.commit_index() >= node.snapshot_index(),
        "commit_index {} < snapshot_index {}",
        node.commit_index(),
        node.snapshot_index()
    );
    assert!(
        node.commit_index() <= node.last_index(),
        "commit_index {} > last_index {}",
        node.commit_index(),
        node.last_index()
    );
    assert!(
        !node.conf().voters.is_empty(),
        "voter set must never become empty"
    );
    // Log entries must be strictly contiguous from snapshot_index + 1 ..= last_index.
    let mut idx = node.snapshot_index().saturating_add(1);
    while idx <= node.last_index() {
        assert!(
            node.entry_at(idx).is_some(),
            "non-contiguous log gap at index {idx} (snapshot={}, last={})",
            node.snapshot_index(),
            node.last_index()
        );
        idx = idx.saturating_add(1);
    }
}

/// Adversarial wire-RPC fuzzer: bombards `RaftNode` with 4,000+ mutated, out-of-order,
/// non-contiguous, corrupted-checksum, boundary-overflow (`u64::MAX`), empty-conf, and
/// interleaved multi-snapshot RPCs, asserting zero panics and all core invariants after every step.
#[test]
fn adversarial_wire_rpc_fuzzer_never_panics_or_violates_invariants() {
    let voters = vec!["n1".to_owned(), "n2".to_owned(), "n3".to_owned()];
    let conf = ConfState::with_voters(voters.clone());

    for seed in 1u64..=25 {
        let mut rng = Rng::new(0xBAD_F00D + seed);
        let mut cfg = RaftConfig::new("n1");
        cfg.election_timeout_ticks = 4;
        cfg.heartbeat_interval_ticks = 2;
        cfg.snapshot_chunk_bytes = 32;
        let mut node = RaftNode::new(cfg, HardState::default(), None, Vec::new(), conf.clone());
        let mut tracked_hs = HardState::default();

        for step in 0..600u64 {
            let prev_term = node.current_term();
            let prev_snap = node.snapshot_index();
            let prev_commit = node.commit_index();

            let sender = match rng.range(0, 3) {
                0 => "n2",
                1 => "n3",
                2 => "n1",
                _ => "outsider",
            }
            .to_owned();

            let interesting_term = |r: &mut Rng, cur: u64| -> u64 {
                match r.range(0, 7) {
                    0 => 0,
                    1 => cur.saturating_sub(1),
                    2 => cur,
                    3 => cur.saturating_add(1),
                    4 => cur.saturating_add(5),
                    5 => u64::MAX,
                    6 => u64::MAX - 1,
                    _ => r.range(1, 20),
                }
            };

            let interesting_idx = |r: &mut Rng, cur: u64| -> u64 {
                match r.range(0, 6) {
                    0 => 0,
                    1 => cur.saturating_sub(1),
                    2 => cur,
                    3 => cur.saturating_add(1),
                    4 => cur.saturating_add(10),
                    5 => u64::MAX,
                    _ => r.range(0, 30),
                }
            };

            let msg = match rng.range(0, 9) {
                0 => {
                    let _ = node.tick();
                    assert_node_invariants(&node, prev_term, prev_snap, prev_commit);
                    continue;
                }
                1 => RaftMessage::PreVoteReq(VoteReq {
                    term: interesting_term(&mut rng, prev_term),
                    candidate_did: sender,
                    last_log_index: interesting_idx(&mut rng, node.last_index()),
                    last_log_term: interesting_term(&mut rng, node.last_term()),
                    force: rng.chance(1, 2),
                }),
                2 => RaftMessage::RequestVoteReq(VoteReq {
                    term: interesting_term(&mut rng, prev_term),
                    candidate_did: sender,
                    last_log_index: interesting_idx(&mut rng, node.last_index()),
                    last_log_term: interesting_term(&mut rng, node.last_term()),
                    force: rng.chance(1, 3),
                }),
                3 => RaftMessage::PreVoteResp(VoteResp {
                    term: interesting_term(&mut rng, prev_term),
                    from_did: sender,
                    granted: rng.chance(1, 2),
                }),
                4 => RaftMessage::RequestVoteResp(VoteResp {
                    term: interesting_term(&mut rng, prev_term),
                    from_did: sender,
                    granted: rng.chance(1, 2),
                }),
                5 => {
                    let prev_log_index = interesting_idx(&mut rng, node.last_index());
                    let prev_log_term = interesting_term(&mut rng, node.last_term());
                    let term = interesting_term(&mut rng, prev_term);
                    let mut entries = Vec::new();
                    let count = rng.range(0, 3);
                    for i in 0..count {
                        // Deliberately inject gaps, index 0, and empty-voter ConfChanges!
                        let e_idx = match rng.range(0, 4) {
                            0 => prev_log_index.saturating_add(1 + i),
                            1 => prev_log_index.saturating_add(5 + i), // gap!
                            2 => 0,                                    // invalid index 0!
                            3 => prev_log_index,                       // duplicate prev_log_index!
                            _ => u64::MAX,                             // overflow boundary!
                        };
                        let payload = match rng.range(0, 3) {
                            0 => EntryPayload::Noop,
                            1 => EntryPayload::Command { data: vec![step as u8; 4] },
                            2 => EntryPayload::ConfChange {
                                action: ConfChangeAction::RemoveMember,
                                target_did: "n1".into(),
                                target_addr: None,
                                resulting_conf: ConfState::default(), // empty voters!
                            },
                            _ => EntryPayload::ConfChange {
                                action: ConfChangeAction::AddLearner,
                                target_did: "n4".into(),
                                target_addr: None,
                                resulting_conf: ConfState {
                                    voters: voters.clone(),
                                    learners: vec!["n4".into()],
                                },
                            },
                        };
                        entries.push(RaftEntry { index: e_idx, term, payload });
                    }
                    RaftMessage::AppendEntriesReq(AppendReq {
                        term,
                        leader_did: sender,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit: interesting_idx(&mut rng, node.last_index()),
                        read_ctx: rng.chance(1, 2).then(|| rng.range(1, 10)),
                    })
                }
                6 => RaftMessage::AppendEntriesResp(AppendResp {
                    term: interesting_term(&mut rng, prev_term),
                    from_did: sender,
                    success: rng.chance(1, 2),
                    match_index: interesting_idx(&mut rng, node.last_index()),
                    conflict_index: rng.chance(1, 2).then(|| interesting_idx(&mut rng, node.last_index())),
                    conflict_term: rng.chance(1, 2).then(|| interesting_term(&mut rng, prev_term)),
                    read_ctx: rng.chance(1, 2).then(|| rng.range(1, 10)),
                }),
                7 => {
                    let data = b"{\"ok\":true}".to_vec();
                    let bad_sha = rng.chance(1, 2);
                    let sha256 = if bad_sha { "deadbeef".into() } else { sha256_hex(&data) };
                    let snap_conf = if rng.chance(1, 2) {
                        ConfState::default() // invalid empty voters!
                    } else {
                        conf.clone()
                    };
                    let total_bytes = match rng.range(0, 3) {
                        0 => data.len() as u64,
                        1 => MAX_SNAPSHOT_REASSEMBLY_BYTES.saturating_add(1),
                        2 => u64::MAX,
                        _ => 100,
                    };
                    let offset = match rng.range(0, 3) {
                        0 => 0,
                        1 => data.len() as u64,
                        2 => u64::MAX,
                        _ => 5,
                    };
                    RaftMessage::InstallSnapshotReq(InstallSnapReq {
                        term: interesting_term(&mut rng, prev_term),
                        leader_did: sender,
                        meta: SnapshotMeta {
                            index: interesting_idx(&mut rng, node.last_index()),
                            term: interesting_term(&mut rng, prev_term),
                            conf: snap_conf,
                        },
                        offset,
                        total_bytes,
                        sha256,
                        data,
                        done: rng.chance(1, 2),
                    })
                }
                8 => RaftMessage::InstallSnapshotResp(InstallSnapResp {
                    term: interesting_term(&mut rng, prev_term),
                    from_did: sender,
                    snap_index: interesting_idx(&mut rng, node.last_index()),
                    next_offset: rng.range(0, 100),
                    done: rng.chance(1, 2),
                    rejected: rng.chance(1, 2),
                }),
                _ => RaftMessage::TimeoutNow {
                    term: interesting_term(&mut rng, prev_term),
                    from_did: sender,
                },
            };

            let actions = node.step_message_with_validator(msg, |s| !s.bytes.is_empty());
            for a in &actions {
                if let RaftAction::PersistHardState(hs) = a {
                    assert!(
                        hs.current_term >= tracked_hs.current_term,
                        "Persisted HardState term regressed: {} < {}",
                        hs.current_term,
                        tracked_hs.current_term
                    );
                    if hs.current_term == tracked_hs.current_term && tracked_hs.voted_for.is_some()
                    {
                        assert_eq!(
                            hs.voted_for, tracked_hs.voted_for,
                            "voted_for changed within same term {}: {:?} -> {:?}",
                            hs.current_term, tracked_hs.voted_for, hs.voted_for
                        );
                    }
                    tracked_hs = hs.clone();
                }
            }
            assert_node_invariants(&node, prev_term, prev_snap, prev_commit);
        }
    }
}

/// End-to-end 5-node chaos fuzzer driving the REAL `CoordinationStateMachine`
/// (fenced leases, durable task queues, KV/CAS, and cross-failover `request_id` dedup)
/// through partitions, leader crashes, WAL reboots, and aggressive log compaction.
#[test]
fn coordination_sm_leases_tasks_and_dedup_hold_invariants_under_5_node_chaos() {
    struct Node {
        did: String,
        raft: RaftNode,
        sm: CoordinationStateMachine,
        disk_hs: HardState,
        disk_snap: Option<SnapshotData>,
        disk_entries: BTreeMap<u64, RaftEntry>,
        crashed: bool,
        uncompacted: u64,
    }

    let n = 5usize;
    let dids: Vec<String> = (0..n).map(|i| format!("did:key:w{i}")).collect();
    let init_conf = ConfState::with_voters(dids.clone());
    let mut rng = Rng::new(0xC00D_2026);

    let mut nodes: Vec<Node> = dids
        .iter()
        .enumerate()
        .map(|(i, did)| {
            let mut cfg = RaftConfig::new(did);
            cfg.election_timeout_ticks = 5 + (i as u64) * 2;
            cfg.heartbeat_interval_ticks = 2;
            cfg.snapshot_chunk_bytes = 256;
            Node {
                did: did.clone(),
                raft: RaftNode::new(cfg, HardState::default(), None, vec![], init_conf.clone()),
                sm: CoordinationStateMachine::new(),
                disk_hs: HardState::default(),
                disk_snap: None,
                disk_entries: BTreeMap::new(),
                crashed: false,
                uncompacted: 0,
            }
        })
        .collect();

    let mut net: Vec<(u64, usize, usize, RaftMessage)> = Vec::new();
    let mut blocked = vec![vec![false; n]; n];
    let mut committed_outputs: BTreeMap<u64, CoordOutput> = BTreeMap::new();
    let mut max_seen_token: u64 = 0;
    let mut completed_tasks: BTreeMap<String, (String, u64)> = BTreeMap::new();
    let mut active_lease_tokens: Vec<(String, u64)> = Vec::new();
    let mut stale_tokens: Vec<(String, String, u64)> = Vec::new();
    let mut known_claims: Vec<(String, String, u64)> = Vec::new();
    let mut dedup_probes: Vec<(String, String, CoordCommand)> = Vec::new();
    let mut dedup_first_result: BTreeMap<String, CoordOutput> = BTreeMap::new();
    let mut seq: u64 = 1;
    let mut sim_clock: u64 = 100;

    let exec_actions = |idx: usize,
                        actions: Vec<RaftAction>,
                        time: u64,
                        nodes: &mut Vec<Node>,
                        net: &mut Vec<(u64, usize, usize, RaftMessage)>,
                        blocked: &[Vec<bool>],
                        rng: &mut Rng,
                        dids: &[String],
                        committed_outputs: &mut BTreeMap<u64, CoordOutput>,
                        max_seen_token: &mut u64,
                        completed_tasks: &mut BTreeMap<String, (String, u64)>,
                        active_lease_tokens: &mut Vec<(String, u64)>,
                        stale_tokens: &mut Vec<(String, String, u64)>,
                        known_claims: &mut Vec<(String, String, u64)>,
                        dedup_first_result: &mut BTreeMap<String, CoordOutput>| {
        let mut outbound = Vec::new();
        let mut commit_target: Option<u64> = None;

        for action in actions {
            match action {
                RaftAction::PersistHardState(hs) => nodes[idx].disk_hs = hs,
                RaftAction::PersistEntries { truncate_from, entries } => {
                    if let Some(from) = truncate_from {
                        nodes[idx].disk_entries.retain(|&k, _| k < from);
                    }
                    for e in entries {
                        nodes[idx].disk_entries.insert(e.index, e);
                    }
                }
                RaftAction::PersistSnapshot { snapshot, clear_all_entries } => {
                    let st: CoordState = serde_json::from_slice(&snapshot.bytes).expect("snap decode");
                    if clear_all_entries {
                        nodes[idx].disk_entries.clear();
                    } else {
                        let si = snapshot.meta.index;
                        nodes[idx].disk_entries.retain(|&k, _| k > si);
                    }
                    nodes[idx].disk_snap = Some(snapshot);
                    nodes[idx].sm.restore(st);
                }
                RaftAction::Send { to_did, msg } => outbound.push((to_did, msg)),
                RaftAction::CommitUpTo(c) => {
                    commit_target = Some(commit_target.map_or(c, |p| p.max(c)));
                }
                RaftAction::RedrawElectionTimeout | RaftAction::LeaderChanged(_) => {
                    let next = rng.range(5, 11);
                    nodes[idx].raft.set_election_timeout_ticks(next);
                }
                RaftAction::ReadIndexReady { .. } | RaftAction::ReadIndexFailed { .. } => {}
            }
        }

        for (to_did, msg) in outbound {
            let Some(dst) = dids.iter().position(|d| d == &to_did) else { continue };
            if blocked[idx][dst] || rng.chance(1, 14) {
                continue;
            }
            let delay = rng.range(0, 2);
            net.push((time + delay, idx, dst, msg));
        }

        if let Some(target) = commit_target {
            for log_idx in (nodes[idx].sm.last_applied() + 1)..=target {
                let entry = nodes[idx].raft.entry_at(log_idx).expect("entry present").clone();
                match entry.payload {
                    EntryPayload::Noop | EntryPayload::ConfChange { .. } => {
                        nodes[idx].sm.advance_applied(entry.index);
                    }
                    EntryPayload::Command { data } => {
                        let env: ReplicatedCommand = serde_json::from_slice(&data).unwrap();
                        let rid_opt = env.request_id.clone();
                        let (_, out) = nodes[idx].sm.apply_replicated(entry.index, entry.term, env);

                        // Determinism & StateMachineSafety across ALL replicas:
                        if let Some(prev) = committed_outputs.get(&entry.index) {
                            assert_eq!(prev, &out, "SM output diverged at index {}", entry.index);
                        } else {
                            committed_outputs.insert(entry.index, out.clone());
                            // Check global fencing & task invariants on first commit observation!
                            match &out {
                                CoordOutput::LockAcquire {
                                    outcome: LeaseOutcome::Acquired,
                                    fencing_token,
                                    ..
                                } => {
                                    assert!(
                                        *fencing_token > *max_seen_token,
                                        "fencing token not strictly monotonic: {fencing_token} <= {}",
                                        *max_seen_token
                                    );
                                    *max_seen_token = *fencing_token;
                                    active_lease_tokens.push(("lock-a".into(), *fencing_token));
                                }
                                CoordOutput::TaskClaim {
                                    outcome: TaskOutcome::Claimed,
                                    task_id: Some(tid),
                                    fencing_token,
                                    ..
                                } => {
                                    assert!(
                                        *fencing_token > *max_seen_token,
                                        "task fencing token not monotonic"
                                    );
                                    *max_seen_token = *fencing_token;
                                    let worker = nodes[idx]
                                        .sm
                                        .task_get(tid)
                                        .and_then(|t| t.holder_did.clone())
                                        .unwrap_or_default();
                                    known_claims.push((tid.clone(), worker.clone(), *fencing_token));
                                    stale_tokens.push((tid.clone(), worker, fencing_token.saturating_sub(1)));
                                }
                                CoordOutput::TaskAck { outcome: TaskOutcome::Acked } => {
                                    for t in &nodes[idx].sm.state().tasks {
                                        if t.status == TaskStatus::Completed {
                                            if let Some((prev_res, prev_tok)) = completed_tasks.get(&t.task_id) {
                                                assert_eq!(prev_res, &t.result);
                                                assert_eq!(*prev_tok, t.fencing_token);
                                            } else {
                                                completed_tasks.insert(
                                                    t.task_id.clone(),
                                                    (t.result.clone(), t.fencing_token),
                                                );
                                            }
                                        }
                                    }
                                }
                                _ => {}
                            }
                            if let Some(rid) = rid_opt {
                                if let Some(first) = dedup_first_result.get(&rid) {
                                    // Retried identical request_id MUST produce identical receipt!
                                    assert_eq!(
                                        first, &out,
                                        "dedup retry for {rid} returned mismatched output"
                                    );
                                } else {
                                    dedup_first_result.insert(rid, out.clone());
                                }
                            }
                        }
                        nodes[idx].uncompacted += 1;
                    }
                }
            }

            // Aggressive compaction every 10 commands to exercise snapshotted dedup + InstallSnapshot!
            if nodes[idx].uncompacted >= 10 && !nodes[idx].raft.has_inflight_snapshot_transfers() {
                let applied = nodes[idx].sm.last_applied().min(nodes[idx].raft.commit_index());
                if applied > nodes[idx].raft.snapshot_index().saturating_add(3) {
                    let bytes = serde_json::to_vec(nodes[idx].sm.state()).unwrap();
                    if let Some(snap) = nodes[idx].raft.prepare_snapshot(applied, bytes) {
                        let si = snap.meta.index;
                        nodes[idx].disk_entries.retain(|&k, _| k > si);
                        nodes[idx].disk_snap = Some(snap.clone());
                        nodes[idx].raft.commit_compaction(snap);
                        nodes[idx].uncompacted = 0;
                    }
                }
            }
        }
    };

    for t in 0..320u64 {
        sim_clock += 15;

        // Faults: periodic partition + leader crash-reboot!
        if t == 90 || t == 190 {
            if let Some(leader) = (0..n).find(|&i| !nodes[i].crashed && nodes[i].raft.role() == Role::Leader) {
                nodes[leader].crashed = true;
            }
        }
        if t == 115 || t == 215 {
            for node in &mut nodes {
                if node.crashed {
                    let mut cfg = RaftConfig::new(&node.did);
                    cfg.election_timeout_ticks = rng.range(5, 11);
                    cfg.heartbeat_interval_ticks = 2;
                    cfg.snapshot_chunk_bytes = 256;
                    let entries: Vec<RaftEntry> = node.disk_entries.values().cloned().collect();
                    let snap = node.disk_snap.clone();
                    let mut sm = CoordinationStateMachine::new();
                    if let Some(ref s) = snap {
                        sm.restore(serde_json::from_slice(&s.bytes).unwrap());
                    }
                    node.raft = RaftNode::new(cfg, node.disk_hs.clone(), snap, entries, init_conf.clone());
                    node.sm = sm;
                    node.crashed = false;
                }
            }
        }
        if t == 140 {
            blocked[0].fill(true);
            for row in &mut blocked {
                row[0] = true;
            }
            for row in blocked.iter_mut().skip(2) {
                row[1] = true;
            }
            for cell in blocked[1].iter_mut().skip(2) {
                *cell = true;
            }
        }
        if t == 165 {
            for row in &mut blocked {
                row.fill(false);
            }
        }

        // Submit diverse CoordinationSM operations onto the active leader.
        if t % 3 == 0 {
            if let Some(leader) = (0..n).find(|&i| !nodes[i].crashed && nodes[i].raft.role() == Role::Leader) {
                let worker = format!("did:key:worker-{}", rng.range(0, 3));
                let (rid, principal, cmd) = match rng.range(0, 6) {
                    0 => {
                        let tid = format!("task-{}", seq);
                        seq += 1;
                        let c = CoordCommand::TaskEnqueue {
                            task_id: tid,
                            queue: "q1".into(),
                            payload: "job".into(),
                        };
                        let r = format!("req-enq-{seq}");
                        dedup_probes.push((r.clone(), worker.clone(), c.clone()));
                        (Some(r), Some(worker), c)
                    }
                    1 => (
                        Some(format!("req-claim-{t}")),
                        Some(worker.clone()),
                        CoordCommand::TaskClaim {
                            queue: "q1".into(),
                            worker_did: worker,
                            ttl_ticks: 40,
                            now_tick: 0,
                        },
                    ),
                    2 if !known_claims.is_empty() => {
                        let (tid, holder, tok) =
                            known_claims[(rng.next_u64() as usize) % known_claims.len()].clone();
                        (
                            Some(format!("req-ack-{tid}-{tok}")),
                            Some(holder.clone()),
                            CoordCommand::TaskAck {
                                task_id: tid,
                                worker_did: holder,
                                fencing_token: tok,
                                now_tick: 0,
                                result: format!("done-by-{tok}"),
                            },
                        )
                    }
                    3 if !stale_tokens.is_empty() => {
                        // Deliberately try to ack with a STALE token!
                        let (tid, holder, stale_tok) =
                            stale_tokens[(rng.next_u64() as usize) % stale_tokens.len()].clone();
                        (
                            None,
                            Some(holder.clone()),
                            CoordCommand::TaskAck {
                                task_id: tid,
                                worker_did: holder,
                                fencing_token: stale_tok,
                                now_tick: 0,
                                result: "evil-stale".into(),
                            },
                        )
                    }
                    4 => (
                        None,
                        Some(worker.clone()),
                        CoordCommand::LockAcquire {
                            name: "lock-a".into(),
                            holder_did: worker,
                            ttl_ticks: 35,
                            now_tick: 0,
                        },
                    ),
                    5 if !dedup_probes.is_empty() => {
                        // Retry an earlier request_id across leader changes & snapshot compactions!
                        let (r, p, c) =
                            dedup_probes[(rng.next_u64() as usize) % dedup_probes.len()].clone();
                        (Some(r), Some(p), c)
                    }
                    _ => (
                        None,
                        Some(worker),
                        CoordCommand::KvPut {
                            key: format!("k-{}", rng.range(0, 4)),
                            value: format!("v-{t}"),
                        },
                    ),
                };

                let leader_tick = cmd.now_tick().map(|_| sim_clock);
                let env = ReplicatedCommand {
                    request_id: rid,
                    leader_tick,
                    principal_did: principal,
                    cmd,
                };
                if let Ok((_, actions)) = nodes[leader].raft.propose_command(serde_json::to_vec(&env).unwrap()) {
                    exec_actions(
                        leader,
                        actions,
                        t,
                        &mut nodes,
                        &mut net,
                        &blocked,
                        &mut rng,
                        &dids,
                        &mut committed_outputs,
                        &mut max_seen_token,
                        &mut completed_tasks,
                        &mut active_lease_tokens,
                        &mut stale_tokens,
                        &mut known_claims,
                        &mut dedup_first_result,
                    );
                }
            }
        }

        // Tick all live nodes & deliver due messages.
        for i in 0..n {
            if !nodes[i].crashed {
                let actions = nodes[i].raft.tick();
                exec_actions(
                    i,
                    actions,
                    t,
                    &mut nodes,
                    &mut net,
                    &blocked,
                    &mut rng,
                    &dids,
                    &mut committed_outputs,
                    &mut max_seen_token,
                    &mut completed_tasks,
                    &mut active_lease_tokens,
                    &mut stale_tokens,
                    &mut known_claims,
                    &mut dedup_first_result,
                );
            }
        }
        let mut remaining = Vec::new();
        let due: Vec<_> = net
            .drain(..)
            .filter(|m| {
                if m.0 <= t {
                    true
                } else {
                    remaining.push(m.clone());
                    false
                }
            })
            .collect();
        net = remaining;
        for (_, _src, dst, msg) in due {
            if !nodes[dst].crashed {
                let actions = nodes[dst].raft.step_message(msg);
                exec_actions(
                    dst,
                    actions,
                    t,
                    &mut nodes,
                    &mut net,
                    &blocked,
                    &mut rng,
                    &dids,
                    &mut committed_outputs,
                    &mut max_seen_token,
                    &mut completed_tasks,
                    &mut active_lease_tokens,
                    &mut stale_tokens,
                    &mut known_claims,
                    &mut dedup_first_result,
                );
            }
        }
    }

    // Heal & settle: all 5 replicas MUST converge to the exact same CoordState!
    for row in &mut blocked {
        row.fill(false);
    }
    for t in 320..380u64 {
        for i in 0..n {
            let actions = nodes[i].raft.tick();
            exec_actions(
                i,
                actions,
                t,
                &mut nodes,
                &mut net,
                &blocked,
                &mut rng,
                &dids,
                &mut committed_outputs,
                &mut max_seen_token,
                &mut completed_tasks,
                &mut active_lease_tokens,
                &mut stale_tokens,
                &mut known_claims,
                &mut dedup_first_result,
            );
        }
        for (_, _src, dst, msg) in std::mem::take(&mut net) {
            let actions = nodes[dst].raft.step_message(msg);
            exec_actions(
                dst,
                actions,
                t,
                &mut nodes,
                &mut net,
                &blocked,
                &mut rng,
                &dids,
                &mut committed_outputs,
                &mut max_seen_token,
                &mut completed_tasks,
                &mut active_lease_tokens,
                &mut stale_tokens,
                &mut known_claims,
                &mut dedup_first_result,
            );
        }
    }

    assert!(committed_outputs.len() >= 30, "expected substantial chaos throughput");
    assert!(max_seen_token >= 2, "expected leases & task claims to issue monotonic fencing tokens");
    let ref_state = nodes[0].sm.state();
    for (i, node) in nodes.iter().enumerate().skip(1) {
        assert_eq!(
            node.sm.state(),
            ref_state,
            "replica {i} CoordState diverged from replica 0 after chaos & recovery"
        );
    }
    // Verify ZERO stale-token acks ever overwrote a task result.
    for t in &ref_state.tasks {
        assert_ne!(t.result, "evil-stale", "stale fencing token MUST NEVER complete a task");
    }
}

/// End-to-end quorum-loss fork detection & fence-safe reconciliation test:
/// splits a real `CoordinationStateMachine` from a shared LCA checkpoint into two
/// divergent emergency branches, verifies `inspect_checkpoints` finds the exact LCA,
/// and asserts `reconcile_forked_state` surfaces all KV/task conflicts, invalidates all
/// pre-fork leases, and strictly advances `max_fencing_token` above both branches.
#[test]
fn quorum_loss_fork_reconciliation_surfaces_conflicts_and_advances_fence_floor() {
    let mut base = CoordinationStateMachine::new();
    base.apply(1, 1, CoordCommand::KvPut { key: "shared".into(), value: "v0".into() });
    base.apply(2, 1, CoordCommand::KvPut { key: "only_a_edits".into(), value: "base".into() });
    base.apply(3, 1, CoordCommand::TaskEnqueue { task_id: "t1".into(), queue: "q".into(), payload: "p".into() });
    let lca_state = base.state().clone();

    let mut branch_a = base.clone();
    branch_a.apply(4, 2, CoordCommand::KvPut { key: "shared".into(), value: "branchA".into() });
    branch_a.apply(5, 2, CoordCommand::KvPut { key: "only_a_edits".into(), value: "editedA".into() });
    let out_la = branch_a.apply(
        6,
        2,
        CoordCommand::LockAcquire {
            name: "deploy".into(),
            holder_did: "did:key:a".into(),
            ttl_ticks: 100,
            now_tick: 10,
        },
    );
    let CoordOutput::LockAcquire { fencing_token: tok_a, .. } = out_la else { panic!() };
    let out_ca = branch_a.apply(
        7,
        2,
        CoordCommand::TaskClaim {
            queue: "q".into(),
            worker_did: "did:key:a".into(),
            ttl_ticks: 100,
            now_tick: 10,
        },
    );
    let CoordOutput::TaskClaim { fencing_token: ttok_a, .. } = out_ca else { panic!() };
    branch_a.apply(
        8,
        2,
        CoordCommand::TaskAck {
            task_id: "t1".into(),
            worker_did: "did:key:a".into(),
            fencing_token: ttok_a,
            now_tick: 11,
            result: "resA".into(),
        },
    );

    let mut branch_b = base.clone();
    branch_b.apply(4, 3, CoordCommand::KvPut { key: "shared".into(), value: "branchB".into() });
    let out_lb = branch_b.apply(
        5,
        3,
        CoordCommand::LockAcquire {
            name: "deploy".into(),
            holder_did: "did:key:b".into(),
            ttl_ticks: 100,
            now_tick: 10,
        },
    );
    let CoordOutput::LockAcquire { fencing_token: tok_b, .. } = out_lb else { panic!() };
    let out_cb = branch_b.apply(
        6,
        3,
        CoordCommand::TaskClaim {
            queue: "q".into(),
            worker_did: "did:key:b".into(),
            ttl_ticks: 100,
            now_tick: 10,
        },
    );
    let CoordOutput::TaskClaim { fencing_token: ttok_b, .. } = out_cb else { panic!() };
    branch_b.apply(
        7,
        3,
        CoordCommand::TaskAck {
            task_id: "t1".into(),
            worker_did: "did:key:b".into(),
            fencing_token: ttok_b,
            now_tick: 11,
            result: "resB".into(),
        },
    );

    let dag = vec![
        CheckpointNode {
            checkpoint_id: "cp-lca".into(),
            parent_ids: vec![],
            term: 1,
            last_index: 3,
            state_sha256: sha256_hex(&serde_json::to_vec(&lca_state).unwrap()),
        },
        CheckpointNode {
            checkpoint_id: "cp-a".into(),
            parent_ids: vec!["cp-lca".into()],
            term: 2,
            last_index: 8,
            state_sha256: sha256_hex(&serde_json::to_vec(branch_a.state()).unwrap()),
        },
        CheckpointNode {
            checkpoint_id: "cp-b".into(),
            parent_ids: vec!["cp-lca".into()],
            term: 3,
            last_index: 7,
            state_sha256: sha256_hex(&serde_json::to_vec(branch_b.state()).unwrap()),
        },
    ];

    let report = inspect_checkpoints(&dag);
    assert_eq!(report.kind, LineageKind::Forked);
    assert_eq!(report.lca_id.as_deref(), Some("cp-lca"));
    assert_eq!(report.head_ids.iter().cloned().collect::<BTreeSet<_>>(), BTreeSet::from(["cp-a".into(), "cp-b".into()]));

    let rec = reconcile_forked_state(Some(&lca_state), branch_a.state(), branch_b.state());
    // 1. Conflicting KV key "shared" MUST be surfaced; clean edit "only_a_edits" merges cleanly.
    assert_eq!(rec.kv_conflicts.len(), 1);
    assert_eq!(rec.kv_conflicts[0].key, "shared");
    assert_eq!(
        rec.merged.kv.iter().find(|e| e.key == "only_a_edits").map(|e| e.value.as_str()),
        Some("editedA")
    );
    // 2. Divergent terminal task results on "t1" MUST be surfaced.
    assert_eq!(rec.task_conflicts.len(), 1);
    assert_eq!(rec.task_conflicts[0].task_id, "t1");
    // 3. All pre-fork leases invalidated; fence floor strictly above EVERY pre-fork token!
    assert!(rec.merged.leases.is_empty());
    assert_eq!(rec.invalidated_lease_count, 1);
    let max_pre_fork = tok_a.max(tok_b).max(ttok_a).max(ttok_b);
    assert!(
        rec.merged.max_fencing_token > max_pre_fork,
        "post-rejoin fence floor {} must exceed all pre-fork tokens ({max_pre_fork})",
        rec.merged.max_fencing_token
    );
}
