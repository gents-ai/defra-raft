use std::collections::{BTreeMap, BTreeSet, VecDeque};

use defra_raft_core::{
    AppendReq, AppendResp, ConfChangeAction, ConfState, EntryPayload, HardState, ProposeError,
    RaftAction, RaftConfig, RaftEntry, RaftMessage, RaftNode, Role, SnapshotData, SnapshotMeta,
    VoteReq,
};

struct EdgeCluster {
    nodes: BTreeMap<String, RaftNode>,
    queue: VecDeque<(String, RaftMessage)>,
    partitioned: BTreeSet<String>,
    read_failed: Vec<(String, u64, String)>,
}

impl EdgeCluster {
    fn new(dids: &[&str], pre_vote: bool) -> Self {
        let voters: Vec<String> = dids.iter().map(|s| (*s).to_owned()).collect();
        let conf = ConfState::with_voters(voters);
        let mut nodes = BTreeMap::new();
        for (i, did) in dids.iter().enumerate() {
            let mut cfg = RaftConfig::new(*did);
            cfg.election_timeout_ticks = 6 + (i as u64) * 3;
            cfg.heartbeat_interval_ticks = 2;
            cfg.pre_vote = pre_vote;
            nodes.insert(
                (*did).to_owned(),
                RaftNode::new(cfg, HardState::default(), None, Vec::new(), conf.clone()),
            );
        }
        Self {
            nodes,
            queue: VecDeque::new(),
            partitioned: BTreeSet::new(),
            read_failed: Vec::new(),
        }
    }

    fn process_actions(&mut self, from_did: &str, actions: Vec<RaftAction>) {
        for action in actions {
            match action {
                RaftAction::Send { to_did, msg } => {
                    if !self.partitioned.contains(from_did) && !self.partitioned.contains(&to_did) {
                        self.queue.push_back((to_did, msg));
                    }
                }
                RaftAction::ReadIndexFailed { request_id, reason } => {
                    self.read_failed.push((from_did.to_owned(), request_id, reason));
                }
                _ => {}
            }
        }
    }

    fn deliver_all(&mut self) {
        let mut steps = 0;
        while let Some((to_did, msg)) = self.queue.pop_front() {
            steps += 1;
            assert!(steps < 10_000, "message loop runaway");
            if let Some(node) = self.nodes.get_mut(&to_did) {
                let actions = node.step_message(msg);
                self.process_actions(&to_did, actions);
            }
        }
    }

    fn tick_all(&mut self, ticks: usize) {
        let dids: Vec<String> = self.nodes.keys().cloned().collect();
        for _ in 0..ticks {
            for did in &dids {
                let actions = self.nodes.get_mut(did).unwrap().tick();
                self.process_actions(did, actions);
            }
            self.deliver_all();
        }
    }

    fn leader(&self) -> Option<String> {
        self.nodes
            .iter()
            .find(|(did, n)| !self.partitioned.contains(*did) && n.role() == Role::Leader)
            .map(|(did, _)| did.clone())
    }

    fn elect_healthy_leader(&mut self) -> String {
        for _ in 0..40 {
            self.tick_all(1);
            if let Some(l) = self.leader() {
                // One heartbeat round so followers have `leader_fresh = true` and commit noop.
                self.tick_all(3);
                return l;
            }
        }
        panic!("cluster failed to elect a leader");
    }
}

/// Ongaro §4.2.3 & §6.2 / etcd-io/raft `TestCheckQuorum` disruptive-server protection:
/// a partitioned or removed voter with a runaway term sending an unforced `RequestVoteReq`
/// MUST be rejected by both the healthy leader and healthy followers without bumping
/// `current_term` or triggering a step-down.
#[test]
fn disruptive_high_term_request_vote_ignored_by_healthy_cluster() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let leader = c.elect_healthy_leader();
    let healthy_term = c.nodes[&leader].current_term();
    let follower = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader)
        .unwrap()
        .to_owned();
    let disruptor = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader && *d != follower)
        .unwrap()
        .to_owned();

    let disruptive_vote = RaftMessage::RequestVoteReq(VoteReq {
        term: healthy_term + 100,
        candidate_did: disruptor.clone(),
        last_log_index: 999,
        last_log_term: healthy_term + 100,
        force: false,
    });

    // Send directly to the healthy leader: must NOT step down and must NOT bump term.
    let leader_actions = c.nodes.get_mut(&leader).unwrap().step_message(disruptive_vote.clone());
    assert_eq!(c.nodes[&leader].role(), Role::Leader);
    assert_eq!(c.nodes[&leader].current_term(), healthy_term);
    assert!(leader_actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::RequestVoteResp(r)
        } if to_did == &disruptor && !r.granted && r.term == healthy_term
    )));

    // Send directly to a healthy follower: must keep current_term and reject without stepping down.
    let follower_actions = c.nodes.get_mut(&follower).unwrap().step_message(disruptive_vote);
    assert_eq!(c.nodes[&follower].role(), Role::Follower);
    assert_eq!(c.nodes[&follower].current_term(), healthy_term);
    assert_eq!(c.nodes[&follower].leader_did(), Some(leader.as_str()));
    assert!(follower_actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::RequestVoteResp(r)
        } if to_did == &disruptor && !r.granted && r.term == healthy_term
    )));
}

/// Ongaro §3.10 / etcd-io/raft `TestLeaderTransfer` + `TestLeaderTransferIgnoreProposal`:
/// while a leadership transfer is in flight, proposals are rejected with `TransferInProgress`;
/// once the transferee catches up, `TimeoutNow` emits a forced `RequestVoteReq { force: true }`
/// that bypasses `leader_fresh` on the healthy cluster and completes the transfer cleanly.
#[test]
fn timeout_now_forced_transfer_bypasses_leader_fresh_and_blocks_proposals() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let old_leader = c.elect_healthy_leader();
    let target = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != old_leader)
        .unwrap()
        .to_owned();

    // Start transfer while the cluster is healthy (`leader_fresh = true` everywhere).
    let actions = c.nodes.get_mut(&old_leader).unwrap().transfer_leader(&target).unwrap();

    // Before the transfer finishes delivering, proposals MUST be blocked with TransferInProgress.
    let cmd_err = c.nodes.get_mut(&old_leader).unwrap().propose_command(b"blocked".to_vec()).unwrap_err();
    assert_eq!(cmd_err, ProposeError::TransferInProgress { target_did: target.clone() });
    let conf_err = c
        .nodes
        .get_mut(&old_leader)
        .unwrap()
        .propose_conf_change(ConfChangeAction::AddLearner, "n4".to_owned())
        .unwrap_err();
    assert_eq!(conf_err, ProposeError::TransferInProgress { target_did: target.clone() });

    // Deliver TimeoutNow -> forced RequestVoteReq { force: true } -> RequestVoteResp -> become_leader.
    let mut saw_forced_vote = false;
    c.process_actions(&old_leader, actions);
    let mut steps = 0;
    while let Some((to_did, msg)) = c.queue.pop_front() {
        steps += 1;
        assert!(steps < 1000);
        if let RaftMessage::RequestVoteReq(ref req) = msg {
            if req.candidate_did == target && req.force {
                saw_forced_vote = true;
            }
        }
        let next = c.nodes.get_mut(&to_did).unwrap().step_message(msg);
        c.process_actions(&to_did, next);
    }

    assert!(saw_forced_vote, "TimeoutNow must emit RequestVoteReq with force = true");
    assert_eq!(c.leader().as_deref(), Some(target.as_str()));
    assert_eq!(c.nodes[&old_leader].role(), Role::Follower);

    // New leader immediately accepts proposals.
    let (_, prop_actions) = c.nodes.get_mut(&target).unwrap().propose_command(b"after-transfer".to_vec()).unwrap();
    c.process_actions(&target, prop_actions);
    c.deliver_all();
    assert!(c.nodes[&target].commit_index() >= 2);
}

/// Ongaro §3.10 / etcd-io/raft `TestLeaderTransferTimeout`:
/// initiating a transfer to an unreachable/dead peer blocks proposals temporarily,
/// then aborts after `election_timeout_ticks` so the leader resumes normal writes.
#[test]
fn transfer_to_dead_peer_aborts_after_election_timeout_and_resumes_writes() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let leader = c.elect_healthy_leader();
    let dead_peer = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader)
        .unwrap()
        .to_owned();

    // Partition the target peer so it never receives TimeoutNow.
    c.partitioned.insert(dead_peer.clone());

    let actions = c.nodes.get_mut(&leader).unwrap().transfer_leader(&dead_peer).unwrap();
    c.process_actions(&leader, actions);
    c.deliver_all();

    // Immediately after starting transfer, writes are blocked.
    assert_eq!(
        c.nodes.get_mut(&leader).unwrap().propose_command(b"during".to_vec()).unwrap_err(),
        ProposeError::TransferInProgress { target_did: dead_peer.clone() }
    );

    // Advance past leader's election_timeout_ticks (with the other follower still healthy for CheckQuorum).
    c.tick_all(12);

    // Leader kept leadership and aborted the stalled transfer, so writes succeed again.
    assert_eq!(c.nodes[&leader].role(), Role::Leader);
    let (idx, prop_actions) = c
        .nodes
        .get_mut(&leader)
        .unwrap()
        .propose_command(b"resumed".to_vec())
        .expect("proposals must resume after transfer timeout");
    c.process_actions(&leader, prop_actions);
    c.deliver_all();
    assert!(c.nodes[&leader].commit_index() >= idx);
}

/// Ongaro §4.2.2 / etcd-io/raft self-removal:
/// when a leader commits a `RemoveMember` entry that removes itself from the voter set,
/// it steps down immediately on commit and the remaining voters elect a new leader.
#[test]
fn removed_leader_steps_down_immediately_on_conf_commit() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let old_leader = c.elect_healthy_leader();

    let (conf_idx, actions) = c
        .nodes
        .get_mut(&old_leader)
        .unwrap()
        .propose_conf_change(ConfChangeAction::RemoveMember, old_leader.clone())
        .unwrap();
    c.process_actions(&old_leader, actions);
    c.deliver_all();

    assert!(c.nodes[&old_leader].commit_index() >= conf_idx);
    assert_eq!(
        c.nodes[&old_leader].role(),
        Role::Follower,
        "removed leader must step down immediately upon committing its own removal"
    );

    // Remaining two voters elect a new leader and commit a command.
    let new_leader = c.elect_healthy_leader();
    assert_ne!(new_leader, old_leader);
    let (cmd_idx, prop_actions) = c
        .nodes
        .get_mut(&new_leader)
        .unwrap()
        .propose_command(b"post-removal".to_vec())
        .unwrap();
    c.process_actions(&new_leader, prop_actions);
    c.deliver_all();
    assert!(c.nodes[&new_leader].commit_index() >= cmd_idx);
}

/// Ongaro §6.2 / etcd-io/raft `TestCheckQuorum`:
/// an isolated leader steps down within `election_timeout_ticks` and fails any pending
/// `ReadIndex` requests rather than hanging or serving stale reads.
#[test]
fn check_quorum_steps_down_isolated_leader_and_fails_read_index() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let leader = c.elect_healthy_leader();

    // Isolate the leader from the cluster.
    c.partitioned.insert(leader.clone());

    // Queue a linearizable ReadIndex on the now-isolated leader.
    let read_actions = c.nodes.get_mut(&leader).unwrap().request_read_index(77).unwrap();
    c.process_actions(&leader, read_actions);
    c.deliver_all();

    // Tick past CheckQuorum window.
    c.tick_all(12);

    assert_eq!(c.nodes[&leader].role(), Role::Follower, "isolated leader must step down via CheckQuorum");
    assert!(
        c.read_failed.iter().any(|(did, req_id, _)| did == &leader && *req_id == 77),
        "pending ReadIndex must fail when isolated leader steps down"
    );
}

/// etcd-io/raft compacted-prefix recovery:
/// when a follower has compacted its log up to `snapshot_index` and receives an `AppendEntriesReq`
/// with `prev_log_index < snapshot_index`, it replies cleanly with `conflict_index = snapshot_index + 1`
/// and never corrupts its compacted prefix or panics.
#[test]
fn stale_prev_log_below_snapshot_recovers_via_conflict_index() {
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let snap = SnapshotData {
        meta: SnapshotMeta { index: 10, term: 3, conf: conf.clone() },
        bytes: b"{}".to_vec(),
    };
    let mut follower = RaftNode::new(
        RaftConfig::new("n2"),
        HardState { current_term: 3, voted_for: Some("n1".into()) },
        Some(snap),
        vec![RaftEntry { index: 11, term: 3, payload: EntryPayload::Command { data: b"k11".to_vec() } }],
        conf,
    );

    // Leader sends a stale AppendEntries with prev_log_index = 5 (< snapshot_index = 10).
    let actions = follower.step_message(RaftMessage::AppendEntriesReq(AppendReq {
        term: 3,
        leader_did: "n1".into(),
        prev_log_index: 5,
        prev_log_term: 2,
        entries: vec![],
        leader_commit: 10,
        read_ctx: None,
    }));

    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::AppendEntriesResp(r)
        } if to_did == "n1" && !r.success && r.conflict_index == Some(11)
    )));
    assert_eq!(follower.snapshot_index(), 10);
    assert_eq!(follower.last_index(), 11);
    assert_eq!(follower.entry_at(11).map(|e| e.term), Some(3));
}

/// Ongaro Fig. 2 / etcd-io/raft `TestFollowerCheckMsgApp`:
/// an out-of-order, shorter `AppendEntriesReq` whose entries match the follower's existing log
/// MUST NOT truncate the follower's longer matching suffix.
#[test]
fn out_of_order_old_append_entries_never_truncates_matching_suffix() {
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let mut follower = RaftNode::new(
        RaftConfig::new("n2"),
        HardState { current_term: 2, voted_for: Some("n1".into()) },
        None,
        vec![
            RaftEntry { index: 1, term: 2, payload: EntryPayload::Noop },
            RaftEntry { index: 2, term: 2, payload: EntryPayload::Command { data: b"a".to_vec() } },
            RaftEntry { index: 3, term: 2, payload: EntryPayload::Command { data: b"b".to_vec() } },
            RaftEntry { index: 4, term: 2, payload: EntryPayload::Command { data: b"c".to_vec() } },
        ],
        conf,
    );

    // Stale/reordered AppendEntries from the same leader containing only [index 2] (term 2).
    let actions = follower.step_message(RaftMessage::AppendEntriesReq(AppendReq {
        term: 2,
        leader_did: "n1".into(),
        prev_log_index: 1,
        prev_log_term: 2,
        entries: vec![RaftEntry {
            index: 2,
            term: 2,
            payload: EntryPayload::Command { data: b"a".to_vec() },
        }],
        leader_commit: 2,
        read_ctx: None,
    }));

    // Follower MUST keep entries 3 and 4 intact and must NOT emit any truncation.
    assert_eq!(follower.last_index(), 4);
    assert_eq!(follower.entry_at(3).map(|e| e.term), Some(2));
    assert_eq!(follower.entry_at(4).map(|e| e.term), Some(2));
    assert!(
        !actions
            .iter()
            .any(|a| matches!(a, RaftAction::PersistEntries { truncate_from: Some(_), .. })),
        "matching stale AppendEntries must not truncate existing suffix"
    );
    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::AppendEntriesResp(r)
        } if to_did == "n1" && r.success && r.match_index == 2
    )));
}

/// Regression for Bug #1 (modeled in `MCRaftSafety_Red_StaleLeaderFresh`):
/// when `TimeoutNow` forces a healthy follower (`leader_fresh = true`) to start a campaign,
/// `start_campaign` MUST clear `leader_fresh = false` so the new `Candidate` does not wrongly
/// reject a valid higher-term unforced `RequestVoteReq` if the transfer races or splits.
#[test]
fn forced_transfer_clears_leader_fresh_so_concurrent_higher_term_vote_succeeds() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let leader = c.elect_healthy_leader();
    let healthy_term = c.nodes[&leader].current_term();
    let target = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader)
        .unwrap()
        .to_owned();
    let other = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader && *d != target)
        .unwrap()
        .to_owned();

    // Deliver TimeoutNow directly to `target` while `target` has `leader_fresh = true`.
    let _ = c.nodes.get_mut(&target).unwrap().step_message(RaftMessage::TimeoutNow {
        term: healthy_term,
        from_did: leader.clone(),
    });
    assert_eq!(c.nodes[&target].role(), Role::Candidate);
    assert_eq!(c.nodes[&target].current_term(), healthy_term + 1);

    // Now `other` sends a valid higher-term unforced RequestVoteReq(term = healthy_term + 2).
    // `target` MUST step down and grant the vote (proving `leader_fresh` was cleared!).
    let last_idx = c.nodes[&target].last_index();
    let last_term = c.nodes[&target].last_term();
    let actions = c
        .nodes
        .get_mut(&target)
        .unwrap()
        .step_message(RaftMessage::RequestVoteReq(VoteReq {
            term: healthy_term + 2,
            candidate_did: other.clone(),
            last_log_index: last_idx,
            last_log_term: last_term,
            force: false,
        }));
    assert_eq!(c.nodes[&target].role(), Role::Follower);
    assert_eq!(c.nodes[&target].current_term(), healthy_term + 2);
    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::RequestVoteResp(r)
        } if to_did == &other && r.granted && r.term == healthy_term + 2
    )));
}

/// Regression for Bug #2 (modeled in Lean `RaftCore.computeNextIndexOnConflict`):
/// when a leader compacted `conflict_term` into its snapshot (`snapshot_index = 10, snapshot_term = 2`)
/// and receives a conflict reply `(conflict_term = 2, conflict_index = 1)`, it MUST jump directly
/// to `next_index = 11` and replicate via `AppendEntriesReq` instead of shipping `InstallSnapshotReq`.
#[test]
fn compacted_snapshot_conflict_term_jumps_past_snapshot_without_install_snapshot() {
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let snap = SnapshotData {
        meta: SnapshotMeta { index: 10, term: 2, conf: conf.clone() },
        bytes: b"{}".to_vec(),
    };
    let mut leader = RaftNode::new(
        RaftConfig::new("n1"),
        HardState { current_term: 2, voted_for: Some("n1".into()) },
        Some(snap),
        vec![RaftEntry { index: 11, term: 3, payload: EntryPayload::Command { data: b"k11".to_vec() } }],
        conf,
    );
    // Elect `n1` as leader in term 3 via single-step vote quorum.
    let _ = leader.step_message(RaftMessage::TimeoutNow {
        term: 2,
        from_did: "n2".into(),
    });
    // Force campaign directly using tick (pre_vote=true -> let's use pre_vote=false node below).
    let mut cfg = RaftConfig::new("n1");
    cfg.pre_vote = false;
    cfg.election_timeout_ticks = 2;
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let snap = SnapshotData {
        meta: SnapshotMeta { index: 10, term: 2, conf: conf.clone() },
        bytes: b"{}".to_vec(),
    };
    leader = RaftNode::new(
        cfg,
        HardState { current_term: 2, voted_for: None },
        Some(snap),
        vec![RaftEntry { index: 11, term: 3, payload: EntryPayload::Command { data: b"k11".to_vec() } }],
        conf,
    );
    leader.tick();
    leader.tick();
    assert_eq!(leader.role(), Role::Candidate);
    let _ = leader.step_message(RaftMessage::RequestVoteResp(defra_raft_core::VoteResp {
        term: 3,
        from_did: "n2".into(),
        granted: true,
    }));
    assert_eq!(leader.role(), Role::Leader);

    // Follower `n3` had [1..10(t=2), 11(t=2)] and rejects AppendEntries with conflict_term=2, conflict_index=1.
    let actions = leader.step_message(RaftMessage::AppendEntriesResp(AppendResp {
        term: 3,
        from_did: "n3".into(),
        success: false,
        match_index: 0,
        conflict_index: Some(1),
        conflict_term: Some(2),
        read_ctx: None,
    }));

    assert!(
        !actions.iter().any(|a| matches!(a, RaftAction::Send { msg: RaftMessage::InstallSnapshotReq(_), .. })),
        "must NOT ship InstallSnapshot when conflict_term matches leader snapshot_term"
    );
    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::AppendEntriesReq(req)
        } if to_did == "n3" && req.prev_log_index == 10 && req.prev_log_term == 2
    )));
}

/// etcd-io/raft `TestPreVote` with asymmetric bridge partition (`n1 <-> n2 <-> n3`, `n1 <-/-> n3`):
/// while `n1` leads via `{n1, n2}`, `n3` repeatedly times out and sends `PreVoteReq` to `n2`.
/// `n2` rejects `n3` because `leader_fresh = true`, so `n1`'s term is NEVER disrupted; once `n1`
/// is isolated, `{n2, n3}` cleanly elect a new leader and commit writes.
#[test]
fn asymmetric_partition_prevote_never_disrupts_leader_and_recovers_on_failover() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let leader = c.elect_healthy_leader();
    let initial_term = c.nodes[&leader].current_term();
    let bridge = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader)
        .unwrap()
        .to_owned();
    let isolated_from_leader = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader && *d != bridge)
        .unwrap()
        .to_owned();

    // Custom delivery loop dropping ONLY direct links between `leader` and `isolated_from_leader`.
    for _ in 0..40 {
        for did in ["n1", "n2", "n3"] {
            let actions = c.nodes.get_mut(did).unwrap().tick();
            for action in actions {
                if let RaftAction::Send { to_did, msg } = action {
                    let blocked = (did == leader && to_did == isolated_from_leader)
                        || (did == isolated_from_leader && to_did == leader);
                    if !blocked {
                        c.queue.push_back((to_did, msg));
                    }
                }
            }
        }
        while let Some((to_did, msg)) = c.queue.pop_front() {
            let actions = c.nodes.get_mut(&to_did).unwrap().step_message(msg);
            for action in actions {
                if let RaftAction::Send { to_did: dst, msg: m } = action {
                    let blocked = (to_did == leader && dst == isolated_from_leader)
                        || (to_did == isolated_from_leader && dst == leader);
                    if !blocked {
                        c.queue.push_back((dst, m));
                    }
                }
            }
        }
    }

    assert_eq!(c.nodes[&leader].role(), Role::Leader);
    assert_eq!(
        c.nodes[&leader].current_term(),
        initial_term,
        "asymmetric peer PreVotes must never disrupt healthy leader term"
    );

    // Now isolate the old leader completely; `{bridge, isolated_from_leader}` must elect a leader.
    c.partitioned.insert(leader.clone());
    let new_leader = c.elect_healthy_leader();
    assert_ne!(new_leader, leader);
    let (idx, actions) = c
        .nodes
        .get_mut(&new_leader)
        .unwrap()
        .propose_command(b"after-asym-failover".to_vec())
        .unwrap();
    c.process_actions(&new_leader, actions);
    c.deliver_all();
    assert!(c.nodes[&new_leader].commit_index() >= idx);
}

/// Ongaro §5.2 / etcd-io/raft `TestCandidateFallback`:
/// a `Candidate` receiving an `AppendEntriesReq` for its OWN current term MUST immediately
/// step down to `Follower`, recognize the sender as leader, and accept the append.
#[test]
fn candidate_steps_down_to_follower_on_same_term_append_entries() {
    let mut cfg = RaftConfig::new("n2");
    cfg.pre_vote = false;
    cfg.election_timeout_ticks = 2;
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let mut cand = RaftNode::new(cfg, HardState::default(), None, vec![], conf);
    cand.tick();
    cand.tick();
    assert_eq!(cand.role(), Role::Candidate);
    assert_eq!(cand.current_term(), 1);

    let actions = cand.step_message(RaftMessage::AppendEntriesReq(AppendReq {
        term: 1,
        leader_did: "n1".into(),
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![RaftEntry { index: 1, term: 1, payload: EntryPayload::Noop }],
        leader_commit: 0,
        read_ctx: None,
    }));

    assert_eq!(cand.role(), Role::Follower);
    assert_eq!(cand.current_term(), 1);
    assert_eq!(cand.leader_did(), Some("n1"));
    assert_eq!(cand.last_index(), 1);
    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::AppendEntriesResp(r)
        } if to_did == "n1" && r.success && r.match_index == 1
    )));
}

/// Ongaro §4.1 / etcd-io/raft uncommitted ConfChange truncation rollback:
/// if a leader appends a `ConfChange` (`AddLearner("n4")`) that is never committed and a higher-term
/// leader later overwrites that entry, the node MUST roll back `conf()` and `has_pending_conf()`.
#[test]
fn uncommitted_conf_change_rolls_back_on_truncation_by_new_leader() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let old_leader = c.elect_healthy_leader();
    let old_term = c.nodes[&old_leader].current_term();
    let commit_before = c.nodes[&old_leader].commit_index();

    // Partition old_leader so its ConfChange stays uncommitted.
    c.partitioned.insert(old_leader.clone());
    let (conf_idx, _) = c
        .nodes
        .get_mut(&old_leader)
        .unwrap()
        .propose_conf_change(ConfChangeAction::AddLearner, "n4".to_owned())
        .unwrap();
    assert!(c.nodes[&old_leader].conf().learners.contains(&"n4".to_owned()));
    assert!(c.nodes[&old_leader].has_pending_conf());

    // Remaining quorum elects a new leader and commits a different command at `conf_idx`.
    let new_leader = c.elect_healthy_leader();
    assert!(c.nodes[&new_leader].current_term() > old_term);
    let (cmd_idx, actions) = c
        .nodes
        .get_mut(&new_leader)
        .unwrap()
        .propose_command(b"overwrite-conf".to_vec())
        .unwrap();
    c.process_actions(&new_leader, actions);
    c.deliver_all();
    assert!(cmd_idx >= conf_idx);

    // Heal partition: old_leader truncates its uncommitted ConfChange and restores original conf.
    c.partitioned.remove(&old_leader);
    c.tick_all(12);

    assert_eq!(c.nodes[&old_leader].role(), Role::Follower);
    assert!(
        !c.nodes[&old_leader].conf().learners.contains(&"n4".to_owned()),
        "truncated uncommitted AddLearner must roll back conf()"
    );
    assert!(!c.nodes[&old_leader].has_pending_conf());
    assert!(c.nodes[&old_leader].commit_index() > commit_before);
}

/// Ongaro §6.4 (`ReadIndexSafety.tla`):
/// a newly elected leader MUST reject `request_read_index` with `LeaderNotReady` until its
/// current-term Noop barrier commits; once committed, `ReadIndex` succeeds after quorum heartbeat ack.
#[test]
fn read_index_fails_across_leader_change_and_waits_for_new_term_noop_barrier() {
    let mut cfg = RaftConfig::new("n1");
    cfg.pre_vote = false;
    cfg.election_timeout_ticks = 2;
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let mut n1 = RaftNode::new(cfg, HardState::default(), None, vec![], conf);
    n1.tick();
    n1.tick();
    let _ = n1.step_message(RaftMessage::RequestVoteResp(defra_raft_core::VoteResp {
        term: 1,
        from_did: "n2".into(),
        granted: true,
    }));
    assert_eq!(n1.role(), Role::Leader);
    assert_eq!(n1.commit_index(), 0, "Noop not yet committed");

    // Before current-term Noop commits -> MUST reject with LeaderNotReady!
    assert_eq!(n1.request_read_index(1).unwrap_err(), ProposeError::LeaderNotReady);

    // Follower `n2` acks the Noop at index 1 -> commits Noop.
    let _ = n1.step_message(RaftMessage::AppendEntriesResp(AppendResp {
        term: 1,
        from_did: "n2".into(),
        success: true,
        match_index: 1,
        conflict_index: None,
        conflict_term: None,
        read_ctx: None,
    }));
    assert_eq!(n1.commit_index(), 1);

    // Now ReadIndex is accepted and waits for a heartbeat quorum ack carrying read_ctx.
    let read_actions = n1.request_read_index(2).unwrap();
    let ctx = read_actions
        .iter()
        .find_map(|a| match a {
            RaftAction::Send { msg: RaftMessage::AppendEntriesReq(r), .. } => r.read_ctx,
            _ => None,
        })
        .expect("ReadIndex must broadcast read_ctx");

    let ready_actions = n1.step_message(RaftMessage::AppendEntriesResp(AppendResp {
        term: 1,
        from_did: "n2".into(),
        success: true,
        match_index: 1,
        conflict_index: None,
        conflict_term: None,
        read_ctx: Some(ctx),
    }));
    assert!(ready_actions.iter().any(|a| matches!(
        a,
        RaftAction::ReadIndexReady { request_id: 2, read_index: 1 }
    )));
}

/// Split-vote convergence (4-node cluster with identical initial timeouts):
/// simultaneous campaigns split votes, redraw timeouts, and converge to a single leader.
#[test]
fn split_vote_converges_cleanly_without_livelock() {
    let dids = ["n1", "n2", "n3", "n4"];
    let voters: Vec<String> = dids.iter().map(|s| (*s).to_owned()).collect();
    let conf = ConfState::with_voters(voters);
    let mut nodes: BTreeMap<String, RaftNode> = BTreeMap::new();
    for did in dids {
        let mut cfg = RaftConfig::new(did);
        cfg.election_timeout_ticks = 4; // Force simultaneous initial split vote!
        cfg.heartbeat_interval_ticks = 2;
        cfg.pre_vote = false;
        nodes.insert(did.to_owned(), RaftNode::new(cfg, HardState::default(), None, vec![], conf.clone()));
    }

    let mut queue: VecDeque<(String, RaftMessage)> = VecDeque::new();
    let mut redraw_seed: u64 = 1;
    let mut elected = None;
    for _ in 0..80 {
        for did in dids {
            let actions = nodes.get_mut(did).unwrap().tick();
            for action in actions {
                match action {
                    RaftAction::Send { to_did, msg } => queue.push_back((to_did, msg)),
                    RaftAction::RedrawElectionTimeout => {
                        redraw_seed = redraw_seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let next_t = 4 + ((redraw_seed >> 33) % 7);
                        nodes.get_mut(did).unwrap().set_election_timeout_ticks(next_t);
                    }
                    _ => {}
                }
            }
        }
        while let Some((to_did, msg)) = queue.pop_front() {
            let actions = nodes.get_mut(&to_did).unwrap().step_message(msg);
            for action in actions {
                match action {
                    RaftAction::Send { to_did: dst, msg: m } => queue.push_back((dst, m)),
                    RaftAction::RedrawElectionTimeout => {
                        redraw_seed = redraw_seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let next_t = 4 + ((redraw_seed >> 33) % 7);
                        nodes.get_mut(&to_did).unwrap().set_election_timeout_ticks(next_t);
                    }
                    _ => {}
                }
            }
        }
        if let Some(l) = dids.iter().find(|d| nodes[**d].role() == Role::Leader) {
            elected = Some((*l).to_owned());
            break;
        }
    }
    assert!(elected.is_some(), "4-node split vote must converge to a single leader");
}

/// Ongaro Fig. 2 crash durability (`MCRaftSafety_Red_LoseVoteOnCrash`):
/// after granting a vote in term T, persisting HardState, and rebooting from disk, the node
/// MUST grant idempotently to the SAME candidate and reject a DIFFERENT candidate in term T.
#[test]
fn crash_restart_preserves_voted_for_term_and_rejects_second_vote_in_same_term() {
    let conf = ConfState::with_voters(vec!["n1".into(), "n2".into(), "n3".into()]);
    let mut node = RaftNode::new(RaftConfig::new("n2"), HardState::default(), None, vec![], conf.clone());

    let actions = node.step_message(RaftMessage::RequestVoteReq(VoteReq {
        term: 5,
        candidate_did: "n1".into(),
        last_log_index: 0,
        last_log_term: 0,
        force: false,
    }));
    let persisted_hs = actions
        .iter()
        .find_map(|a| match a {
            RaftAction::PersistHardState(hs) => Some(hs.clone()),
            _ => None,
        })
        .expect("granting vote must emit PersistHardState");
    assert_eq!(persisted_hs.current_term, 5);
    assert_eq!(persisted_hs.voted_for.as_deref(), Some("n1"));

    // Simulate crash & reboot from persisted HardState.
    let mut rebooted = RaftNode::new(RaftConfig::new("n2"), persisted_hs, None, vec![], conf);

    // Different candidate `n3` in same term 5 MUST be rejected.
    let reject_actions = rebooted.step_message(RaftMessage::RequestVoteReq(VoteReq {
        term: 5,
        candidate_did: "n3".into(),
        last_log_index: 10,
        last_log_term: 5,
        force: false,
    }));
    assert!(reject_actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::RequestVoteResp(r)
        } if to_did == "n3" && !r.granted && r.term == 5
    )));

    // Same candidate `n1` retrying in term 5 MUST still be granted idempotently.
    let idempotent_actions = rebooted.step_message(RaftMessage::RequestVoteReq(VoteReq {
        term: 5,
        candidate_did: "n1".into(),
        last_log_index: 0,
        last_log_term: 0,
        force: false,
    }));
    assert!(idempotent_actions.iter().any(|a| matches!(
        a,
        RaftAction::Send {
            to_did,
            msg: RaftMessage::RequestVoteResp(r)
        } if to_did == "n1" && r.granted && r.term == 5
    )));
}

/// Pipelined `AppendEntries` inflight window (etcd-io/raft `StateReplicate` + `Inflights`):
/// once followers confirm initial log match, proposing 10 commands back-to-back BEFORE any
/// ack returns MUST pipeline 10 distinct single-entry appends per follower with ZERO duplicate
/// entry retransmissions, and MUST recover cleanly if one pipelined packet is dropped mid-flight.
#[test]
fn pipelined_append_entries_avoids_duplicate_retransmission_and_recovers_from_packet_drop() {
    let mut c = EdgeCluster::new(&["n1", "n2", "n3"], true);
    let leader = c.elect_healthy_leader();
    let follower = ["n1", "n2", "n3"]
        .into_iter()
        .find(|d| *d != leader)
        .unwrap()
        .to_owned();

    // Propose 10 commands back-to-back without delivering any replies in between!
    let mut entries_sent_to_follower = 0usize;
    let mut last_idx = 0u64;
    for k in 0..10u64 {
        let (idx, actions) = c
            .nodes
            .get_mut(&leader)
            .unwrap()
            .propose_command(format!("pipe-{k}").into_bytes())
            .unwrap();
        last_idx = idx;
        for a in &actions {
            if let RaftAction::Send {
                to_did,
                msg: RaftMessage::AppendEntriesReq(req),
            } = a
            {
                if to_did == &follower {
                    entries_sent_to_follower += req.entries.len();
                }
            }
        }
        c.process_actions(&leader, actions);
    }

    // Without pipelining, 10 unacked proposals would send 1+2+...+10 = 55 entries to `follower`!
    // With pipelining, it MUST send exactly 10 entries (1 per proposal, ZERO duplicates!).
    assert_eq!(
        entries_sent_to_follower, 10,
        "pipelined leader must send each entry once without quadratic retransmission"
    );

    // Deliberately drop the 4th pipelined AppendEntriesReq headed to `follower`!
    let mut dropped = false;
    let mut seen_to_follower = 0usize;
    let mut kept = VecDeque::new();
    while let Some(item) = c.queue.pop_front() {
        if item.0 == follower && matches!(item.1, RaftMessage::AppendEntriesReq(_)) {
            seen_to_follower += 1;
            if seen_to_follower == 4 && !dropped {
                dropped = true;
                continue;
            }
        }
        kept.push_back(item);
    }
    assert!(dropped);
    c.queue = kept;

    // Deliver remaining packets and tick a few heartbeats -> conflict recovery MUST fill the gap!
    c.deliver_all();
    c.tick_all(6);

    assert_eq!(c.nodes[&leader].commit_index(), last_idx);
    assert_eq!(c.nodes[&follower].commit_index(), last_idx);
    assert_eq!(c.nodes[&follower].last_index(), last_idx);
}
