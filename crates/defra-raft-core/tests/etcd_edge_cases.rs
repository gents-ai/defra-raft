use std::collections::{BTreeMap, BTreeSet, VecDeque};

use defra_raft_core::{
    AppendReq, ConfChangeAction, ConfState, EntryPayload, HardState, ProposeError, RaftAction,
    RaftConfig, RaftEntry, RaftMessage, RaftNode, Role, SnapshotData, SnapshotMeta, VoteReq,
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
