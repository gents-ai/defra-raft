use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::decisions::{
    append_decision, may_propose_conf_change, may_serve_read_index, term_action, vote_decision,
    AppendVerdict, ConfChangeAction, MemberKind, Role, TermAction, VoteGrant, VoteState,
};
use crate::log::{cmp_nat, compare_log, compute_commit_index, is_quorum, ConfState, LogEntry, LogState};

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EntryPayload {
    Noop,
    Command { data: Vec<u8> },
    ConfChange {
        action: ConfChangeAction,
        target_did: String,
        #[serde(default)]
        target_addr: Option<String>,
        resulting_conf: ConfState,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftEntry {
    pub index: u64,
    pub term: u64,
    pub payload: EntryPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub index: u64,
    pub term: u64,
    pub conf: ConfState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotData {
    pub meta: SnapshotMeta,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RaftMessage {
    PreVoteReq {
        term: u64,
        candidate_did: String,
        last_log_index: u64,
        last_log_term: u64,
    },
    PreVoteResp {
        term: u64,
        from_did: String,
        granted: bool,
    },
    RequestVoteReq {
        term: u64,
        candidate_did: String,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        term: u64,
        from_did: String,
        granted: bool,
    },
    AppendEntriesReq {
        term: u64,
        leader_did: String,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftEntry>,
        leader_commit: u64,
        read_ctx: Option<u64>,
    },
    AppendEntriesResp {
        term: u64,
        from_did: String,
        success: bool,
        match_index: u64,
        conflict_index: Option<u64>,
        conflict_term: Option<u64>,
        read_ctx: Option<u64>,
    },
    InstallSnapshotReq {
        term: u64,
        leader_did: String,
        snapshot: SnapshotData,
    },
    InstallSnapshotResp {
        term: u64,
        from_did: String,
        last_included_index: u64,
    },
    TimeoutNow {
        term: u64,
        from_did: String,
    },
}

impl RaftMessage {
    /// The inner protocol sender DID claimed by this RPC message.
    /// Transport layers MUST verify this matches the cryptographically authenticated peer DID.
    pub fn sender_did(&self) -> &str {
        match self {
            RaftMessage::PreVoteReq { candidate_did, .. } => candidate_did,
            RaftMessage::PreVoteResp { from_did, .. } => from_did,
            RaftMessage::RequestVoteReq { candidate_did, .. } => candidate_did,
            RaftMessage::RequestVoteResp { from_did, .. } => from_did,
            RaftMessage::AppendEntriesReq { leader_did, .. } => leader_did,
            RaftMessage::AppendEntriesResp { from_did, .. } => from_did,
            RaftMessage::InstallSnapshotReq { leader_did, .. } => leader_did,
            RaftMessage::InstallSnapshotResp { from_did, .. } => from_did,
            RaftMessage::TimeoutNow { from_did, .. } => from_did,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftAction {
    PersistHardState(HardState),
    PersistEntries {
        truncate_from: Option<u64>,
        entries: Vec<RaftEntry>,
    },
    PersistSnapshot {
        snapshot: SnapshotData,
        /// When true, all local log entries (including any divergent suffix above `snapshot.meta.index`)
        /// must be atomically wiped from durable storage.
        clear_all_entries: bool,
    },
    Send {
        to_did: String,
        msg: RaftMessage,
    },
    CommitUpTo(u64),
    ReadIndexReady {
        request_id: u64,
        read_index: u64,
    },
    ReadIndexFailed {
        request_id: u64,
        reason: String,
    },
    RedrawElectionTimeout,
    LeaderChanged(Option<String>),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProposeError {
    #[error("node is not the leader (known leader: {leader:?})")]
    NotLeader { leader: Option<String> },
    #[error("leader has not yet committed a current-term barrier entry")]
    LeaderNotReady,
    #[error("configuration change rejected: {reason}")]
    InvalidConfChange { reason: String },
    #[error("target voter {target_did} is not in current voter set")]
    UnknownTransferTarget { target_did: String },
}

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub self_did: String,
    pub election_timeout_ticks: u64,
    pub heartbeat_interval_ticks: u64,
    pub pre_vote: bool,
}

impl RaftConfig {
    pub fn new(self_did: impl Into<String>) -> Self {
        Self {
            self_did: self_did.into(),
            election_timeout_ticks: 10,
            heartbeat_interval_ticks: 3,
            pre_vote: true,
        }
    }
}

#[derive(Debug, Clone)]
struct PendingRead {
    request_id: u64,
    ctx: u64,
    read_index: u64,
    voters_snapshot: BTreeSet<String>,
    acks: BTreeSet<String>,
}

/// Pure, zero-IO Raft consensus state machine.
/// Every protocol decision delegates to the Lean-verified functions in `crate::decisions` and `crate::log`.
#[derive(Debug, Clone)]
pub struct RaftNode {
    cfg: RaftConfig,
    hard_state: HardState,
    role: Role,
    leader_did: Option<String>,
    snapshot_meta: SnapshotMeta,
    entries: Vec<RaftEntry>,
    commit_index: u64,
    conf: ConfState,
    last_conf_index: u64,

    // Election / heartbeat timers (measured in logical ticks)
    election_elapsed: u64,
    heartbeat_elapsed: u64,
    leader_fresh: bool,

    // Candidate / PreCandidate vote tallies
    votes_granted: BTreeSet<String>,
    pre_votes_granted: BTreeSet<String>,

    // Leader replication tracking & CheckQuorum
    next_index: BTreeMap<String, u64>,
    match_index: BTreeMap<String, u64>,
    check_quorum_elapsed: u64,
    quorum_acked: BTreeSet<String>,
    pending_reads: Vec<PendingRead>,
    next_read_ctx: u64,

    // Cached snapshot bytes for streaming to lagging followers/learners
    latest_snapshot: Option<SnapshotData>,
}

impl RaftNode {
    pub fn new(
        cfg: RaftConfig,
        hard_state: HardState,
        snapshot: Option<SnapshotData>,
        entries: Vec<RaftEntry>,
        initial_conf: ConfState,
    ) -> Self {
        let snapshot_meta = snapshot.as_ref().map_or_else(
            || SnapshotMeta {
                index: 0,
                term: 0,
                conf: initial_conf.clone(),
            },
            |s| s.meta.clone(),
        );
        let mut conf = snapshot_meta.conf.clone();
        let mut last_conf_index = 0;
        for entry in &entries {
            if let EntryPayload::ConfChange { resulting_conf, .. } = &entry.payload {
                conf = resulting_conf.clone();
                last_conf_index = entry.index;
            }
        }
        let commit_index = snapshot_meta.index;
        Self {
            cfg,
            hard_state,
            role: Role::Follower,
            leader_did: None,
            snapshot_meta,
            entries,
            commit_index,
            conf,
            last_conf_index,
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            leader_fresh: false,
            votes_granted: BTreeSet::new(),
            pre_votes_granted: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            check_quorum_elapsed: 0,
            quorum_acked: BTreeSet::new(),
            pending_reads: Vec::new(),
            next_read_ctx: 1,
            latest_snapshot: snapshot,
        }
    }

    pub fn self_did(&self) -> &str {
        &self.cfg.self_did
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn current_term(&self) -> u64 {
        self.hard_state.current_term
    }

    pub fn voted_for(&self) -> Option<&str> {
        self.hard_state.voted_for.as_deref()
    }

    pub fn hard_state(&self) -> &HardState {
        &self.hard_state
    }

    pub fn leader_did(&self) -> Option<&str> {
        self.leader_did.as_deref()
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn conf(&self) -> &ConfState {
        &self.conf
    }

    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_meta.index
    }

    pub fn snapshot_term(&self) -> u64 {
        self.snapshot_meta.term
    }

    pub fn entries(&self) -> &[RaftEntry] {
        &self.entries
    }

    pub fn entry_at(&self, index: u64) -> Option<&RaftEntry> {
        if index <= self.snapshot_meta.index {
            return None;
        }
        self.entries.iter().find(|e| e.index == index)
    }

    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_meta.index, |e| e.index)
    }

    pub fn last_term(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_meta.term, |e| e.term)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            Some(0)
        } else if index == self.snapshot_meta.index {
            Some(self.snapshot_meta.term)
        } else if index < self.snapshot_meta.index {
            None
        } else {
            self.entries.iter().find(|e| e.index == index).map(|e| e.term)
        }
    }

    pub fn match_index(&self, did: &str) -> u64 {
        self.match_index.get(did).copied().unwrap_or(0)
    }

    pub fn set_election_timeout_ticks(&mut self, ticks: u64) {
        self.cfg.election_timeout_ticks = ticks.max(2);
    }

    pub fn has_pending_conf(&self) -> bool {
        self.last_conf_index > self.commit_index
    }

    fn log_state_view(&self) -> LogState {
        LogState {
            snapshot_index: self.snapshot_meta.index,
            snapshot_term: self.snapshot_meta.term,
            entries: self
                .entries
                .iter()
                .map(|e| LogEntry {
                    index: e.index,
                    term: e.term,
                    command: String::new(),
                })
                .collect(),
        }
    }

    fn recompute_conf(&mut self) {
        let mut conf = self.snapshot_meta.conf.clone();
        let mut last_conf_index = 0;
        for entry in &self.entries {
            if let EntryPayload::ConfChange { resulting_conf, .. } = &entry.payload {
                conf = resulting_conf.clone();
                last_conf_index = entry.index;
            }
        }
        self.conf = conf;
        self.last_conf_index = last_conf_index;
    }

    fn set_leader(&mut self, new_leader: Option<String>, actions: &mut Vec<RaftAction>) {
        if self.leader_did != new_leader {
            self.leader_did = new_leader.clone();
            actions.push(RaftAction::LeaderChanged(new_leader));
        }
    }

    fn step_down(
        &mut self,
        new_term: u64,
        voted_for: Option<String>,
        new_leader: Option<String>,
        actions: &mut Vec<RaftAction>,
    ) {
        let term_changed = new_term != self.hard_state.current_term;
        let vote_changed = voted_for != self.hard_state.voted_for;
        self.hard_state.current_term = new_term;
        self.hard_state.voted_for = voted_for;
        if term_changed || vote_changed {
            actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
        }
        self.role = Role::Follower;
        self.votes_granted.clear();
        self.pre_votes_granted.clear();
        for pending in std::mem::take(&mut self.pending_reads) {
            actions.push(RaftAction::ReadIndexFailed {
                request_id: pending.request_id,
                reason: "leader stepped down".to_owned(),
            });
        }
        self.election_elapsed = 0;
        self.heartbeat_elapsed = 0;
        self.set_leader(new_leader, actions);
    }

    /// Advance logical clock by one tick.
    pub fn tick(&mut self) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        match self.role {
            Role::Leader => {
                // CheckQuorum (Ongaro §6.2): step down if an election timeout elapses without
                // hearing from a voter majority, preventing partitioned leaders from hanging reads/writes.
                self.check_quorum_elapsed += 1;
                if self.check_quorum_elapsed >= self.cfg.election_timeout_ticks {
                    self.check_quorum_elapsed = 0;
                    if self.conf.member_kind(&self.cfg.self_did) == MemberKind::Voter {
                        self.quorum_acked.insert(self.cfg.self_did.clone());
                    }
                    let acked_voters = self
                        .conf
                        .voters
                        .iter()
                        .filter(|v| self.quorum_acked.contains(*v))
                        .count();
                    self.quorum_acked.clear();
                    if !is_quorum(acked_voters, self.conf.voters.len()) {
                        let term = self.hard_state.current_term;
                        let vf = self.hard_state.voted_for.clone();
                        self.step_down(term, vf, None, &mut actions);
                        return actions;
                    }
                }
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_interval_ticks {
                    self.heartbeat_elapsed = 0;
                    let max_ctx = self.pending_reads.iter().map(|r| r.ctx).max();
                    self.broadcast_append_entries(max_ctx, &mut actions);
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                if self.conf.member_kind(&self.cfg.self_did) != MemberKind::Voter {
                    // Learners and removed nodes never start elections.
                    return actions;
                }
                self.election_elapsed += 1;
                if self.election_elapsed >= self.cfg.election_timeout_ticks {
                    self.election_elapsed = 0;
                    self.leader_fresh = false;
                    if self.cfg.pre_vote && self.role != Role::Candidate {
                        self.start_pre_vote(&mut actions);
                    } else {
                        self.start_election(&mut actions);
                    }
                }
            }
        }
        actions
    }

    fn start_pre_vote(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::PreCandidate;
        self.pre_votes_granted.clear();
        self.pre_votes_granted.insert(self.cfg.self_did.clone());
        actions.push(RaftAction::RedrawElectionTimeout);
        self.set_leader(None, actions);

        if is_quorum(self.pre_votes_granted.len(), self.conf.voters.len()) {
            self.start_election(actions);
            return;
        }

        let next_term = self.hard_state.current_term + 1;
        let last_log_index = self.last_index();
        let last_log_term = self.last_term();
        for peer in &self.conf.voters {
            if peer == &self.cfg.self_did {
                continue;
            }
            actions.push(RaftAction::Send {
                to_did: peer.clone(),
                msg: RaftMessage::PreVoteReq {
                    term: next_term,
                    candidate_did: self.cfg.self_did.clone(),
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn start_election(&mut self, actions: &mut Vec<RaftAction>) {
        self.hard_state.current_term += 1;
        self.hard_state.voted_for = Some(self.cfg.self_did.clone());
        actions.push(RaftAction::PersistHardState(self.hard_state.clone()));

        self.role = Role::Candidate;
        self.election_elapsed = 0;
        self.votes_granted.clear();
        self.votes_granted.insert(self.cfg.self_did.clone());
        actions.push(RaftAction::RedrawElectionTimeout);
        self.set_leader(None, actions);

        if is_quorum(self.votes_granted.len(), self.conf.voters.len()) {
            self.become_leader(actions);
            return;
        }

        let term = self.hard_state.current_term;
        let last_log_index = self.last_index();
        let last_log_term = self.last_term();
        for peer in &self.conf.voters {
            if peer == &self.cfg.self_did {
                continue;
            }
            actions.push(RaftAction::Send {
                to_did: peer.clone(),
                msg: RaftMessage::RequestVoteReq {
                    term,
                    candidate_did: self.cfg.self_did.clone(),
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn become_leader(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::Leader;
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        self.check_quorum_elapsed = 0;
        self.quorum_acked.clear();
        self.quorum_acked.insert(self.cfg.self_did.clone());
        self.leader_fresh = true;
        self.set_leader(Some(self.cfg.self_did.clone()), actions);

        let next_idx = self.last_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for peer in self.conf.all_peers() {
            self.next_index.insert(peer.to_owned(), next_idx);
            self.match_index.insert(
                peer.to_owned(),
                if peer == self.cfg.self_did {
                    self.last_index()
                } else {
                    0
                },
            );
        }

        // Append a current-term Noop barrier (Ongaro §5.4.2 / §6.4) so prior-term
        // entries commit and linearizable ReadIndex becomes ready immediately.
        let noop = RaftEntry {
            index: self.last_index() + 1,
            term: self.hard_state.current_term,
            payload: EntryPayload::Noop,
        };
        self.entries.push(noop.clone());
        self.match_index
            .insert(self.cfg.self_did.clone(), noop.index);
        self.next_index
            .insert(self.cfg.self_did.clone(), noop.index + 1);
        actions.push(RaftAction::PersistEntries {
            truncate_from: None,
            entries: vec![noop],
        });

        self.maybe_advance_commit(actions);
        self.broadcast_append_entries(None, actions);
    }

    /// Propose an opaque state-machine command on the leader.
    pub fn propose_command(&mut self, data: Vec<u8>) -> Result<(u64, Vec<RaftAction>), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader {
                leader: self.leader_did.clone(),
            });
        }
        let mut actions = Vec::new();
        let entry = RaftEntry {
            index: self.last_index() + 1,
            term: self.hard_state.current_term,
            payload: EntryPayload::Command { data },
        };
        let index = entry.index;
        self.entries.push(entry.clone());
        self.match_index.insert(self.cfg.self_did.clone(), index);
        self.next_index
            .insert(self.cfg.self_did.clone(), index + 1);
        actions.push(RaftAction::PersistEntries {
            truncate_from: None,
            entries: vec![entry],
        });
        self.maybe_advance_commit(&mut actions);
        self.broadcast_append_entries(None, &mut actions);
        Ok((index, actions))
    }

    /// Propose a single-server DID membership change (`AddLearner`, `PromoteVoter`, `RemoveMember`).
    pub fn propose_conf_change(
        &mut self,
        action: ConfChangeAction,
        target_did: String,
    ) -> Result<(u64, Vec<RaftAction>), ProposeError> {
        self.propose_conf_change_with_addr(action, target_did, None)
    }

    pub fn propose_conf_change_with_addr(
        &mut self,
        action: ConfChangeAction,
        target_did: String,
        target_addr: Option<String>,
    ) -> Result<(u64, Vec<RaftAction>), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader {
                leader: self.leader_did.clone(),
            });
        }
        let committed_in_term =
            self.term_at(self.commit_index) == Some(self.hard_state.current_term);
        let target_kind = self.conf.member_kind(&target_did);
        let sole = self.conf.is_sole_voter(&target_did);
        if !may_propose_conf_change(
            self.role,
            committed_in_term,
            self.has_pending_conf(),
            action,
            target_kind,
            sole,
        ) {
            let reason = if !committed_in_term {
                "leader must commit a current-term entry before reconfiguring".to_owned()
            } else if self.has_pending_conf() {
                "another configuration change is already uncommitted".to_owned()
            } else if sole && action == ConfChangeAction::RemoveMember {
                "cannot remove sole remaining voter".to_owned()
            } else {
                format!("invalid transition {action:?} for member in state {target_kind:?}")
            };
            return Err(ProposeError::InvalidConfChange { reason });
        }

        let mut actions = Vec::new();
        // Invalidate outstanding ReadIndex rounds on membership transition.
        for pending in std::mem::take(&mut self.pending_reads) {
            actions.push(RaftAction::ReadIndexFailed {
                request_id: pending.request_id,
                reason: "membership changed during read round".to_owned(),
            });
        }
        let next_conf = self.conf.apply_change(action, &target_did);
        let entry = RaftEntry {
            index: self.last_index() + 1,
            term: self.hard_state.current_term,
            payload: EntryPayload::ConfChange {
                action,
                target_did: target_did.clone(),
                target_addr,
                resulting_conf: next_conf.clone(),
            },
        };
        let index = entry.index;
        self.entries.push(entry.clone());
        self.conf = next_conf;
        self.last_conf_index = index;
        if matches!(action, ConfChangeAction::AddLearner) {
            let next_for_learner = self.last_index() + 1;
            self.next_index
                .entry(target_did.clone())
                .or_insert(next_for_learner);
            self.match_index.entry(target_did).or_insert(0);
        }
        self.match_index.insert(self.cfg.self_did.clone(), index);
        self.next_index
            .insert(self.cfg.self_did.clone(), index + 1);
        actions.push(RaftAction::PersistEntries {
            truncate_from: None,
            entries: vec![entry],
        });
        self.maybe_advance_commit(&mut actions);
        self.broadcast_append_entries(None, &mut actions);
        Ok((index, actions))
    }

    /// Initiate a linearizable `ReadIndex` confirmation round (Ongaro §6.4).
    pub fn request_read_index(&mut self, request_id: u64) -> Result<Vec<RaftAction>, ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader {
                leader: self.leader_did.clone(),
            });
        }
        let mut actions = Vec::new();
        let committed_in_term =
            self.term_at(self.commit_index) == Some(self.hard_state.current_term);
        if !committed_in_term {
            return Err(ProposeError::LeaderNotReady);
        }
        // Only fast-path single-voter ReadIndex if WE are that sole voter (never during self-removal!).
        let self_is_sole_voter =
            self.conf.voters.len() == 1 && self.conf.voters[0] == self.cfg.self_did;
        if may_serve_read_index(self.role, committed_in_term, self_is_sole_voter) {
            actions.push(RaftAction::ReadIndexReady {
                request_id,
                read_index: self.commit_index,
            });
            return Ok(actions);
        }

        let ctx = self.next_read_ctx;
        self.next_read_ctx += 1;
        let voters_snapshot: BTreeSet<String> = self.conf.voters.iter().cloned().collect();
        let mut acks = BTreeSet::new();
        if voters_snapshot.contains(&self.cfg.self_did) {
            acks.insert(self.cfg.self_did.clone());
        }
        self.pending_reads.push(PendingRead {
            request_id,
            ctx,
            read_index: self.commit_index,
            voters_snapshot,
            acks,
        });
        self.broadcast_append_entries(Some(ctx), &mut actions);
        Ok(actions)
    }

    /// Gracefully transfer leadership to another up-to-date voter via `TimeoutNow`.
    pub fn transfer_leader(&mut self, target_did: &str) -> Result<Vec<RaftAction>, ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader {
                leader: self.leader_did.clone(),
            });
        }
        if self.conf.member_kind(target_did) != MemberKind::Voter || target_did == self.cfg.self_did {
            return Err(ProposeError::UnknownTransferTarget {
                target_did: target_did.to_owned(),
            });
        }
        let mut actions = Vec::new();
        // First push any missing entries, then trigger immediate election if caught up.
        self.send_append_or_snapshot(target_did, None, &mut actions);
        if self.match_index(target_did) >= self.last_index() {
            actions.push(RaftAction::Send {
                to_did: target_did.to_owned(),
                msg: RaftMessage::TimeoutNow {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                },
            });
        }
        Ok(actions)
    }

    /// Build a snapshot at `snapshot_index` WITHOUT dropping in-memory log entries yet.
    /// Call [`Self::commit_compaction`] only after durable storage persistence succeeds.
    pub fn prepare_snapshot(
        &self,
        snapshot_index: u64,
        snapshot_bytes: Vec<u8>,
    ) -> Option<SnapshotData> {
        if snapshot_index <= self.snapshot_meta.index || snapshot_index > self.commit_index {
            return None;
        }
        let snap_term = self.term_at(snapshot_index)?;
        let mut snap_conf = self.snapshot_meta.conf.clone();
        for entry in &self.entries {
            if entry.index > snapshot_index {
                break;
            }
            if let EntryPayload::ConfChange { resulting_conf, .. } = &entry.payload {
                snap_conf = resulting_conf.clone();
            }
        }
        Some(SnapshotData {
            meta: SnapshotMeta {
                index: snapshot_index,
                term: snap_term,
                conf: snap_conf,
            },
            bytes: snapshot_bytes,
        })
    }

    /// Commit an already-persisted snapshot to in-memory state and drop compacted log entries.
    pub fn commit_compaction(&mut self, snap: SnapshotData) {
        if snap.meta.index <= self.snapshot_meta.index {
            return;
        }
        self.snapshot_meta = snap.meta.clone();
        self.entries.retain(|e| e.index > snap.meta.index);
        self.latest_snapshot = Some(snap);
    }

    /// Convenience helper (for pure simulations): prepare and immediately commit compaction.
    pub fn compact_log(
        &mut self,
        snapshot_index: u64,
        snapshot_bytes: Vec<u8>,
    ) -> Option<SnapshotData> {
        let snap = self.prepare_snapshot(snapshot_index, snapshot_bytes)?;
        self.commit_compaction(snap.clone());
        Some(snap)
    }

    /// Process an inbound Raft RPC message and return all resulting IO actions.
    pub fn step_message(&mut self, msg: RaftMessage) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        match msg {
            RaftMessage::PreVoteReq {
                term,
                candidate_did,
                last_log_index,
                last_log_term,
            } => self.handle_pre_vote_req(
                term,
                candidate_did,
                last_log_index,
                last_log_term,
                &mut actions,
            ),
            RaftMessage::PreVoteResp {
                term,
                from_did,
                granted,
            } => self.handle_pre_vote_resp(term, from_did, granted, &mut actions),
            RaftMessage::RequestVoteReq {
                term,
                candidate_did,
                last_log_index,
                last_log_term,
            } => self.handle_request_vote_req(
                term,
                candidate_did,
                last_log_index,
                last_log_term,
                &mut actions,
            ),
            RaftMessage::RequestVoteResp {
                term,
                from_did,
                granted,
            } => self.handle_request_vote_resp(term, from_did, granted, &mut actions),
            RaftMessage::AppendEntriesReq {
                term,
                leader_did,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_ctx,
            } => self.handle_append_entries_req(
                term,
                leader_did,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_ctx,
                &mut actions,
            ),
            RaftMessage::AppendEntriesResp {
                term,
                from_did,
                success,
                match_index,
                conflict_index,
                conflict_term,
                read_ctx,
            } => self.handle_append_entries_resp(
                term,
                from_did,
                success,
                match_index,
                conflict_index,
                conflict_term,
                read_ctx,
                &mut actions,
            ),
            RaftMessage::InstallSnapshotReq {
                term,
                leader_did,
                snapshot,
            } => self.handle_install_snapshot_req(term, leader_did, snapshot, &mut actions),
            RaftMessage::InstallSnapshotResp {
                term,
                from_did,
                last_included_index,
            } => self.handle_install_snapshot_resp(term, from_did, last_included_index, &mut actions),
            RaftMessage::TimeoutNow { term, from_did } => {
                // Accept TimeoutNow ONLY from our recognized current-term leader (or a current voter in our term).
                let from_recognized_leader = self.leader_did.as_deref() == Some(from_did.as_str());
                if term == self.hard_state.current_term
                    && from_recognized_leader
                    && self.conf.member_kind(&self.cfg.self_did) == MemberKind::Voter
                {
                    self.start_election(&mut actions);
                }
            }
        }
        actions
    }

    fn handle_pre_vote_req(
        &mut self,
        term: u64,
        candidate_did: String,
        last_log_index: u64,
        last_log_term: u64,
        actions: &mut Vec<RaftAction>,
    ) {
        let t_cmp = cmp_nat(term, self.hard_state.current_term);
        let l_cmp = compare_log(
            last_log_term,
            last_log_index,
            self.last_term(),
            self.last_index(),
        );
        let v_state = self.vote_state_for(&candidate_did);
        let verdict = vote_decision(t_cmp, v_state, l_cmp, true, self.leader_fresh);
        let granted = verdict == VoteGrant::GrantPreVote;
        actions.push(RaftAction::Send {
            to_did: candidate_did,
            msg: RaftMessage::PreVoteResp {
                term,
                from_did: self.cfg.self_did.clone(),
                granted,
            },
        });
    }

    fn handle_pre_vote_resp(
        &mut self,
        term: u64,
        from_did: String,
        granted: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        if self.role != Role::PreCandidate || term != self.hard_state.current_term + 1 {
            return;
        }
        if granted && self.conf.member_kind(&from_did) == MemberKind::Voter {
            self.pre_votes_granted.insert(from_did);
            if is_quorum(self.pre_votes_granted.len(), self.conf.voters.len()) {
                self.start_election(actions);
            }
        }
    }

    fn handle_request_vote_req(
        &mut self,
        term: u64,
        candidate_did: String,
        last_log_index: u64,
        last_log_term: u64,
        actions: &mut Vec<RaftAction>,
    ) {
        let t_cmp = cmp_nat(term, self.hard_state.current_term);
        let v_state = self.vote_state_for(&candidate_did);
        let l_cmp = compare_log(
            last_log_term,
            last_log_index,
            self.last_term(),
            self.last_index(),
        );
        let verdict = vote_decision(t_cmp, v_state, l_cmp, false, false);
        let granted = match verdict {
            VoteGrant::GrantAndStepDown => {
                self.step_down(term, Some(candidate_did.clone()), None, actions);
                self.leader_fresh = false;
                true
            }
            VoteGrant::StepDownReject => {
                self.step_down(term, None, None, actions);
                self.leader_fresh = false;
                false
            }
            VoteGrant::Grant => {
                if self.hard_state.voted_for.as_deref() != Some(candidate_did.as_str()) {
                    self.hard_state.voted_for = Some(candidate_did.clone());
                    actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                }
                self.election_elapsed = 0;
                true
            }
            VoteGrant::Reject | VoteGrant::GrantPreVote => false,
        };
        actions.push(RaftAction::Send {
            to_did: candidate_did,
            msg: RaftMessage::RequestVoteResp {
                term: self.hard_state.current_term,
                from_did: self.cfg.self_did.clone(),
                granted,
            },
        });
    }

    fn handle_request_vote_resp(
        &mut self,
        term: u64,
        from_did: String,
        granted: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        match term_action(cmp_nat(term, self.hard_state.current_term), self.role) {
            TermAction::StepDown => {
                self.step_down(term, None, None, actions);
                self.leader_fresh = false;
            }
            TermAction::KeepRole => {
                if self.role == Role::Candidate
                    && granted
                    && self.conf.member_kind(&from_did) == MemberKind::Voter
                {
                    self.votes_granted.insert(from_did);
                    if is_quorum(self.votes_granted.len(), self.conf.voters.len()) {
                        self.become_leader(actions);
                    }
                }
            }
            TermAction::RejectStale => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries_req(
        &mut self,
        term: u64,
        leader_did: String,
        prev_log_index: u64,
        prev_log_term: u64,
        incoming: Vec<RaftEntry>,
        leader_commit: u64,
        read_ctx: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) {
        let t_cmp = cmp_nat(term, self.hard_state.current_term);
        // Exact Lean `LogState.prevLogMatches` parity: reject prev_log_index below snapshot_index
        // so leader advances next_index cleanly above snapshot boundary.
        let prev_matches = if prev_log_index == 0 {
            prev_log_term == 0
        } else {
            self.term_at(prev_log_index) == Some(prev_log_term)
        };
        let verdict = append_decision(t_cmp, self.role, prev_matches);

        match verdict {
            AppendVerdict::RejectStale => {
                actions.push(RaftAction::Send {
                    to_did: leader_did,
                    msg: RaftMessage::AppendEntriesResp {
                        term: self.hard_state.current_term,
                        from_did: self.cfg.self_did.clone(),
                        success: false,
                        match_index: 0,
                        conflict_index: None,
                        conflict_term: None,
                        read_ctx,
                    },
                });
            }
            AppendVerdict::Accept | AppendVerdict::AcceptAndStepDown => {
                if term > self.hard_state.current_term {
                    self.step_down(term, None, Some(leader_did.clone()), actions);
                } else if verdict == AppendVerdict::AcceptAndStepDown {
                    let vf = self.hard_state.voted_for.clone();
                    self.step_down(self.hard_state.current_term, vf, Some(leader_did.clone()), actions);
                } else {
                    self.election_elapsed = 0;
                    self.set_leader(Some(leader_did.clone()), actions);
                }
                self.leader_fresh = true;

                let mut truncate_from = None;
                let mut to_persist = Vec::new();
                for (pos, inc) in incoming.iter().enumerate() {
                    if inc.index <= self.snapshot_meta.index {
                        continue;
                    }
                    if let Some(existing) = self.entries.iter().find(|e| e.index == inc.index) {
                        if existing.term == inc.term {
                            continue;
                        }
                        if inc.index <= self.commit_index {
                            // Never truncate committed prefix.
                            break;
                        }
                        truncate_from = Some(inc.index);
                    }
                    self.entries.retain(|e| e.index < inc.index);
                    let tail = incoming[pos..].to_vec();
                    self.entries.extend(tail.clone());
                    to_persist = tail;
                    break;
                }
                if truncate_from.is_some() || !to_persist.is_empty() {
                    self.recompute_conf();
                    actions.push(RaftAction::PersistEntries {
                        truncate_from,
                        entries: to_persist,
                    });
                }

                let match_idx = incoming
                    .last()
                    .map_or(prev_log_index, |e| e.index)
                    .max(self.snapshot_meta.index);

                // Ongaro Fig. 2 rule 5: cap follower commit at min(leaderCommit, index of last NEW entry).
                let new_commit = leader_commit.min(match_idx);
                if new_commit > self.commit_index {
                    self.commit_index = new_commit;
                    actions.push(RaftAction::CommitUpTo(new_commit));
                }

                actions.push(RaftAction::Send {
                    to_did: leader_did,
                    msg: RaftMessage::AppendEntriesResp {
                        term: self.hard_state.current_term,
                        from_did: self.cfg.self_did.clone(),
                        success: true,
                        match_index: match_idx,
                        conflict_index: None,
                        conflict_term: None,
                        read_ctx,
                    },
                });
            }
            AppendVerdict::Conflict | AppendVerdict::ConflictAndStepDown => {
                if term > self.hard_state.current_term {
                    self.step_down(term, None, Some(leader_did.clone()), actions);
                } else if verdict == AppendVerdict::ConflictAndStepDown {
                    let vf = self.hard_state.voted_for.clone();
                    self.step_down(self.hard_state.current_term, vf, Some(leader_did.clone()), actions);
                } else {
                    self.election_elapsed = 0;
                    self.set_leader(Some(leader_did.clone()), actions);
                }
                self.leader_fresh = true;

                let (conflict_index, conflict_term) = if prev_log_index > self.last_index() {
                    (Some(self.last_index() + 1), None)
                } else if let Some(ct) = self.term_at(prev_log_index) {
                    let first_of_term = self
                        .entries
                        .iter()
                        .find(|e| e.term == ct)
                        .map_or(self.snapshot_meta.index + 1, |e| e.index);
                    (Some(first_of_term), Some(ct))
                } else {
                    (Some(self.snapshot_meta.index + 1), None)
                };

                actions.push(RaftAction::Send {
                    to_did: leader_did,
                    msg: RaftMessage::AppendEntriesResp {
                        term: self.hard_state.current_term,
                        from_did: self.cfg.self_did.clone(),
                        success: false,
                        match_index: 0,
                        conflict_index,
                        conflict_term,
                        read_ctx,
                    },
                });
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries_resp(
        &mut self,
        term: u64,
        from_did: String,
        success: bool,
        match_index: u64,
        conflict_index: Option<u64>,
        conflict_term: Option<u64>,
        read_ctx: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) {
        match term_action(cmp_nat(term, self.hard_state.current_term), self.role) {
            TermAction::StepDown => {
                self.step_down(term, None, None, actions);
                self.leader_fresh = false;
                return;
            }
            TermAction::RejectStale => return,
            TermAction::KeepRole => {}
        }
        if self.role != Role::Leader {
            return;
        }
        // Any same-term response from a voter proves liveness for CheckQuorum & ReadIndex!
        if self.conf.member_kind(&from_did) == MemberKind::Voter {
            self.quorum_acked.insert(from_did.clone());
        }

        if success {
            let prev_match = self.match_index.get(&from_did).copied().unwrap_or(0);
            let new_match = match_index.max(prev_match);
            self.match_index.insert(from_did.clone(), new_match);
            self.next_index.insert(from_did.clone(), new_match + 1);
            self.maybe_advance_commit(actions);
        } else {
            let current_next = self.next_index.get(&from_did).copied().unwrap_or(1);
            let new_next = match (conflict_term, conflict_index) {
                (Some(ct), Some(ci)) => {
                    if let Some(last_with_ct) = self.entries.iter().rev().find(|e| e.term == ct) {
                        last_with_ct.index + 1
                    } else {
                        ci.max(1)
                    }
                }
                (_, Some(ci)) => ci.max(1),
                _ => current_next.saturating_sub(1).max(1),
            };
            self.next_index.insert(from_did.clone(), new_next);
            let max_ctx = self.pending_reads.iter().map(|r| r.ctx).max();
            self.send_append_or_snapshot(&from_did, max_ctx, actions);
        }

        // Confirm pending linearizable ReadIndex rounds when response ctx >= round ctx
        // and the responder belonged to that round's voter snapshot.
        if let Some(resp_ctx) = read_ctx {
            let committed_in_term =
                self.term_at(self.commit_index) == Some(self.hard_state.current_term);
            let mut still_pending = Vec::new();
            for mut pending in std::mem::take(&mut self.pending_reads) {
                if resp_ctx >= pending.ctx && pending.voters_snapshot.contains(&from_did) {
                    pending.acks.insert(from_did.clone());
                }
                let has_quorum = is_quorum(pending.acks.len(), pending.voters_snapshot.len());
                if may_serve_read_index(self.role, committed_in_term, has_quorum) {
                    actions.push(RaftAction::ReadIndexReady {
                        request_id: pending.request_id,
                        read_index: pending.read_index,
                    });
                } else {
                    still_pending.push(pending);
                }
            }
            self.pending_reads = still_pending;
        }
    }

    fn handle_install_snapshot_req(
        &mut self,
        term: u64,
        leader_did: String,
        snapshot: SnapshotData,
        actions: &mut Vec<RaftAction>,
    ) {
        if term < self.hard_state.current_term {
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    last_included_index: self.snapshot_meta.index,
                },
            });
            return;
        }
        if term > self.hard_state.current_term || self.role != Role::Follower {
            let vf = if term > self.hard_state.current_term {
                None
            } else {
                self.hard_state.voted_for.clone()
            };
            self.step_down(term, vf, Some(leader_did.clone()), actions);
        } else {
            self.election_elapsed = 0;
            self.set_leader(Some(leader_did.clone()), actions);
        }
        self.leader_fresh = true;

        // Never install a delayed snapshot at or below commit_index (would roll back applied state).
        if snapshot.meta.index > self.commit_index && snapshot.meta.index > self.snapshot_meta.index
        {
            let log_view = self.log_state_view();
            let installed = log_view.install_snapshot(snapshot.meta.index, snapshot.meta.term);
            let keep_from: BTreeSet<u64> = installed.entries.iter().map(|e| e.index).collect();
            let clear_all_entries = keep_from.is_empty();
            self.entries.retain(|e| keep_from.contains(&e.index));
            self.snapshot_meta = snapshot.meta.clone();
            self.latest_snapshot = Some(snapshot.clone());
            self.recompute_conf();
            actions.push(RaftAction::PersistSnapshot {
                snapshot: snapshot.clone(),
                clear_all_entries,
            });
            self.commit_index = self.snapshot_meta.index;
            actions.push(RaftAction::CommitUpTo(self.commit_index));
        }

        actions.push(RaftAction::Send {
            to_did: leader_did,
            msg: RaftMessage::InstallSnapshotResp {
                term: self.hard_state.current_term,
                from_did: self.cfg.self_did.clone(),
                last_included_index: self.snapshot_meta.index.max(self.commit_index),
            },
        });
    }

    fn handle_install_snapshot_resp(
        &mut self,
        term: u64,
        from_did: String,
        last_included_index: u64,
        actions: &mut Vec<RaftAction>,
    ) {
        if term > self.hard_state.current_term {
            self.step_down(term, None, None, actions);
            self.leader_fresh = false;
            return;
        }
        if self.role != Role::Leader || term < self.hard_state.current_term {
            return;
        }
        let prev = self.match_index.get(&from_did).copied().unwrap_or(0);
        let new_match = last_included_index.max(prev);
        self.match_index.insert(from_did.clone(), new_match);
        let next = new_match + 1;
        self.next_index.insert(from_did.clone(), next);
        if self.conf.member_kind(&from_did) == MemberKind::Voter {
            self.quorum_acked.insert(from_did.clone());
        }
        self.maybe_advance_commit(actions);
        if next <= self.last_index() {
            let max_ctx = self.pending_reads.iter().map(|r| r.ctx).max();
            self.send_append_or_snapshot(&from_did, max_ctx, actions);
        }
    }

    fn maybe_advance_commit(&mut self, actions: &mut Vec<RaftAction>) {
        if self.role != Role::Leader {
            return;
        }
        let voter_matches: Vec<u64> = self
            .conf
            .voters
            .iter()
            .map(|v| self.match_index.get(v).copied().unwrap_or(0))
            .collect();
        let new_commit = compute_commit_index(
            self.hard_state.current_term,
            self.commit_index,
            &self.log_state_view(),
            &voter_matches,
        );
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            actions.push(RaftAction::CommitUpTo(new_commit));
            // Step down ONLY after the leader's own removal ConfChange entry itself has committed
            // (`commit_index >= last_conf_index`), never on an earlier commit advance!
            if self.commit_index >= self.last_conf_index
                && self.conf.member_kind(&self.cfg.self_did) != MemberKind::Voter
            {
                let term = self.hard_state.current_term;
                let vf = self.hard_state.voted_for.clone();
                self.step_down(term, vf, None, actions);
            }
        }
    }

    fn broadcast_append_entries(&mut self, read_ctx: Option<u64>, actions: &mut Vec<RaftAction>) {
        let peers: Vec<String> = self
            .conf
            .all_peers()
            .filter(|p| *p != self.cfg.self_did)
            .map(str::to_owned)
            .collect();
        for peer in peers {
            self.send_append_or_snapshot(&peer, read_ctx, actions);
        }
    }

    fn send_append_or_snapshot(
        &mut self,
        peer: &str,
        read_ctx: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) {
        let next_idx = self
            .next_index
            .get(peer)
            .copied()
            .unwrap_or_else(|| self.last_index() + 1);
        if next_idx <= self.snapshot_meta.index {
            if let Some(snapshot) = self.latest_snapshot.clone() {
                actions.push(RaftAction::Send {
                    to_did: peer.to_owned(),
                    msg: RaftMessage::InstallSnapshotReq {
                        term: self.hard_state.current_term,
                        leader_did: self.cfg.self_did.clone(),
                        snapshot,
                    },
                });
                return;
            }
        }
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
        let entries: Vec<RaftEntry> = self
            .entries
            .iter()
            .filter(|e| e.index >= next_idx)
            .cloned()
            .collect();
        actions.push(RaftAction::Send {
            to_did: peer.to_owned(),
            msg: RaftMessage::AppendEntriesReq {
                term: self.hard_state.current_term,
                leader_did: self.cfg.self_did.clone(),
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                read_ctx,
            },
        });
    }

    fn vote_state_for(&self, candidate_did: &str) -> VoteState {
        match self.hard_state.voted_for.as_deref() {
            None => VoteState::None,
            Some(v) if v == candidate_did => VoteState::SameCandidate,
            Some(_) => VoteState::OtherCandidate,
        }
    }
}
