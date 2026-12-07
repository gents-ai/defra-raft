use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::decisions::{
    append_decision, may_propose_conf_change, may_serve_read_index, term_action, vote_decision,
    AppendVerdict, ConfChangeAction, MemberKind, Role, TermAction, VoteGrant, VoteState,
};
use crate::log::{cmp_nat, compare_log, compute_commit_index, is_quorum, ConfState, LogEntry, LogState};

pub const MAX_COMMAND_BYTES: usize = 256 * 1024;
pub const DEFAULT_MAX_ENTRIES_PER_APPEND: usize = 64;
pub const DEFAULT_MAX_APPEND_BYTES: usize = 12 * 1024;
pub const DEFAULT_SNAPSHOT_CHUNK_BYTES: usize = 32 * 1024;
/// Upper bound on a single snapshot chunk so its JSON-encoded wire frame stays well
/// below the transport's 2 MiB bulk frame ceiling.
pub const MAX_SNAPSHOT_CHUNK_BYTES: usize = 128 * 1024;
pub const MAX_SNAPSHOT_REASSEMBLY_BYTES: u64 = 128 * 1024 * 1024;

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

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
        meta: SnapshotMeta,
        offset: u64,
        total_bytes: u64,
        sha256: String,
        data: Vec<u8>,
        done: bool,
    },
    InstallSnapshotResp {
        term: u64,
        from_did: String,
        snap_index: u64,
        next_offset: u64,
        done: bool,
        rejected: bool,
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
    #[error("command size {size} exceeds max {max} bytes")]
    EntryTooLarge { size: usize, max: usize },
    #[error("proposal outcome is unknown (appended at index {index} term {term} before step-down); retry with the same request_id")]
    OutcomeUnknown { index: u64, term: u64 },
}

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub self_did: String,
    pub election_timeout_ticks: u64,
    pub heartbeat_interval_ticks: u64,
    pub pre_vote: bool,
    pub max_entries_per_append: usize,
    pub max_append_bytes: usize,
    pub snapshot_chunk_bytes: usize,
}

impl RaftConfig {
    pub fn new(self_did: impl Into<String>) -> Self {
        Self {
            self_did: self_did.into(),
            election_timeout_ticks: 10,
            heartbeat_interval_ticks: 3,
            pre_vote: true,
            max_entries_per_append: DEFAULT_MAX_ENTRIES_PER_APPEND,
            max_append_bytes: DEFAULT_MAX_APPEND_BYTES,
            snapshot_chunk_bytes: DEFAULT_SNAPSHOT_CHUNK_BYTES,
        }
    }
}

#[derive(Debug, Clone)]
struct SnapTransfer {
    snap_index: u64,
    next_offset: u64,
    /// Remaining leader ticks before re-sending the current chunk on timeout/rejection backoff.
    wait_ticks: u64,
}

#[derive(Debug, Clone)]
struct IncomingSnapshot {
    meta: SnapshotMeta,
    total_bytes: u64,
    sha256: String,
    buf: Vec<u8>,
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
    snap_progress: BTreeMap<String, SnapTransfer>,
    lead_transferee: Option<String>,
    check_quorum_elapsed: u64,
    quorum_acked: BTreeSet<String>,
    pending_reads: Vec<PendingRead>,
    next_read_ctx: u64,

    // Cached snapshot bytes + sha256 for chunked streaming, and follower reassembly buffer
    latest_snapshot: Option<SnapshotData>,
    latest_snapshot_sha256: Option<String>,
    incoming_snap: Option<IncomingSnapshot>,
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
        let latest_snapshot_sha256 = snapshot.as_ref().map(|s| sha256_hex(&s.bytes));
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
            snap_progress: BTreeMap::new(),
            lead_transferee: None,
            check_quorum_elapsed: 0,
            quorum_acked: BTreeSet::new(),
            pending_reads: Vec::new(),
            next_read_ctx: 1,
            latest_snapshot: snapshot,
            latest_snapshot_sha256,
            incoming_snap: None,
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

    pub fn has_inflight_snapshot_transfers(&self) -> bool {
        !self.snap_progress.is_empty()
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
        self.snap_progress.clear();
        self.lead_transferee = None;
        if new_leader.is_none() {
            self.leader_fresh = false;
        }
        if term_changed {
            self.incoming_snap = None;
        }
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
                for st in self.snap_progress.values_mut() {
                    st.wait_ticks = st.wait_ticks.saturating_sub(1);
                }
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
                    if self.cfg.pre_vote {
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
        self.snap_progress.clear();
        self.lead_transferee = None;
        self.incoming_snap = None;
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
        if data.len() > MAX_COMMAND_BYTES {
            return Err(ProposeError::EntryTooLarge {
                size: data.len(),
                max: MAX_COMMAND_BYTES,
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
        } else if matches!(action, ConfChangeAction::RemoveMember) {
            self.snap_progress.remove(&target_did);
            self.next_index.remove(&target_did);
            self.match_index.remove(&target_did);
            if self.lead_transferee.as_deref() == Some(target_did.as_str()) {
                self.lead_transferee = None;
            }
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
        let self_is_sole_voter = self.conf.is_sole_voter(&self.cfg.self_did);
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
        self.lead_transferee = Some(target_did.to_owned());
        // First push any missing entries, then trigger immediate election if caught up.
        // If target is lagging, `handle_append_entries_resp` / `handle_install_snapshot_resp`
        // automatically emits `TimeoutNow` as soon as `match_index(target) >= last_index()`.
        if self.match_index(target_did) >= self.last_index() {
            actions.push(RaftAction::Send {
                to_did: target_did.to_owned(),
                msg: RaftMessage::TimeoutNow {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                },
            });
        } else {
            self.send_append_or_snapshot(target_did, None, &mut actions);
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
        if snapshot_index <= self.snapshot_meta.index
            || snapshot_index > self.commit_index
            || snapshot_bytes.len() as u64 > MAX_SNAPSHOT_REASSEMBLY_BYTES
        {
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
        self.latest_snapshot_sha256 = Some(sha256_hex(&snap.bytes));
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
        self.step_message_with_validator(msg, |_| true)
    }

    /// Process an inbound Raft RPC message, running `validate_snapshot` on any fully
    /// reassembled & SHA-256 verified snapshot BEFORE mutating local snapshot/log state.
    /// If `validate_snapshot` returns `false`, the snapshot is rejected cleanly without
    /// altering or halting the follower.
    pub fn step_message_with_validator<F>(
        &mut self,
        msg: RaftMessage,
        validate_snapshot: F,
    ) -> Vec<RaftAction>
    where
        F: FnOnce(&SnapshotData) -> bool,
    {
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
                meta,
                offset,
                total_bytes,
                sha256,
                data,
                done,
            } => self.handle_install_snapshot_req(
                term,
                leader_did,
                meta,
                offset,
                total_bytes,
                sha256,
                data,
                done,
                validate_snapshot,
                &mut actions,
            ),
            RaftMessage::InstallSnapshotResp {
                term,
                from_did,
                snap_index,
                next_offset,
                done,
                rejected,
            } => self.handle_install_snapshot_resp(
                term,
                from_did,
                snap_index,
                next_offset,
                done,
                rejected,
                &mut actions,
            ),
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
        let is_voter = self.conf.voters.is_empty()
            || self.conf.member_kind(&candidate_did) == MemberKind::Voter;
        let t_cmp = cmp_nat(term, self.hard_state.current_term);
        let l_cmp = compare_log(
            last_log_term,
            last_log_index,
            self.last_term(),
            self.last_index(),
        );
        let v_state = self.vote_state_for(&candidate_did);
        let verdict = vote_decision(t_cmp, v_state, l_cmp, true, self.leader_fresh);
        let granted = is_voter && verdict == VoteGrant::GrantPreVote;
        // Echo receiver's higher current_term on rejection so a fresher-log candidate
        // behind in term can learn the higher term and break PreVote stalemates (Ongaro §9.6).
        let resp_term = if granted {
            term
        } else {
            self.hard_state.current_term.max(term)
        };
        actions.push(RaftAction::Send {
            to_did: candidate_did,
            msg: RaftMessage::PreVoteResp {
                term: resp_term,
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
        if self.role != Role::PreCandidate {
            return;
        }
        if !granted
            && term > self.hard_state.current_term + 1
            && self.conf.member_kind(&from_did) == MemberKind::Voter
        {
            // Learn higher term from a peer voter to break PreVote livelock on next timeout.
            self.step_down(term, None, None, actions);
            return;
        }
        if term != self.hard_state.current_term + 1 {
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
        // Non-voters (learners / removed nodes) cannot trigger elections or depose leaders.
        if !self.conf.voters.is_empty()
            && self.conf.member_kind(&candidate_did) != MemberKind::Voter
        {
            actions.push(RaftAction::Send {
                to_did: candidate_did,
                msg: RaftMessage::RequestVoteResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    granted: false,
                },
            });
            return;
        }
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
        // Delegate directly to Lean-conformed `LogState::prev_log_matches`.
        let prev_matches = self
            .log_state_view()
            .prev_log_matches(prev_log_index, prev_log_term);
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
                let mut committed_conflict = false;
                for (pos, inc) in incoming.iter().enumerate() {
                    if inc.index <= self.snapshot_meta.index {
                        continue;
                    }
                    if let Some(existing) = self.entries.iter().find(|e| e.index == inc.index) {
                        if existing.term == inc.term {
                            continue;
                        }
                        if inc.index <= self.commit_index {
                            // Never truncate committed prefix AND never falsely report success!
                            committed_conflict = true;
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
                if committed_conflict {
                    actions.push(RaftAction::Send {
                        to_did: leader_did,
                        msg: RaftMessage::AppendEntriesResp {
                            term: self.hard_state.current_term,
                            from_did: self.cfg.self_did.clone(),
                            success: false,
                            match_index: 0,
                            conflict_index: Some(self.commit_index + 1),
                            conflict_term: None,
                            read_ctx,
                        },
                    });
                    return;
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
            let clamped_match = match_index.min(self.last_index());
            let new_match = clamped_match.max(prev_match);
            self.match_index.insert(from_did.clone(), new_match);
            self.next_index
                .insert(from_did.clone(), new_match.saturating_add(1));
            self.maybe_advance_commit(actions);
            if self.role != Role::Leader {
                return;
            }
            if self.lead_transferee.as_deref() == Some(from_did.as_str())
                && new_match >= self.last_index()
            {
                actions.push(RaftAction::Send {
                    to_did: from_did.clone(),
                    msg: RaftMessage::TimeoutNow {
                        term: self.hard_state.current_term,
                        from_did: self.cfg.self_did.clone(),
                    },
                });
            } else if new_match > prev_match && new_match < self.last_index() {
                let max_ctx = self.pending_reads.iter().map(|r| r.ctx).max();
                self.send_append_or_snapshot(&from_did, max_ctx, actions);
            }
        } else {
            let prev_match = self.match_index.get(&from_did).copied().unwrap_or(0);
            let current_next = self.next_index.get(&from_did).copied().unwrap_or(1);
            let raw_next = match (conflict_term, conflict_index) {
                (Some(ct), Some(ci)) => {
                    if let Some(last_with_ct) = self.entries.iter().rev().find(|e| e.term == ct) {
                        last_with_ct.index.saturating_add(1)
                    } else {
                        ci.max(1)
                    }
                }
                (_, Some(ci)) => ci.max(1),
                _ => current_next.saturating_sub(1).max(1),
            };
            // Stale out-of-order rejection must never regress next_index below match_index + 1.
            let new_next = raw_next.max(prev_match.saturating_add(1));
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

    #[allow(clippy::too_many_arguments)]
    fn handle_install_snapshot_req<F>(
        &mut self,
        term: u64,
        leader_did: String,
        meta: SnapshotMeta,
        offset: u64,
        total_bytes: u64,
        sha256: String,
        data: Vec<u8>,
        done: bool,
        validate_snapshot: F,
        actions: &mut Vec<RaftAction>,
    ) where
        F: FnOnce(&SnapshotData) -> bool,
    {
        if term < self.hard_state.current_term {
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: self.snapshot_meta.index,
                    next_offset: 0,
                    done: false,
                    rejected: true,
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

        // Already at or past this snapshot: tell leader we are done so it advances next_index.
        if meta.index <= self.commit_index || meta.index <= self.snapshot_meta.index {
            self.incoming_snap = None;
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: self.snapshot_meta.index.max(self.commit_index),
                    next_offset: total_bytes,
                    done: true,
                    rejected: false,
                },
            });
            return;
        }

        // Guard against oversized or out-of-bounds chunk metadata.
        if total_bytes > MAX_SNAPSHOT_REASSEMBLY_BYTES
            || offset.saturating_add(data.len() as u64) > total_bytes
        {
            self.incoming_snap = None;
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: meta.index,
                    next_offset: 0,
                    done: false,
                    rejected: true,
                },
            });
            return;
        }

        if offset == 0 {
            let already_matches = self.incoming_snap.as_ref().is_some_and(|inc| {
                inc.meta.index == meta.index
                    && inc.meta.term == meta.term
                    && inc.total_bytes == total_bytes
                    && inc.sha256 == sha256
            });
            if !already_matches {
                self.incoming_snap = Some(IncomingSnapshot {
                    meta: meta.clone(),
                    total_bytes,
                    sha256: sha256.clone(),
                    buf: Vec::with_capacity((total_bytes as usize).min(256 * 1024)),
                });
            }
        }

        let Some(inc) = self.incoming_snap.as_mut() else {
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: meta.index,
                    next_offset: 0,
                    done: false,
                    rejected: true,
                },
            });
            return;
        };

        if inc.meta.index != meta.index
            || inc.meta.term != meta.term
            || inc.total_bytes != total_bytes
            || inc.sha256 != sha256
        {
            // Different snapshot transfer superseded the in-flight one; ask leader to restart at 0.
            self.incoming_snap = None;
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: meta.index,
                    next_offset: 0,
                    done: false,
                    rejected: true,
                },
            });
            return;
        }

        let current_len = inc.buf.len() as u64;
        if offset < current_len {
            // Duplicate chunk already received; tell leader our current offset.
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: meta.index,
                    next_offset: current_len,
                    done: false,
                    rejected: false,
                },
            });
            return;
        }
        if offset > current_len {
            // Gap: request resend starting at current_len.
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: meta.index,
                    next_offset: current_len,
                    done: false,
                    rejected: true,
                },
            });
            return;
        }

        inc.buf.extend_from_slice(&data);
        let next_offset = inc.buf.len() as u64;
        if !done {
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: meta.index,
                    next_offset,
                    done: false,
                    rejected: false,
                },
            });
            return;
        }

        // Final chunk arrived: verify exact total_bytes AND SHA-256 checksum before installing!
        let finished = self.incoming_snap.take().expect("incoming_snap just updated");
        if finished.buf.len() as u64 != finished.total_bytes
            || sha256_hex(&finished.buf) != finished.sha256
        {
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: finished.meta.index,
                    next_offset: 0,
                    done: false,
                    rejected: true,
                },
            });
            return;
        }

        let snapshot = SnapshotData {
            meta: finished.meta,
            bytes: finished.buf,
        };
        if !validate_snapshot(&snapshot) {
            actions.push(RaftAction::Send {
                to_did: leader_did,
                msg: RaftMessage::InstallSnapshotResp {
                    term: self.hard_state.current_term,
                    from_did: self.cfg.self_did.clone(),
                    snap_index: snapshot.meta.index,
                    next_offset: 0,
                    done: false,
                    rejected: true,
                },
            });
            return;
        }
        let log_view = self.log_state_view();
        let installed = log_view.install_snapshot(snapshot.meta.index, snapshot.meta.term);
        let keep_from: BTreeSet<u64> = installed.entries.iter().map(|e| e.index).collect();
        let clear_all_entries = keep_from.is_empty();
        self.entries.retain(|e| keep_from.contains(&e.index));
        self.snapshot_meta = snapshot.meta.clone();
        self.latest_snapshot_sha256 = Some(finished.sha256);
        self.latest_snapshot = Some(snapshot.clone());
        self.recompute_conf();
        actions.push(RaftAction::PersistSnapshot {
            snapshot,
            clear_all_entries,
        });
        self.commit_index = self.snapshot_meta.index;
        actions.push(RaftAction::CommitUpTo(self.commit_index));

        actions.push(RaftAction::Send {
            to_did: leader_did,
            msg: RaftMessage::InstallSnapshotResp {
                term: self.hard_state.current_term,
                from_did: self.cfg.self_did.clone(),
                snap_index: self.snapshot_meta.index.max(self.commit_index),
                next_offset: finished.total_bytes,
                done: true,
                rejected: false,
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_install_snapshot_resp(
        &mut self,
        term: u64,
        from_did: String,
        snap_index: u64,
        next_offset: u64,
        done: bool,
        rejected: bool,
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
        if self.conf.member_kind(&from_did) == MemberKind::Voter {
            self.quorum_acked.insert(from_did.clone());
        }

        if done && !rejected {
            self.snap_progress.remove(&from_did);
            let prev = self.match_index.get(&from_did).copied().unwrap_or(0);
            let clamped = snap_index.min(self.last_index());
            let new_match = clamped.max(prev);
            self.match_index.insert(from_did.clone(), new_match);
            let next = new_match.saturating_add(1);
            self.next_index.insert(from_did.clone(), next);
            self.maybe_advance_commit(actions);
            if self.role != Role::Leader {
                return;
            }
            if self.lead_transferee.as_deref() == Some(from_did.as_str())
                && new_match >= self.last_index()
            {
                actions.push(RaftAction::Send {
                    to_did: from_did.clone(),
                    msg: RaftMessage::TimeoutNow {
                        term: self.hard_state.current_term,
                        from_did: self.cfg.self_did.clone(),
                    },
                });
            } else if next <= self.last_index() {
                let max_ctx = self.pending_reads.iter().map(|r| r.ctx).max();
                self.send_append_or_snapshot(&from_did, max_ctx, actions);
            }
            return;
        }

        // Ignore stale chunk responses once the peer has already moved past our snapshot.
        let peer_next = self.next_index.get(&from_did).copied().unwrap_or(0);
        if peer_next > self.snapshot_meta.index
            || self.conf.member_kind(&from_did) == MemberKind::Absent
        {
            self.snap_progress.remove(&from_did);
            return;
        }

        // Continue chunked transfer (with backoff on rejection so bad transfers never spin).
        if let Some(snap) = &self.latest_snapshot {
            if snap.meta.index == snap_index {
                let clamped = next_offset.min(snap.bytes.len() as u64);
                let wait_ticks = if rejected { 4 } else { 0 };
                self.snap_progress.insert(
                    from_did.clone(),
                    SnapTransfer {
                        snap_index,
                        next_offset: clamped,
                        wait_ticks,
                    },
                );
            } else {
                self.snap_progress.remove(&from_did);
            }
            if !rejected {
                let max_ctx = self.pending_reads.iter().map(|r| r.ctx).max();
                self.send_append_or_snapshot(&from_did, max_ctx, actions);
            }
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
            if let Some(snapshot) = self.latest_snapshot.as_ref() {
                let total_bytes = snapshot.bytes.len() as u64;
                if let Some(st) = self.snap_progress.get(peer) {
                    if st.snap_index == snapshot.meta.index && st.wait_ticks > 0 {
                        // A chunk is already in flight or backing off after rejection.
                        return;
                    }
                }
                let offset = match self.snap_progress.get(peer) {
                    Some(st) if st.snap_index == snapshot.meta.index && st.next_offset <= total_bytes => {
                        st.next_offset
                    }
                    _ => 0,
                };
                let chunk_len = self
                    .cfg
                    .snapshot_chunk_bytes
                    .clamp(1, MAX_SNAPSHOT_CHUNK_BYTES);
                let start = offset as usize;
                let end = (start + chunk_len).min(snapshot.bytes.len());
                let data = snapshot.bytes[start..end].to_vec();
                let done = end == snapshot.bytes.len();
                let sha256 = self
                    .latest_snapshot_sha256
                    .clone()
                    .unwrap_or_else(|| sha256_hex(&snapshot.bytes));
                self.snap_progress.insert(
                    peer.to_owned(),
                    SnapTransfer {
                        snap_index: snapshot.meta.index,
                        next_offset: offset,
                        wait_ticks: self.cfg.heartbeat_interval_ticks.max(2),
                    },
                );
                actions.push(RaftAction::Send {
                    to_did: peer.to_owned(),
                    msg: RaftMessage::InstallSnapshotReq {
                        term: self.hard_state.current_term,
                        leader_did: self.cfg.self_did.clone(),
                        meta: snapshot.meta.clone(),
                        offset,
                        total_bytes,
                        sha256,
                        data,
                        done,
                    },
                });
                return;
            }
        }
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
        let max_entries = self.cfg.max_entries_per_append.max(1);
        let max_bytes = self.cfg.max_append_bytes.max(1);
        let mut entries = Vec::new();
        let mut approx_bytes = 0usize;
        for e in self.entries.iter().filter(|e| e.index >= next_idx) {
            let entry_bytes = match &e.payload {
                EntryPayload::Noop => 32,
                EntryPayload::Command { data } => data.len() + 64,
                EntryPayload::ConfChange { .. } => 256,
            };
            if !entries.is_empty()
                && (entries.len() >= max_entries || approx_bytes + entry_bytes > max_bytes)
            {
                break;
            }
            approx_bytes += entry_bytes;
            entries.push(e.clone());
        }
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
