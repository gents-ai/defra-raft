//! Pure, zero-IO Multi-Raft state machine (`RaftNode`) split across:
//! - `mod.rs`: wire-compatible protocol structs, config, state, tick & dispatch
//! - `election.rs`: PreVote/RequestVote campaigns, leader bootstrap & transfer
//! - `replication.rs`: AppendEntries, InstallSnapshot, ReadIndex & compaction

mod election;
mod replication;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::decisions::{
    may_propose_conf_change, ConfChangeAction, MemberKind, Role,
};
use crate::log::{is_quorum, ConfState, LogEntry, LogState};
use crate::state_machine::GroupTuning;

pub const MAX_COMMAND_BYTES: usize = 256 * 1024;
pub const DEFAULT_MAX_ENTRIES_PER_APPEND: usize = 64;
pub const DEFAULT_MAX_APPEND_BYTES: usize = 12 * 1024;
pub const DEFAULT_MAX_INFLIGHT_MSGS: usize = 32;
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
    Command {
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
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
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteReq {
    pub term: u64,
    pub candidate_did: String,
    pub last_log_index: u64,
    pub last_log_term: u64,
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteResp {
    pub term: u64,
    pub from_did: String,
    pub granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendReq {
    pub term: u64,
    pub leader_did: String,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<RaftEntry>,
    pub leader_commit: u64,
    pub read_ctx: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendResp {
    pub term: u64,
    pub from_did: String,
    pub success: bool,
    pub match_index: u64,
    pub conflict_index: Option<u64>,
    pub conflict_term: Option<u64>,
    pub read_ctx: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapReq {
    pub term: u64,
    pub leader_did: String,
    pub meta: SnapshotMeta,
    pub offset: u64,
    pub total_bytes: u64,
    pub sha256: String,
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
    pub done: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapResp {
    pub term: u64,
    pub from_did: String,
    pub snap_index: u64,
    pub next_offset: u64,
    pub done: bool,
    pub rejected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RaftMessage {
    PreVoteReq(VoteReq),
    PreVoteResp(VoteResp),
    RequestVoteReq(VoteReq),
    RequestVoteResp(VoteResp),
    AppendEntriesReq(AppendReq),
    AppendEntriesResp(AppendResp),
    InstallSnapshotReq(InstallSnapReq),
    InstallSnapshotResp(InstallSnapResp),
    TimeoutNow { term: u64, from_did: String },
}

impl RaftMessage {
    /// Inner protocol sender DID claimed by this RPC; transports MUST verify
    /// this matches the cryptographically authenticated peer DID.
    pub fn sender_did(&self) -> &str {
        match self {
            Self::PreVoteReq(r) | Self::RequestVoteReq(r) => &r.candidate_did,
            Self::PreVoteResp(r) | Self::RequestVoteResp(r) => &r.from_did,
            Self::AppendEntriesReq(r) => &r.leader_did,
            Self::AppendEntriesResp(r) => &r.from_did,
            Self::InstallSnapshotReq(r) => &r.leader_did,
            Self::InstallSnapshotResp(r) => &r.from_did,
            Self::TimeoutNow { from_did, .. } => from_did,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftAction {
    PersistHardState(HardState),
    PersistEntries { truncate_from: Option<u64>, entries: Vec<RaftEntry> },
    PersistSnapshot { snapshot: SnapshotData, clear_all_entries: bool },
    Send { to_did: String, msg: RaftMessage },
    CommitUpTo(u64),
    ReadIndexReady { request_id: u64, read_index: u64 },
    ReadIndexFailed { request_id: u64, reason: String },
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
    #[error("leadership transfer to {target_did} is in progress")]
    TransferInProgress { target_did: String },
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
    pub max_inflight_msgs: usize,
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
            max_inflight_msgs: DEFAULT_MAX_INFLIGHT_MSGS,
            snapshot_chunk_bytes: DEFAULT_SNAPSHOT_CHUNK_BYTES,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct PendingRead {
    pub request_id: u64,
    pub ctx: u64,
    pub read_index: u64,
    pub voters_snapshot: BTreeSet<String>,
    pub acks: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub(super) struct SnapTransfer {
    pub snap_index: u64,
    pub next_offset: u64,
    pub wait_ticks: u64,
    pub idle_ticks: u64,
}

#[derive(Debug, Clone)]
pub(super) struct IncomingSnapshot {
    pub meta: SnapshotMeta,
    pub total_bytes: u64,
    pub sha256: String,
    pub buf: Vec<u8>,
}

impl IncomingSnapshot {
    pub fn matches(&self, meta: &SnapshotMeta, total_bytes: u64, sha256: &str) -> bool {
        self.meta.index == meta.index
            && self.meta.term == meta.term
            && self.total_bytes == total_bytes
            && self.sha256 == sha256
    }
}

/// Pure, zero-IO Raft consensus state machine.
pub struct RaftNode {
    pub(super) cfg: RaftConfig,
    pub(super) hard_state: HardState,
    pub(super) role: Role,
    pub(super) leader_did: Option<String>,
    pub(super) snapshot_meta: SnapshotMeta,
    pub(super) entries: Vec<RaftEntry>,
    pub(super) commit_index: u64,
    pub(super) conf: ConfState,
    pub(super) last_conf_index: u64,
    pub(super) election_elapsed: u64,
    pub(super) heartbeat_elapsed: u64,
    pub(super) leader_fresh: bool,
    pub(super) votes_granted: BTreeSet<String>,
    pub(super) pre_votes_granted: BTreeSet<String>,
    pub(super) next_index: BTreeMap<String, u64>,
    pub(super) match_index: BTreeMap<String, u64>,
    pub(super) replicate_peers: BTreeSet<String>,
    pub(super) inflights: BTreeMap<String, VecDeque<u64>>,
    pub(super) snap_progress: BTreeMap<String, SnapTransfer>,
    pub(super) lead_transferee: Option<String>,
    pub(super) lead_transferee_elapsed: u64,
    pub(super) check_quorum_elapsed: u64,
    pub(super) quorum_acked: BTreeSet<String>,
    pub(super) pending_reads: Vec<PendingRead>,
    pub(super) next_read_ctx: u64,
    pub(super) latest_snapshot: Option<SnapshotData>,
    pub(super) latest_snapshot_sha256: Option<String>,
    pub(super) incoming_snap: Option<IncomingSnapshot>,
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
            || SnapshotMeta { index: 0, term: 0, conf: initial_conf.clone() },
            |s| s.meta.clone(),
        );
        let commit_index = snapshot_meta.index;
        let latest_snapshot_sha256 = snapshot.as_ref().map(|s| sha256_hex(&s.bytes));
        let mut node = Self {
            cfg,
            hard_state,
            role: Role::Follower,
            leader_did: None,
            conf: snapshot_meta.conf.clone(),
            snapshot_meta,
            entries,
            commit_index,
            last_conf_index: 0,
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            leader_fresh: false,
            votes_granted: BTreeSet::new(),
            pre_votes_granted: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            replicate_peers: BTreeSet::new(),
            inflights: BTreeMap::new(),
            snap_progress: BTreeMap::new(),
            lead_transferee: None,
            lead_transferee_elapsed: 0,
            check_quorum_elapsed: 0,
            quorum_acked: BTreeSet::new(),
            pending_reads: Vec::new(),
            next_read_ctx: 1,
            latest_snapshot: snapshot,
            latest_snapshot_sha256,
            incoming_snap: None,
        };
        node.recompute_conf();
        node
    }

    pub fn self_did(&self) -> &str { &self.cfg.self_did }
    pub fn role(&self) -> Role { self.role }
    pub fn current_term(&self) -> u64 { self.hard_state.current_term }
    pub fn voted_for(&self) -> Option<&str> { self.hard_state.voted_for.as_deref() }
    pub fn leader_did(&self) -> Option<&str> { self.leader_did.as_deref() }
    pub fn leader_fresh(&self) -> bool { self.leader_fresh }
    pub fn commit_index(&self) -> u64 { self.commit_index }
    pub fn conf(&self) -> &ConfState { &self.conf }
    pub fn snapshot_index(&self) -> u64 { self.snapshot_meta.index }
    pub fn snapshot_term(&self) -> u64 { self.snapshot_meta.term }
    pub fn has_pending_conf(&self) -> bool { self.last_conf_index > self.commit_index }
    pub fn has_inflight_snapshot_transfers(&self) -> bool { !self.snap_progress.is_empty() }
    pub fn match_index(&self, did: &str) -> u64 { self.match_index.get(did).copied().unwrap_or(0) }
    pub fn last_index(&self) -> u64 { self.entries.last().map_or(self.snapshot_meta.index, |e| e.index) }
    pub fn last_term(&self) -> u64 { self.entries.last().map_or(self.snapshot_meta.term, |e| e.term) }

    pub fn entry_at(&self, index: u64) -> Option<&RaftEntry> {
        let base = self.snapshot_meta.index.saturating_add(1);
        let offset = index.checked_sub(base)?;
        if let Some(entry) = self.entries.get(offset as usize) {
            if entry.index == index {
                return Some(entry);
            }
        }
        self.entries.iter().find(|e| e.index == index)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            Some(0)
        } else if index == self.snapshot_meta.index {
            Some(self.snapshot_meta.term)
        } else if index < self.snapshot_meta.index {
            None
        } else {
            self.entry_at(index).map(|e| e.term)
        }
    }

    pub(super) fn prev_log_matches(&self, prev_index: u64, prev_term: u64) -> bool {
        if prev_index == 0 {
            prev_term == 0
        } else {
            self.term_at(prev_index) == Some(prev_term)
        }
    }

    pub fn set_election_timeout_ticks(&mut self, ticks: u64) {
        self.cfg.election_timeout_ticks = ticks.max(2);
    }

    /// Hot-apply replicated `GroupTuning` onto this node's live Raft config.
    pub fn apply_tuning(&mut self, tuning: &GroupTuning) {
        self.cfg.heartbeat_interval_ticks = tuning.heartbeat_interval_ticks.max(1);
        self.cfg.max_entries_per_append = (tuning.max_entries_per_append as usize).max(1);
        self.cfg.max_append_bytes = (tuning.max_append_bytes as usize).max(1024);
        self.cfg.snapshot_chunk_bytes =
            (tuning.snapshot_chunk_bytes as usize).clamp(256, MAX_SNAPSHOT_CHUNK_BYTES);
        self.cfg.election_timeout_ticks = self
            .cfg
            .election_timeout_ticks
            .clamp(tuning.election_timeout_min_ticks, tuning.election_timeout_max_ticks);
    }

    pub(super) fn require_leader(&self) -> Result<(), ProposeError> {
        if self.role == Role::Leader {
            Ok(())
        } else {
            Err(ProposeError::NotLeader { leader: self.leader_did.clone() })
        }
    }

    pub(super) fn send(&self, to_did: String, msg: RaftMessage, actions: &mut Vec<RaftAction>) {
        actions.push(RaftAction::Send { to_did, msg });
    }

    pub(super) fn send_timeout_now(&self, to_did: String, actions: &mut Vec<RaftAction>) {
        self.send(
            to_did,
            RaftMessage::TimeoutNow {
                term: self.hard_state.current_term,
                from_did: self.cfg.self_did.clone(),
            },
            actions,
        );
    }

    pub(super) fn max_read_ctx(&self) -> Option<u64> {
        self.pending_reads.iter().map(|r| r.ctx).max()
    }

    pub(super) fn fail_pending_reads(&mut self, reason: &str, actions: &mut Vec<RaftAction>) {
        for pending in std::mem::take(&mut self.pending_reads) {
            actions.push(RaftAction::ReadIndexFailed {
                request_id: pending.request_id,
                reason: reason.to_owned(),
            });
        }
    }

    pub(super) fn log_state_view(&self) -> LogState {
        LogState {
            snapshot_index: self.snapshot_meta.index,
            snapshot_term: self.snapshot_meta.term,
            entries: self
                .entries
                .iter()
                .map(|e| LogEntry { index: e.index, term: e.term, command: String::new() })
                .collect(),
        }
    }

    pub(super) fn recompute_conf(&mut self) {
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

    pub(super) fn set_leader(&mut self, new_leader: Option<String>, actions: &mut Vec<RaftAction>) {
        if self.leader_did != new_leader {
            self.leader_did = new_leader.clone();
            actions.push(RaftAction::LeaderChanged(new_leader));
        }
    }

    pub(super) fn step_down(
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
        self.replicate_peers.clear();
        self.inflights.clear();
        self.snap_progress.clear();
        self.lead_transferee = None;
        self.lead_transferee_elapsed = 0;
        if new_leader.is_none() {
            self.leader_fresh = false;
        }
        if term_changed {
            self.incoming_snap = None;
        }
        self.fail_pending_reads("leader stepped down", actions);
        self.election_elapsed = 0;
        self.heartbeat_elapsed = 0;
        self.set_leader(new_leader, actions);
    }

    pub(super) fn step_down_current(&mut self, actions: &mut Vec<RaftAction>) {
        let term = self.hard_state.current_term;
        let vf = self.hard_state.voted_for.clone();
        self.step_down(term, vf, None, actions);
    }

    pub(super) fn append_local_entry(
        &mut self,
        payload: EntryPayload,
        actions: &mut Vec<RaftAction>,
    ) -> u64 {
        let entry = RaftEntry {
            index: self.last_index().saturating_add(1),
            term: self.hard_state.current_term,
            payload,
        };
        let index = entry.index;
        self.entries.push(entry.clone());
        self.match_index.insert(self.cfg.self_did.clone(), index);
        self.next_index
            .insert(self.cfg.self_did.clone(), index.saturating_add(1));
        actions.push(RaftAction::PersistEntries { truncate_from: None, entries: vec![entry] });
        index
    }

    /// Advance logical clock by one tick.
    pub fn tick(&mut self) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        match self.role {
            Role::Leader => {
                let snap_idle_limit = self.cfg.election_timeout_ticks.saturating_mul(3).max(16);
                self.snap_progress.retain(|_, st| {
                    st.wait_ticks = st.wait_ticks.saturating_sub(1);
                    st.idle_ticks = st.idle_ticks.saturating_add(1);
                    st.idle_ticks < snap_idle_limit
                });
                if self.lead_transferee.is_some() {
                    self.lead_transferee_elapsed = self.lead_transferee_elapsed.saturating_add(1);
                    if self.lead_transferee_elapsed >= self.cfg.election_timeout_ticks {
                        self.lead_transferee = None;
                        self.lead_transferee_elapsed = 0;
                    }
                }
                // CheckQuorum (Ongaro §6.2)
                self.check_quorum_elapsed = self.check_quorum_elapsed.saturating_add(1);
                if self.check_quorum_elapsed >= self.cfg.election_timeout_ticks {
                    self.check_quorum_elapsed = 0;
                    if self.conf.member_kind(&self.cfg.self_did) == MemberKind::Voter {
                        self.quorum_acked.insert(self.cfg.self_did.clone());
                    }
                    let acked = self.conf.voters.iter().filter(|v| self.quorum_acked.contains(*v)).count();
                    self.quorum_acked.clear();
                    if !is_quorum(acked, self.conf.voters.len()) {
                        self.step_down_current(&mut actions);
                        return actions;
                    }
                }
                self.heartbeat_elapsed = self.heartbeat_elapsed.saturating_add(1);
                if self.heartbeat_elapsed >= self.cfg.heartbeat_interval_ticks {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append_entries(self.max_read_ctx(), true, &mut actions);
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                if self.conf.member_kind(&self.cfg.self_did) != MemberKind::Voter {
                    return actions;
                }
                self.election_elapsed = self.election_elapsed.saturating_add(1);
                if self.election_elapsed >= self.cfg.election_timeout_ticks {
                    self.election_elapsed = 0;
                    self.leader_fresh = false;
                    self.start_campaign(self.cfg.pre_vote, false, &mut actions);
                }
            }
        }
        actions
    }

    /// Propose an opaque state-machine command on the leader.
    pub fn propose_command(&mut self, data: Vec<u8>) -> Result<(u64, Vec<RaftAction>), ProposeError> {
        let (indices, actions) = self.propose_commands_batch(vec![data])?;
        Ok((indices[0], actions))
    }

    /// Propose a batch of state-machine commands on the leader in a single atomic
    /// `PersistEntries` WAL batch and a single `AppendEntries` broadcast round.
    pub fn propose_commands_batch(
        &mut self,
        batch: Vec<Vec<u8>>,
    ) -> Result<(Vec<u64>, Vec<RaftAction>), ProposeError> {
        self.require_leader()?;
        if let Some(target_did) = &self.lead_transferee {
            return Err(ProposeError::TransferInProgress { target_did: target_did.clone() });
        }
        if batch.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        for data in &batch {
            if data.len() > MAX_COMMAND_BYTES {
                return Err(ProposeError::EntryTooLarge { size: data.len(), max: MAX_COMMAND_BYTES });
            }
        }
        let mut actions = Vec::new();
        let mut indices = Vec::with_capacity(batch.len());
        let mut appended = Vec::with_capacity(batch.len());
        let mut next_idx = self.last_index().saturating_add(1);
        let term = self.hard_state.current_term;
        for data in batch {
            let entry = RaftEntry {
                index: next_idx,
                term,
                payload: EntryPayload::Command { data },
            };
            indices.push(next_idx);
            self.entries.push(entry.clone());
            appended.push(entry);
            next_idx = next_idx.saturating_add(1);
        }
        let last_idx = self.last_index();
        self.match_index.insert(self.cfg.self_did.clone(), last_idx);
        self.next_index
            .insert(self.cfg.self_did.clone(), last_idx.saturating_add(1));
        actions.push(RaftAction::PersistEntries {
            truncate_from: None,
            entries: appended,
        });
        self.maybe_advance_commit(&mut actions);
        self.broadcast_append_entries(None, false, &mut actions);
        Ok((indices, actions))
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
        self.require_leader()?;
        if let Some(transferee) = &self.lead_transferee {
            return Err(ProposeError::TransferInProgress { target_did: transferee.clone() });
        }
        let committed_in_term = self.term_at(self.commit_index) == Some(self.hard_state.current_term);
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
        self.fail_pending_reads("membership changed during read round", &mut actions);
        let next_conf = self.conf.apply_change(action, &target_did);
        let index = self.append_local_entry(
            EntryPayload::ConfChange {
                action,
                target_did: target_did.clone(),
                target_addr,
                resulting_conf: next_conf.clone(),
            },
            &mut actions,
        );
        self.conf = next_conf;
        self.last_conf_index = index;
        if matches!(action, ConfChangeAction::AddLearner) {
            let next_for_learner = self.last_index().saturating_add(1);
            self.next_index.entry(target_did.clone()).or_insert(next_for_learner);
            self.match_index.entry(target_did).or_insert(0);
        } else if matches!(action, ConfChangeAction::RemoveMember) {
            self.replicate_peers.remove(&target_did);
            self.inflights.remove(&target_did);
            self.snap_progress.remove(&target_did);
            self.next_index.remove(&target_did);
            self.match_index.remove(&target_did);
            if self.lead_transferee.as_deref() == Some(target_did.as_str()) {
                self.lead_transferee = None;
                self.lead_transferee_elapsed = 0;
            }
        }
        self.maybe_advance_commit(&mut actions);
        self.broadcast_append_entries(None, false, &mut actions);
        Ok((index, actions))
    }

    pub fn step_message(&mut self, msg: RaftMessage) -> Vec<RaftAction> {
        self.step_message_with_validator(msg, |_| true)
    }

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
            RaftMessage::PreVoteReq(req) => self.handle_vote_req(true, req, &mut actions),
            RaftMessage::PreVoteResp(resp) => self.handle_pre_vote_resp(resp, &mut actions),
            RaftMessage::RequestVoteReq(req) => self.handle_vote_req(false, req, &mut actions),
            RaftMessage::RequestVoteResp(resp) => self.handle_request_vote_resp(resp, &mut actions),
            RaftMessage::AppendEntriesReq(req) => self.handle_append_entries_req(req, &mut actions),
            RaftMessage::AppendEntriesResp(resp) => self.handle_append_entries_resp(resp, &mut actions),
            RaftMessage::InstallSnapshotReq(req) => {
                self.handle_install_snapshot_req(req, validate_snapshot, &mut actions)
            }
            RaftMessage::InstallSnapshotResp(resp) => {
                self.handle_install_snapshot_resp(resp, &mut actions)
            }
            RaftMessage::TimeoutNow { term, from_did } => {
                if term == self.hard_state.current_term
                    && self.leader_did.as_deref() == Some(from_did.as_str())
                    && self.conf.member_kind(&self.cfg.self_did) == MemberKind::Voter
                {
                    self.start_campaign(false, true, &mut actions);
                }
            }
        }
        actions
    }
}
