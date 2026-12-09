//! Deterministic Coordination State Machine applied on Raft commit:
//! monotonic replicated logical clock, snapshotted `(request_id, principal_did)`
//! deduplication receipts, linearizable KV/CAS, fenced leases, durable task
//! queues, replicated Raft group tuning, swarm barriers, and quorum votes.

pub mod transitions;

use std::collections::BTreeMap;
use std::fmt::Debug;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::node::{
    sha256_hex, DEFAULT_MAX_APPEND_BYTES, DEFAULT_MAX_ENTRIES_PER_APPEND,
    DEFAULT_SNAPSHOT_CHUNK_BYTES,
};

pub use transitions::{
    advance_clock, apply_barrier_arrive, apply_group_tune, apply_kv_cas, apply_lock_acquire,
    apply_lock_release, apply_lock_renew, apply_task_ack, apply_task_claim, apply_task_enqueue,
    apply_task_fail, apply_task_heartbeat, apply_task_nack, next_token, validate_group_tuning,
};

/// Maximum deduplication receipts retained in `CoordState` (snapshotted across failover).
/// Bounded so CBOR snapshots stay comfortably below the 1 MiB host_call payload ceiling.
pub const MAX_DEDUP_ENTRIES: usize = 1_024;

/// Maximum terminal (`Completed` / `Failed`) tasks retained in `CoordState` snapshots.
/// Kept below the host's 256-row view query page so snapshot reconciliation sees all rows in one scan.
pub const MAX_TERMINAL_TASKS: usize = 128;

/// Maximum expired leases retained in `CoordState` snapshots (`max_fencing_token` is never pruned).
pub const MAX_EXPIRED_LEASES: usize = 128;

/// Maximum released barriers retained in `CoordState` snapshots.
pub const MAX_RELEASED_BARRIERS: usize = 128;

/// Maximum decided vote proposals retained in `CoordState` snapshots.
pub const MAX_DECIDED_VOTES: usize = 128;

/// View keys evicted by deterministic state-machine lifecycle pruning since the last drain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrunedViews {
    pub task_ids: Vec<String>,
    pub lease_names: Vec<String>,
}

/// Maximum lease/task TTL (10 years in milliseconds), keeping `now_tick + ttl_ticks`
/// well below `i64::MAX` (GraphQL `Int` range) and never saturating `u64::MAX`.
pub const MAX_TTL_TICKS: u64 = 10 * 365 * 24 * 3600 * 1000;

/// Pluggable deterministic state machine driven by Raft commits.
pub trait StateMachine: Send + Sync {
    type Command: Serialize + DeserializeOwned + Clone + Send + Sync + Debug;
    type Output: Serialize + DeserializeOwned + Clone + Send + Sync + Debug;
    type Snapshot: Serialize + DeserializeOwned + Clone + Send + Sync + Debug;

    fn apply(&mut self, index: u64, term: u64, command: Self::Command) -> Self::Output;
    fn snapshot(&self) -> Self::Snapshot;
    fn restore(&mut self, snapshot: Self::Snapshot);
    fn last_applied(&self) -> u64;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvEntry {
    pub key: String,
    pub value: String,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseEntry {
    pub name: String,
    pub holder_did: String,
    pub fencing_token: u64,
    pub expires_at_tick: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarrierArrival {
    pub participant_did: String,
    pub payload: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarrierEntry {
    pub name: String,
    pub required_count: u64,
    pub arrivals: Vec<BarrierArrival>,
    pub released: bool,
    pub coordinator_did: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteBallot {
    pub voter_did: String,
    pub approve: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteProposal {
    pub proposal_id: String,
    pub proposer_did: String,
    pub threshold: u64,
    pub payload: String,
    pub ballots: Vec<VoteBallot>,
    pub decided: bool,
    pub approved: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    Claimed,
    Completed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskEntry {
    pub task_id: String,
    pub queue: String,
    pub payload: String,
    pub status: TaskStatus,
    pub holder_did: Option<String>,
    pub fencing_token: u64,
    pub lease_expires_at_tick: u64,
    pub attempts: u64,
    pub result: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DedupEntry {
    pub request_id: String,
    #[serde(default)]
    pub principal_did: Option<String>,
    #[serde(default)]
    pub cmd_sha256: String,
    pub commit_index: u64,
    pub outcome: String,
}

/// Replicated per-group Raft protocol tuning parameters stored inside
/// `CoordState` (never leaked onto node boot flags).
/// Lean owner: `CoordinationSM.GroupTuning`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupTuning {
    pub tick_ms: u64,
    pub election_timeout_min_ticks: u64,
    pub election_timeout_max_ticks: u64,
    pub heartbeat_interval_ticks: u64,
    pub snapshot_threshold_entries: u64,
    pub max_entries_per_append: u64,
    pub max_append_bytes: u64,
    pub snapshot_chunk_bytes: u64,
}

impl Default for GroupTuning {
    fn default() -> Self {
        Self {
            tick_ms: 50,
            election_timeout_min_ticks: 8,
            election_timeout_max_ticks: 16,
            heartbeat_interval_ticks: 2,
            snapshot_threshold_entries: 64,
            max_entries_per_append: DEFAULT_MAX_ENTRIES_PER_APPEND as u64,
            max_append_bytes: DEFAULT_MAX_APPEND_BYTES as u64,
            snapshot_chunk_bytes: DEFAULT_SNAPSHOT_CHUNK_BYTES as u64,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupTuneOutcome {
    Applied,
    InvalidTuning,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CoordState {
    pub last_applied_index: u64,
    #[serde(default)]
    pub clock_tick: u64,
    pub max_fencing_token: u64,
    #[serde(default)]
    pub tuning: GroupTuning,
    pub kv: Vec<KvEntry>,
    pub leases: Vec<LeaseEntry>,
    pub barriers: Vec<BarrierEntry>,
    pub votes: Vec<VoteProposal>,
    #[serde(default)]
    pub tasks: Vec<TaskEntry>,
    #[serde(default)]
    pub dedup: Vec<DedupEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KvCasOutcome {
    Applied,
    VersionMismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseOutcome {
    Acquired,
    Renewed,
    Released,
    AlreadyHeld,
    NotHolderOrStaleToken,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskOutcome {
    Enqueued,
    DuplicateTaskId,
    Claimed,
    Empty,
    Acked,
    Nacked,
    NotFound,
    StaleToken,
    AlreadyTerminal,
}

/// Wire envelope replicated inside a Raft log entry, carrying optional idempotency
/// `request_id`, leader-stamped monotonic `leader_tick`, and optional authenticated `principal_did`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedCommand {
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub leader_tick: Option<u64>,
    #[serde(default)]
    pub principal_did: Option<String>,
    pub cmd: CoordCommand,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CoordCommand {
    KvPut { key: String, value: String },
    KvCas { key: String, value: String, expected_version: u64 },
    KvDelete { key: String, expected_version: Option<u64> },
    LockAcquire { name: String, holder_did: String, ttl_ticks: u64, #[serde(default)] now_tick: u64 },
    LockRenew { name: String, holder_did: String, fencing_token: u64, ttl_ticks: u64, #[serde(default)] now_tick: u64 },
    LockRelease { name: String, holder_did: String, fencing_token: u64 },
    TaskEnqueue { task_id: String, queue: String, payload: String },
    TaskClaim { queue: String, worker_did: String, ttl_ticks: u64, #[serde(default)] now_tick: u64 },
    TaskHeartbeat { task_id: String, worker_did: String, fencing_token: u64, ttl_ticks: u64, #[serde(default)] now_tick: u64 },
    TaskAck { task_id: String, worker_did: String, fencing_token: u64, #[serde(default)] now_tick: u64, #[serde(default)] result: String },
    TaskNack { task_id: String, worker_did: String, fencing_token: u64, #[serde(default)] now_tick: u64 },
    TaskFail { task_id: String, worker_did: String, fencing_token: u64, #[serde(default)] now_tick: u64, #[serde(default)] error: String },
    BarrierArrive { name: String, participant_did: String, payload: String, required_count: u64 },
    VotePropose { proposal_id: String, proposer_did: String, threshold: u64, payload: String },
    VoteCast { proposal_id: String, voter_did: String, approve: bool },
    GroupTune { #[serde(flatten)] tuning: GroupTuning },
}

impl CoordCommand {
    pub fn now_tick(&self) -> Option<u64> {
        match self {
            Self::LockAcquire { now_tick, .. }
            | Self::LockRenew { now_tick, .. }
            | Self::TaskClaim { now_tick, .. }
            | Self::TaskHeartbeat { now_tick, .. }
            | Self::TaskAck { now_tick, .. }
            | Self::TaskNack { now_tick, .. }
            | Self::TaskFail { now_tick, .. } => Some(*now_tick),
            _ => None,
        }
    }

    pub fn now_tick_mut(&mut self) -> Option<&mut u64> {
        match self {
            Self::LockAcquire { now_tick, .. }
            | Self::LockRenew { now_tick, .. }
            | Self::TaskClaim { now_tick, .. }
            | Self::TaskHeartbeat { now_tick, .. }
            | Self::TaskAck { now_tick, .. }
            | Self::TaskNack { now_tick, .. }
            | Self::TaskFail { now_tick, .. } => Some(now_tick),
            _ => None,
        }
    }

    pub fn actor_did_mut(&mut self) -> Option<&mut String> {
        match self {
            Self::LockAcquire { holder_did, .. }
            | Self::LockRenew { holder_did, .. }
            | Self::LockRelease { holder_did, .. } => Some(holder_did),
            Self::TaskClaim { worker_did, .. }
            | Self::TaskHeartbeat { worker_did, .. }
            | Self::TaskAck { worker_did, .. }
            | Self::TaskNack { worker_did, .. }
            | Self::TaskFail { worker_did, .. } => Some(worker_did),
            Self::BarrierArrive { participant_did, .. } => Some(participant_did),
            Self::VotePropose { proposer_did, .. } => Some(proposer_did),
            Self::VoteCast { voter_did, .. } => Some(voter_did),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CoordOutput {
    AlreadyApplied { last_applied_index: u64 },
    UnauthorizedPrincipal { expected: String, claimed: String },
    RequestIdConflict { request_id: String },
    KvPut { version: u64 },
    KvCas { outcome: KvCasOutcome, version: Option<u64> },
    KvDelete { deleted: bool },
    LockAcquire { outcome: LeaseOutcome, fencing_token: u64, expires_at_tick: u64 },
    LockRenew { outcome: LeaseOutcome, expires_at_tick: u64 },
    LockRelease { outcome: LeaseOutcome },
    TaskEnqueue { outcome: TaskOutcome, task_id: String },
    TaskClaim { outcome: TaskOutcome, task_id: Option<String>, payload: Option<String>, fencing_token: u64, expires_at_tick: u64, attempts: u64 },
    TaskHeartbeat { outcome: TaskOutcome, expires_at_tick: u64 },
    TaskAck { outcome: TaskOutcome },
    TaskNack { outcome: TaskOutcome },
    TaskFail { outcome: TaskOutcome },
    BarrierArrive { released: bool, arrived: u64, required: u64, coordinator_did: Option<String> },
    VotePropose { created: bool },
    VoteCast { found: bool, decided: bool, approved: bool, yes_count: u64, threshold: u64 },
    GroupTune { outcome: GroupTuneOutcome, tuning: GroupTuning },
}

#[derive(Debug, Clone, Default)]
pub struct CoordinationStateMachine {
    state: CoordState,
    /// O(log D) lookup index mirroring `state.dedup` (keyed by `(request_id, principal_did)`).
    dedup_index: BTreeMap<(String, Option<String>), (String, u64, String)>,
    pruned_task_ids: Vec<String>,
    pruned_lease_names: Vec<String>,
}

impl CoordinationStateMachine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn drain_pruned_views(&mut self) -> PrunedViews {
        PrunedViews {
            task_ids: std::mem::take(&mut self.pruned_task_ids),
            lease_names: std::mem::take(&mut self.pruned_lease_names),
        }
    }

    fn prune_terminal_tasks(&mut self) {
        let terminal_count = self
            .state
            .tasks
            .iter()
            .filter(|t| matches!(t.status, TaskStatus::Completed | TaskStatus::Failed))
            .count();
        if terminal_count <= MAX_TERMINAL_TASKS {
            return;
        }
        let mut to_drop = terminal_count - MAX_TERMINAL_TASKS;
        let pruned = &mut self.pruned_task_ids;
        self.state.tasks.retain(|t| {
            if to_drop > 0 && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                to_drop -= 1;
                pruned.push(t.task_id.clone());
                false
            } else {
                true
            }
        });
    }

    fn prune_expired_leases(&mut self) {
        let now = self.state.clock_tick;
        let mut expired: Vec<(u64, String)> = self
            .state
            .leases
            .iter()
            .filter(|l| l.expires_at_tick <= now)
            .map(|l| (l.expires_at_tick, l.name.clone()))
            .collect();
        if expired.len() <= MAX_EXPIRED_LEASES {
            return;
        }
        expired.sort();
        let excess = expired.len() - MAX_EXPIRED_LEASES;
        let evict: std::collections::BTreeSet<String> = expired
            .into_iter()
            .take(excess)
            .map(|(_, name)| name)
            .collect();
        self.pruned_lease_names.extend(evict.iter().cloned());
        self.state.leases.retain(|l| !evict.contains(&l.name));
    }

    fn prune_released_barriers(&mut self) {
        let released_count = self.state.barriers.iter().filter(|b| b.released).count();
        if released_count <= MAX_RELEASED_BARRIERS {
            return;
        }
        let mut to_drop = released_count - MAX_RELEASED_BARRIERS;
        self.state.barriers.retain(|b| {
            if to_drop > 0 && b.released {
                to_drop -= 1;
                false
            } else {
                true
            }
        });
    }

    fn prune_decided_votes(&mut self) {
        let decided_count = self.state.votes.iter().filter(|v| v.decided).count();
        if decided_count <= MAX_DECIDED_VOTES {
            return;
        }
        let mut to_drop = decided_count - MAX_DECIDED_VOTES;
        self.state.votes.retain(|v| {
            if to_drop > 0 && v.decided {
                to_drop -= 1;
                false
            } else {
                true
            }
        });
    }

    fn rebuild_dedup_index(&mut self) {
        self.dedup_index.clear();
        for d in &self.state.dedup {
            self.dedup_index.insert(
                (d.request_id.clone(), d.principal_did.clone()),
                (d.cmd_sha256.clone(), d.commit_index, d.outcome.clone()),
            );
        }
    }

    pub fn state(&self) -> &CoordState {
        &self.state
    }

    pub fn advance_applied(&mut self, index: u64) {
        if index > self.state.last_applied_index {
            self.state.last_applied_index = index;
        }
    }

    pub fn kv_get(&self, key: &str) -> Option<&KvEntry> {
        self.state.kv.iter().find(|e| e.key == key)
    }

    pub fn lease_get(&self, name: &str) -> Option<&LeaseEntry> {
        self.state.leases.iter().find(|l| l.name == name)
    }

    pub fn task_get(&self, task_id: &str) -> Option<&TaskEntry> {
        self.state.tasks.iter().find(|t| t.task_id == task_id)
    }

    /// Apply a `ReplicatedCommand` with:
    /// 1. Snapshotted `(request_id, principal_did)` deduplication + `cmd_sha256` verification
    /// 2. Authenticated `principal_did` enforcement on actor-bound commands
    /// 3. Leader-stamped monotonic `leader_tick` override.
    pub fn apply_replicated(
        &mut self,
        index: u64,
        term: u64,
        envelope: ReplicatedCommand,
    ) -> (u64, CoordOutput) {
        let mut normalized = envelope.cmd.clone();
        if let Some(tick) = normalized.now_tick_mut() {
            *tick = 0;
        }
        let cmd_sha256 = sha256_hex(&serde_json::to_vec(&normalized).unwrap_or_default());
        if let Some(ref rid) = envelope.request_id {
            if let Some((existing_sha, prev_idx, outcome_json)) = self
                .dedup_index
                .get(&(rid.clone(), envelope.principal_did.clone()))
                .cloned()
            {
                if existing_sha != cmd_sha256 {
                    self.advance_applied(index);
                    return (
                        index,
                        CoordOutput::RequestIdConflict {
                            request_id: rid.clone(),
                        },
                    );
                }
                if let Ok(prev_out) = serde_json::from_str::<CoordOutput>(&outcome_json) {
                    self.advance_applied(index);
                    return (prev_idx, prev_out);
                }
            }
        }

        if index <= self.state.last_applied_index {
            return (
                index,
                CoordOutput::AlreadyApplied {
                    last_applied_index: self.state.last_applied_index,
                },
            );
        }

        let mut cmd = envelope.cmd;
        if let Some(ref principal) = envelope.principal_did {
            if let Some(claimed) = cmd.actor_did_mut() {
                if principal.is_empty() || claimed.as_str() != principal.as_str() {
                    self.advance_applied(index);
                    let out = CoordOutput::UnauthorizedPrincipal {
                        expected: principal.clone(),
                        claimed: claimed.clone(),
                    };
                    self.record_dedup(
                        envelope.request_id,
                        envelope.principal_did,
                        cmd_sha256,
                        index,
                        &out,
                    );
                    return (index, out);
                }
            }
        }

        if let Some(tick) = envelope.leader_tick {
            if let Some(now_tick) = cmd.now_tick_mut() {
                *now_tick = tick;
            }
        }

        let out = self.apply(index, term, cmd);
        self.record_dedup(
            envelope.request_id,
            envelope.principal_did,
            cmd_sha256,
            index,
            &out,
        );
        (index, out)
    }

    fn record_dedup(
        &mut self,
        request_id: Option<String>,
        principal_did: Option<String>,
        cmd_sha256: String,
        index: u64,
        out: &CoordOutput,
    ) {
        let Some(rid) = request_id else { return; };
        if let Ok(outcome) = serde_json::to_string(out) {
            self.dedup_index.insert(
                (rid.clone(), principal_did.clone()),
                (cmd_sha256.clone(), index, outcome.clone()),
            );
            self.state.dedup.push(DedupEntry {
                request_id: rid,
                principal_did,
                cmd_sha256,
                commit_index: index,
                outcome,
            });
            if self.state.dedup.len() > MAX_DEDUP_ENTRIES {
                let excess = self.state.dedup.len() - MAX_DEDUP_ENTRIES;
                for evicted in self.state.dedup.drain(0..excess) {
                    self.dedup_index
                        .remove(&(evicted.request_id, evicted.principal_did));
                }
            }
        }
    }
}

impl StateMachine for CoordinationStateMachine {
    type Command = CoordCommand;
    type Output = CoordOutput;
    type Snapshot = CoordState;

    fn apply(&mut self, index: u64, _term: u64, command: Self::Command) -> Self::Output {
        if index <= self.state.last_applied_index {
            return CoordOutput::AlreadyApplied {
                last_applied_index: self.state.last_applied_index,
            };
        }

        match command {
            CoordCommand::KvPut { key, value } => {
                self.state.last_applied_index = index;
                self.state.kv.retain(|e| e.key != key);
                self.state.kv.push(KvEntry { key, value, version: index });
                CoordOutput::KvPut { version: index }
            }
            CoordCommand::KvCas { key, value, expected_version } => {
                let outcome = apply_kv_cas(&mut self.state, index, &key, &value, expected_version);
                CoordOutput::KvCas {
                    outcome,
                    version: (outcome == KvCasOutcome::Applied).then_some(index),
                }
            }
            CoordCommand::KvDelete { key, expected_version } => {
                self.state.last_applied_index = index;
                let deleted = self
                    .state
                    .kv
                    .iter()
                    .find(|e| e.key == key)
                    .is_some_and(|e| expected_version.is_none_or(|v| v == e.version));
                if deleted {
                    self.state.kv.retain(|e| e.key != key);
                }
                CoordOutput::KvDelete { deleted }
            }
            CoordCommand::LockAcquire { name, holder_did, ttl_ticks, now_tick } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let (outcome, fencing_token) =
                    apply_lock_acquire(&mut self.state, index, &name, &holder_did, ttl, now_tick);
                let expires_at_tick = if outcome == LeaseOutcome::Acquired {
                    self.state.clock_tick.saturating_add(ttl)
                } else {
                    0
                };
                self.prune_expired_leases();
                CoordOutput::LockAcquire { outcome, fencing_token, expires_at_tick }
            }
            CoordCommand::LockRenew { name, holder_did, fencing_token, ttl_ticks, now_tick } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let outcome = apply_lock_renew(
                    &mut self.state,
                    index,
                    &name,
                    &holder_did,
                    fencing_token,
                    ttl,
                    now_tick,
                );
                let expires_at_tick = if outcome == LeaseOutcome::Renewed {
                    self.state.clock_tick.saturating_add(ttl)
                } else {
                    0
                };
                self.prune_expired_leases();
                CoordOutput::LockRenew { outcome, expires_at_tick }
            }
            CoordCommand::LockRelease { name, holder_did, fencing_token } => {
                let outcome =
                    apply_lock_release(&mut self.state, index, &name, &holder_did, fencing_token);
                CoordOutput::LockRelease { outcome }
            }
            CoordCommand::TaskEnqueue { task_id, queue, payload } => {
                let outcome = apply_task_enqueue(&mut self.state, index, &task_id, &queue, &payload);
                CoordOutput::TaskEnqueue { outcome, task_id }
            }
            CoordCommand::TaskClaim { queue, worker_did, ttl_ticks, now_tick } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let (outcome, task_id, fencing_token) =
                    apply_task_claim(&mut self.state, index, &queue, &worker_did, ttl, now_tick);
                let (payload, expires_at_tick, attempts) = task_id
                    .as_deref()
                    .and_then(|tid| self.task_get(tid))
                    .map_or((None, 0, 0), |t| {
                        (Some(t.payload.clone()), t.lease_expires_at_tick, t.attempts)
                    });
                CoordOutput::TaskClaim {
                    outcome,
                    task_id,
                    payload,
                    fencing_token,
                    expires_at_tick,
                    attempts,
                }
            }
            CoordCommand::TaskHeartbeat { task_id, worker_did, fencing_token, ttl_ticks, now_tick } => {
                let (outcome, expires_at_tick) = apply_task_heartbeat(
                    &mut self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    ttl_ticks.min(MAX_TTL_TICKS),
                    now_tick,
                );
                CoordOutput::TaskHeartbeat { outcome, expires_at_tick }
            }
            CoordCommand::TaskAck { task_id, worker_did, fencing_token, now_tick, result } => {
                let outcome = apply_task_ack(
                    &mut self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    now_tick,
                    &result,
                );
                if outcome == TaskOutcome::Acked {
                    self.prune_terminal_tasks();
                }
                CoordOutput::TaskAck { outcome }
            }
            CoordCommand::TaskNack { task_id, worker_did, fencing_token, now_tick } => {
                let outcome = apply_task_nack(
                    &mut self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    now_tick,
                );
                CoordOutput::TaskNack { outcome }
            }
            CoordCommand::TaskFail { task_id, worker_did, fencing_token, now_tick, error } => {
                let outcome = apply_task_fail(
                    &mut self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    now_tick,
                    &error,
                );
                if outcome == TaskOutcome::Acked {
                    self.prune_terminal_tasks();
                }
                CoordOutput::TaskFail { outcome }
            }
            CoordCommand::BarrierArrive { name, participant_did, payload, required_count } => {
                let released = apply_barrier_arrive(
                    &mut self.state,
                    index,
                    &name,
                    &participant_did,
                    &payload,
                    required_count,
                );
                let b = self.state.barriers.last().expect("barrier just pushed");
                let arrived = b.arrivals.len() as u64;
                let required = b.required_count;
                let coordinator_did = b.coordinator_did.clone();
                if released {
                    self.prune_released_barriers();
                }
                CoordOutput::BarrierArrive {
                    released,
                    arrived,
                    required,
                    coordinator_did,
                }
            }
            CoordCommand::VotePropose { proposal_id, proposer_did, threshold, payload } => {
                self.state.last_applied_index = index;
                if self.state.votes.iter().any(|v| v.proposal_id == proposal_id) {
                    return CoordOutput::VotePropose { created: false };
                }
                self.state.votes.push(VoteProposal {
                    proposal_id,
                    proposer_did,
                    threshold: threshold.max(1),
                    payload,
                    ballots: Vec::new(),
                    decided: false,
                    approved: false,
                });
                CoordOutput::VotePropose { created: true }
            }
            CoordCommand::VoteCast { proposal_id, voter_did, approve } => {
                self.state.last_applied_index = index;
                let Some(p) = self.state.votes.iter_mut().find(|v| v.proposal_id == proposal_id) else {
                    return CoordOutput::VoteCast {
                        found: false,
                        decided: false,
                        approved: false,
                        yes_count: 0,
                        threshold: 0,
                    };
                };
                if !p.decided && !p.ballots.iter().any(|b| b.voter_did == voter_did) {
                    p.ballots.push(VoteBallot { voter_did, approve });
                    if p.ballots.iter().filter(|b| b.approve).count() as u64 >= p.threshold {
                        p.decided = true;
                        p.approved = true;
                    }
                }
                let yes_count = p.ballots.iter().filter(|b| b.approve).count() as u64;
                let decided = p.decided;
                let approved = p.approved;
                let threshold = p.threshold;
                if decided {
                    self.prune_decided_votes();
                }
                CoordOutput::VoteCast {
                    found: true,
                    decided,
                    approved,
                    yes_count,
                    threshold,
                }
            }
            CoordCommand::GroupTune { tuning } => {
                let outcome = apply_group_tune(&mut self.state, index, &tuning);
                CoordOutput::GroupTune {
                    outcome,
                    tuning: self.state.tuning.clone(),
                }
            }
        }
    }

    fn snapshot(&self) -> Self::Snapshot {
        self.state.clone()
    }

    fn restore(&mut self, snapshot: Self::Snapshot) {
        self.state = snapshot;
        self.rebuild_dedup_index();
    }

    fn last_applied(&self) -> u64 {
        self.state.last_applied_index
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(rid: Option<&str>, tick: u64, did: Option<&str>, cmd: CoordCommand) -> ReplicatedCommand {
        ReplicatedCommand {
            request_id: rid.map(str::to_owned),
            leader_tick: Some(tick),
            principal_did: did.map(str::to_owned),
            cmd,
        }
    }

    #[test]
    fn request_id_dedup_isolates_principals_and_detects_conflicts() {
        let mut sm = CoordinationStateMachine::new();
        let cas = env(
            Some("req-cas-1"),
            100,
            Some("did:key:alice"),
            CoordCommand::KvCas { key: "k".into(), value: "v1".into(), expected_version: 0 },
        );
        let (idx1, out1) = sm.apply_replicated(1, 1, cas.clone());
        assert_eq!((idx1, out1.clone()), (1, CoordOutput::KvCas { outcome: KvCasOutcome::Applied, version: Some(1) }));
        // Exact retry returns original (idx, out) without re-executing.
        assert_eq!(sm.apply_replicated(2, 1, cas), (1, out1));
        assert_eq!(sm.kv_get("k").unwrap().version, 1);

        // Two distinct principals reusing the same request_id do not collide.
        for (i, tid) in [(3, "t-a"), (4, "t-b")] {
            sm.apply_replicated(i, 1, env(None, 100, None, CoordCommand::TaskEnqueue { task_id: tid.into(), queue: "q".into(), payload: "p".into() }));
        }
        let (_, ca) = sm.apply_replicated(5, 1, env(Some("c1"), 100, Some("did:key:wA"), CoordCommand::TaskClaim { queue: "q".into(), worker_did: "did:key:wA".into(), ttl_ticks: 50, now_tick: 0 }));
        let (_, cb) = sm.apply_replicated(6, 1, env(Some("c1"), 100, Some("did:key:wB"), CoordCommand::TaskClaim { queue: "q".into(), worker_did: "did:key:wB".into(), ttl_ticks: 50, now_tick: 0 }));
        assert!(matches!(ca, CoordOutput::TaskClaim { task_id: Some(ref t), .. } if t == "t-a"));
        assert!(matches!(cb, CoordOutput::TaskClaim { task_id: Some(ref t), .. } if t == "t-b"));

        // Same principal reusing "c1" for a different command returns RequestIdConflict.
        let (_, conf) = sm.apply_replicated(7, 1, env(Some("c1"), 100, Some("did:key:wA"), CoordCommand::KvPut { key: "x".into(), value: "y".into() }));
        assert_eq!(conf, CoordOutput::RequestIdConflict { request_id: "c1".into() });

        // Late TaskAck/TaskFail at leader_tick >= 150 advances clock_tick and rejects stale claim.
        let tok_a = sm.task_get("t-a").unwrap().fencing_token;
        let (_, late_ack) = sm.apply_replicated(8, 1, env(None, 150, Some("did:key:wA"), CoordCommand::TaskAck { task_id: "t-a".into(), worker_did: "did:key:wA".into(), fencing_token: tok_a, now_tick: 0, result: "late".into() }));
        let (_, late_fail) = sm.apply_replicated(9, 1, env(None, 151, Some("did:key:wA"), CoordCommand::TaskFail { task_id: "t-a".into(), worker_did: "did:key:wA".into(), fencing_token: tok_a, now_tick: 0, error: "err".into() }));
        assert_eq!(late_ack, CoordOutput::TaskAck { outcome: TaskOutcome::StaleToken });
        assert_eq!(late_fail, CoordOutput::TaskFail { outcome: TaskOutcome::StaleToken });
    }

    #[test]
    fn principal_enforcement_and_monotonic_leader_clock() {
        let mut sm = CoordinationStateMachine::new();
        // Spoofed actor DID & empty principal DID are both rejected.
        let (_, spoof) = sm.apply_replicated(1, 1, env(Some("r1"), 500, Some("did:key:alice"), CoordCommand::LockAcquire { name: "l".into(), holder_did: "did:key:bob".into(), ttl_ticks: 50, now_tick: 0 }));
        let (_, empty) = sm.apply_replicated(2, 1, env(None, 500, Some(""), CoordCommand::LockAcquire { name: "l".into(), holder_did: "".into(), ttl_ticks: 50, now_tick: 0 }));
        assert!(matches!(spoof, CoordOutput::UnauthorizedPrincipal { .. }));
        assert!(matches!(empty, CoordOutput::UnauthorizedPrincipal { .. }));
        assert!(sm.lease_get("l").is_none());

        // Valid acquire advances clock to 500; regressed leader tick (100 < 500) cannot move clock back.
        let (_, acq) = sm.apply_replicated(3, 1, env(None, 500, Some("did:key:alice"), CoordCommand::LockAcquire { name: "l".into(), holder_did: "did:key:alice".into(), ttl_ticks: 50, now_tick: 0 }));
        let (_, blk) = sm.apply_replicated(4, 2, env(None, 100, Some("did:key:bob"), CoordCommand::LockAcquire { name: "l".into(), holder_did: "did:key:bob".into(), ttl_ticks: 50, now_tick: 0 }));
        assert!(matches!(acq, CoordOutput::LockAcquire { outcome: LeaseOutcome::Acquired, expires_at_tick: 550, .. }));
        assert!(matches!(blk, CoordOutput::LockAcquire { outcome: LeaseOutcome::AlreadyHeld, .. }));
        assert_eq!(sm.state().clock_tick, 500);
    }

    #[test]
    fn lifecycle_pruning_bounds_terminal_tasks_expired_leases_barriers_and_votes() {
        let mut sm = CoordinationStateMachine::new();
        let mut idx = 1u64;

        // Keep 1 pending task plus MAX_TERMINAL_TASKS + 20 completed tasks -> active preserved, terminal capped.
        sm.apply(idx, 1, CoordCommand::TaskEnqueue { task_id: "pending-keep".into(), queue: "keep".into(), payload: "p".into() });
        idx += 1;
        for i in 0..(MAX_TERMINAL_TASKS + 20) {
            let tid = format!("t-{i}");
            sm.apply(idx, 1, CoordCommand::TaskEnqueue { task_id: tid.clone(), queue: "q".into(), payload: "p".into() });
            idx += 1;
            let CoordOutput::TaskClaim { fencing_token, .. } = sm.apply(
                idx,
                1,
                CoordCommand::TaskClaim { queue: "q".into(), worker_did: "did:key:w".into(), ttl_ticks: 100, now_tick: 10 },
            ) else {
                panic!("expected claim");
            };
            idx += 1;
            sm.apply(idx, 1, CoordCommand::TaskAck { task_id: tid, worker_did: "did:key:w".into(), fencing_token, now_tick: 11, result: "ok".into() });
            idx += 1;
        }
        assert!(sm.task_get("pending-keep").is_some());
        assert_eq!(sm.state().tasks.len(), 1 + MAX_TERMINAL_TASKS);
        let pruned_tasks = sm.drain_pruned_views();
        assert_eq!(pruned_tasks.task_ids.len(), 20);
        assert_eq!(pruned_tasks.task_ids[0], "t-0");

        // Acquire MAX_EXPIRED_LEASES + 15 short leases, then advance clock past expiry + acquire 1 live lease.
        for i in 0..(MAX_EXPIRED_LEASES + 15) {
            sm.apply(idx, 1, CoordCommand::LockAcquire { name: format!("l-{i:04}"), holder_did: "did:key:a".into(), ttl_ticks: 10, now_tick: 20 });
            idx += 1;
        }
        let max_tok_before = sm.state().max_fencing_token;
        sm.apply(idx, 1, CoordCommand::LockAcquire { name: "live-lock".into(), holder_did: "did:key:a".into(), ttl_ticks: 500, now_tick: 100 });
        idx += 1;
        assert!(sm.lease_get("live-lock").is_some());
        assert_eq!(sm.state().leases.len(), 1 + MAX_EXPIRED_LEASES);
        assert!(sm.state().max_fencing_token > max_tok_before);
        let pruned_leases = sm.drain_pruned_views();
        assert_eq!(pruned_leases.lease_names.len(), 15);

        // Released barriers & decided votes stay capped while open ones are preserved.
        sm.apply(idx, 1, CoordCommand::BarrierArrive { name: "open-b".into(), participant_did: "did:key:a".into(), payload: "".into(), required_count: 3 });
        idx += 1;
        for i in 0..(MAX_RELEASED_BARRIERS + 10) {
            sm.apply(idx, 1, CoordCommand::BarrierArrive { name: format!("b-{i}"), participant_did: "did:key:a".into(), payload: "".into(), required_count: 1 });
            idx += 1;
        }
        assert_eq!(sm.state().barriers.len(), 1 + MAX_RELEASED_BARRIERS);

        sm.apply(idx, 1, CoordCommand::VotePropose { proposal_id: "open-v".into(), proposer_did: "did:key:a".into(), threshold: 3, payload: "".into() });
        idx += 1;
        for i in 0..(MAX_DECIDED_VOTES + 10) {
            let pid = format!("v-{i}");
            sm.apply(idx, 1, CoordCommand::VotePropose { proposal_id: pid.clone(), proposer_did: "did:key:a".into(), threshold: 1, payload: "".into() });
            idx += 1;
            sm.apply(idx, 1, CoordCommand::VoteCast { proposal_id: pid, voter_did: "did:key:a".into(), approve: true });
            idx += 1;
        }
        assert_eq!(sm.state().votes.len(), 1 + MAX_DECIDED_VOTES);
    }

    #[test]
    fn next_token_and_task_attempts_saturate_without_panic_at_u64_max() {
        assert_eq!(next_token(0, u64::MAX), u64::MAX);
        assert_eq!(next_token(u64::MAX, u64::MAX), u64::MAX);
        assert_eq!(next_token(5, 3), 5);
        assert_eq!(next_token(3, 5), 6);

        let mut state = CoordState {
            max_fencing_token: u64::MAX,
            tasks: vec![TaskEntry {
                task_id: "t-max".into(),
                queue: "q".into(),
                payload: String::new(),
                status: TaskStatus::Pending,
                holder_did: None,
                fencing_token: 0,
                lease_expires_at_tick: 0,
                attempts: u64::MAX,
                result: String::new(),
            }],
            ..CoordState::default()
        };
        let (outcome, tid, token) = apply_task_claim(&mut state, 0, "q", "did:key:w", 10, 1);
        assert_eq!(outcome, TaskOutcome::Claimed);
        assert_eq!(tid.as_deref(), Some("t-max"));
        assert_eq!(token, u64::MAX);
        assert_eq!(state.tasks[0].attempts, u64::MAX);
    }
}
