use std::fmt::Debug;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::node::{
    sha256_hex, DEFAULT_MAX_APPEND_BYTES, DEFAULT_MAX_ENTRIES_PER_APPEND,
    DEFAULT_SNAPSHOT_CHUNK_BYTES, MAX_SNAPSHOT_CHUNK_BYTES,
};

/// Maximum deduplication receipts retained in `CoordState` (snapshotted across failover).
pub const MAX_DEDUP_ENTRIES: usize = 16_384;

/// Maximum lease/task TTL (10 years in milliseconds), ensuring `now_tick + ttl_ticks`
/// stays well below `i64::MAX` (GraphQL `Int` range) and never saturates `u64::MAX`.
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

/// Snapshotted deduplication receipt for idempotent command retries across leader failovers.
/// Scoped by `(request_id, principal_did)` with `cmd_sha256` verification so different
/// principals or mismatched commands can never collide or leak another caller's output.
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
    KvPut {
        key: String,
        value: String,
    },
    KvCas {
        key: String,
        value: String,
        expected_version: u64,
    },
    KvDelete {
        key: String,
        expected_version: Option<u64>,
    },
    LockAcquire {
        name: String,
        holder_did: String,
        ttl_ticks: u64,
        #[serde(default)]
        now_tick: u64,
    },
    LockRenew {
        name: String,
        holder_did: String,
        fencing_token: u64,
        ttl_ticks: u64,
        #[serde(default)]
        now_tick: u64,
    },
    LockRelease {
        name: String,
        holder_did: String,
        fencing_token: u64,
    },
    TaskEnqueue {
        task_id: String,
        queue: String,
        payload: String,
    },
    TaskClaim {
        queue: String,
        worker_did: String,
        ttl_ticks: u64,
        #[serde(default)]
        now_tick: u64,
    },
    TaskHeartbeat {
        task_id: String,
        worker_did: String,
        fencing_token: u64,
        ttl_ticks: u64,
        #[serde(default)]
        now_tick: u64,
    },
    TaskAck {
        task_id: String,
        worker_did: String,
        fencing_token: u64,
        #[serde(default)]
        now_tick: u64,
        #[serde(default)]
        result: String,
    },
    TaskNack {
        task_id: String,
        worker_did: String,
        fencing_token: u64,
        #[serde(default)]
        now_tick: u64,
    },
    TaskFail {
        task_id: String,
        worker_did: String,
        fencing_token: u64,
        #[serde(default)]
        now_tick: u64,
        #[serde(default)]
        error: String,
    },
    BarrierArrive {
        name: String,
        participant_did: String,
        payload: String,
        required_count: u64,
    },
    VotePropose {
        proposal_id: String,
        proposer_did: String,
        threshold: u64,
        payload: String,
    },
    VoteCast {
        proposal_id: String,
        voter_did: String,
        approve: bool,
    },
    GroupTune {
        #[serde(flatten)]
        tuning: GroupTuning,
    },
}

impl CoordCommand {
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

    pub fn actor_did(&self) -> Option<&str> {
        match self {
            Self::LockAcquire { holder_did, .. }
            | Self::LockRenew { holder_did, .. }
            | Self::LockRelease { holder_did, .. } => Some(holder_did.as_str()),
            Self::TaskClaim { worker_did, .. }
            | Self::TaskHeartbeat { worker_did, .. }
            | Self::TaskAck { worker_did, .. }
            | Self::TaskNack { worker_did, .. }
            | Self::TaskFail { worker_did, .. } => Some(worker_did.as_str()),
            Self::BarrierArrive {
                participant_did, ..
            } => Some(participant_did.as_str()),
            Self::VotePropose { proposer_did, .. } => Some(proposer_did.as_str()),
            Self::VoteCast { voter_did, .. } => Some(voter_did.as_str()),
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
            Self::BarrierArrive {
                participant_did, ..
            } => Some(participant_did),
            Self::VotePropose { proposer_did, .. } => Some(proposer_did),
            Self::VoteCast { voter_did, .. } => Some(voter_did),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CoordOutput {
    UnauthorizedPrincipal {
        expected: String,
        claimed: String,
    },
    RequestIdConflict {
        request_id: String,
    },
    KvPut {
        version: u64,
    },
    KvCas {
        outcome: KvCasOutcome,
        version: Option<u64>,
    },
    KvDelete {
        deleted: bool,
    },
    LockAcquire {
        outcome: LeaseOutcome,
        fencing_token: u64,
        expires_at_tick: u64,
    },
    LockRenew {
        outcome: LeaseOutcome,
        expires_at_tick: u64,
    },
    LockRelease {
        outcome: LeaseOutcome,
    },
    TaskEnqueue {
        outcome: TaskOutcome,
        task_id: String,
    },
    TaskClaim {
        outcome: TaskOutcome,
        task_id: Option<String>,
        payload: Option<String>,
        fencing_token: u64,
        expires_at_tick: u64,
        attempts: u64,
    },
    TaskHeartbeat {
        outcome: TaskOutcome,
        expires_at_tick: u64,
    },
    TaskAck {
        outcome: TaskOutcome,
    },
    TaskNack {
        outcome: TaskOutcome,
    },
    TaskFail {
        outcome: TaskOutcome,
    },
    BarrierArrive {
        released: bool,
        arrived: u64,
        required: u64,
        coordinator_did: Option<String>,
    },
    VotePropose {
        created: bool,
    },
    VoteCast {
        found: bool,
        decided: bool,
        approved: bool,
        yes_count: u64,
        threshold: u64,
    },
    GroupTune {
        outcome: GroupTuneOutcome,
        tuning: GroupTuning,
    },
}

/// Lean owner: `CoordinationSM.advanceClock`.
pub fn advance_clock(current_tick: u64, stamped_tick: u64) -> u64 {
    current_tick.max(stamped_tick)
}

/// Lean owner: `CoordinationSM.nextToken`.
pub fn next_token(commit_index: u64, max_token: u64) -> u64 {
    if commit_index > max_token {
        commit_index
    } else {
        max_token + 1
    }
}

/// Lean owner: `CoordinationSM.applyKvCas`.
pub fn apply_kv_cas(
    state: &CoordState,
    commit_index: u64,
    key: &str,
    value: &str,
    expected_version: u64,
) -> (CoordState, KvCasOutcome) {
    let existing = state.kv.iter().find(|e| e.key == key);
    let ok = match existing {
        None => expected_version == 0,
        Some(e) => expected_version == e.version,
    };
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    if !ok {
        return (next, KvCasOutcome::VersionMismatch);
    }
    next.kv.retain(|e| e.key != key);
    next.kv.push(KvEntry {
        key: key.to_owned(),
        value: value.to_owned(),
        version: commit_index,
    });
    (next, KvCasOutcome::Applied)
}

/// Lean owner: `CoordinationSM.applyLockAcquire`.
pub fn apply_lock_acquire(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (CoordState, LeaseOutcome, u64) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    let blocked = state
        .leases
        .iter()
        .find(|l| l.name == name)
        .is_some_and(|l| l.expires_at_tick > now_tick);
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    next.clock_tick = now_tick;
    if blocked {
        return (next, LeaseOutcome::AlreadyHeld, 0);
    }
    let token = next_token(commit_index, state.max_fencing_token);
    next.max_fencing_token = token;
    next.leases.retain(|l| l.name != name);
    next.leases.push(LeaseEntry {
        name: name.to_owned(),
        holder_did: holder_did.to_owned(),
        fencing_token: token,
        expires_at_tick: now_tick.saturating_add(ttl_ticks),
    });
    (next, LeaseOutcome::Acquired, token)
}

/// Lean owner: `CoordinationSM.applyLockRenew`.
pub fn apply_lock_renew(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    fencing_token: u64,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (CoordState, LeaseOutcome) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    next.clock_tick = now_tick;
    let Some(existing) = state.leases.iter().find(|l| l.name == name).cloned() else {
        return (next, LeaseOutcome::NotFound);
    };
    if existing.expires_at_tick <= now_tick
        || existing.holder_did != holder_did
        || existing.fencing_token != fencing_token
    {
        return (next, LeaseOutcome::NotHolderOrStaleToken);
    }
    next.leases.retain(|l| l.name != name);
    next.leases.push(LeaseEntry {
        expires_at_tick: now_tick.saturating_add(ttl_ticks),
        ..existing
    });
    (next, LeaseOutcome::Renewed)
}

/// Lean owner: `CoordinationSM.applyLockRelease`.
pub fn apply_lock_release(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    fencing_token: u64,
) -> (CoordState, LeaseOutcome) {
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    let Some(existing) = state.leases.iter().find(|l| l.name == name) else {
        return (next, LeaseOutcome::NotFound);
    };
    if existing.holder_did != holder_did || existing.fencing_token != fencing_token {
        return (next, LeaseOutcome::NotHolderOrStaleToken);
    }
    next.leases.retain(|l| l.name != name);
    (next, LeaseOutcome::Released)
}

/// Lean owner: `CoordinationSM.applyTaskEnqueue`.
pub fn apply_task_enqueue(
    state: &CoordState,
    commit_index: u64,
    task_id: &str,
    queue: &str,
    payload: &str,
) -> (CoordState, TaskOutcome) {
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    if state.tasks.iter().any(|t| t.task_id == task_id) {
        return (next, TaskOutcome::DuplicateTaskId);
    }
    next.tasks.push(TaskEntry {
        task_id: task_id.to_owned(),
        queue: queue.to_owned(),
        payload: payload.to_owned(),
        status: TaskStatus::Pending,
        holder_did: None,
        fencing_token: 0,
        lease_expires_at_tick: 0,
        attempts: 0,
        result: String::new(),
    });
    (next, TaskOutcome::Enqueued)
}

fn task_claimable(queue: &str, now_tick: u64, t: &TaskEntry) -> bool {
    t.queue == queue
        && (t.status == TaskStatus::Pending
            || (t.status == TaskStatus::Claimed && t.lease_expires_at_tick <= now_tick))
}

/// Lean owner: `CoordinationSM.applyTaskClaim`.
pub fn apply_task_claim(
    state: &CoordState,
    commit_index: u64,
    queue: &str,
    worker_did: &str,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (CoordState, TaskOutcome, Option<String>, u64) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    next.clock_tick = now_tick;
    let Some(pos) = next
        .tasks
        .iter()
        .position(|t| task_claimable(queue, now_tick, t))
    else {
        return (next, TaskOutcome::Empty, None, 0);
    };
    let token = next_token(commit_index, state.max_fencing_token);
    next.max_fencing_token = token;
    let t = &mut next.tasks[pos];
    t.status = TaskStatus::Claimed;
    t.holder_did = Some(worker_did.to_owned());
    t.fencing_token = token;
    t.lease_expires_at_tick = now_tick.saturating_add(ttl_ticks);
    t.attempts += 1;
    let task_id = t.task_id.clone();
    (next, TaskOutcome::Claimed, Some(task_id), token)
}

fn update_claimed_task<R: Default>(
    state: &CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    on_valid: impl FnOnce(&mut TaskEntry, u64) -> (TaskOutcome, R),
) -> (CoordState, TaskOutcome, R) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    next.clock_tick = now_tick;
    let Some(pos) = next.tasks.iter().position(|t| t.task_id == task_id) else {
        return (next, TaskOutcome::NotFound, R::default());
    };
    let t = &mut next.tasks[pos];
    match t.status {
        TaskStatus::Completed | TaskStatus::Failed => {
            (next, TaskOutcome::AlreadyTerminal, R::default())
        }
        TaskStatus::Pending => (next, TaskOutcome::StaleToken, R::default()),
        TaskStatus::Claimed => {
            if t.lease_expires_at_tick <= now_tick
                || t.holder_did.as_deref() != Some(worker_did)
                || t.fencing_token != fencing_token
            {
                return (next, TaskOutcome::StaleToken, R::default());
            }
            let (outcome, extra) = on_valid(t, now_tick);
            (next, outcome, extra)
        }
    }
}

/// Lean owner: `CoordinationSM.applyTaskAck`.
pub fn apply_task_ack(
    state: &CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    result: &str,
) -> (CoordState, TaskOutcome) {
    let (next, outcome, ()) = update_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        |t, _| {
            t.status = TaskStatus::Completed;
            t.lease_expires_at_tick = 0;
            t.result = result.to_owned();
            (TaskOutcome::Acked, ())
        },
    );
    (next, outcome)
}

/// Lean owner: `CoordinationSM.applyTaskNack`.
pub fn apply_task_nack(
    state: &CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
) -> (CoordState, TaskOutcome) {
    let (next, outcome, ()) = update_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        |t, _| {
            t.status = TaskStatus::Pending;
            t.holder_did = None;
            t.lease_expires_at_tick = 0;
            (TaskOutcome::Nacked, ())
        },
    );
    (next, outcome)
}

/// Lean owner: `CoordinationSM.applyTaskHeartbeat`.
pub fn apply_task_heartbeat(
    state: &CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (CoordState, TaskOutcome, u64) {
    update_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        |t, now_tick| {
            let exp = now_tick.saturating_add(ttl_ticks);
            t.lease_expires_at_tick = exp;
            (TaskOutcome::Claimed, exp)
        },
    )
}

/// Lean owner: `CoordinationSM.applyTaskFail`.
pub fn apply_task_fail(
    state: &CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    error: &str,
) -> (CoordState, TaskOutcome) {
    let (next, outcome, ()) = update_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        |t, _| {
            t.status = TaskStatus::Failed;
            t.lease_expires_at_tick = 0;
            t.result = error.to_owned();
            (TaskOutcome::Acked, ())
        },
    );
    (next, outcome)
}

/// Lean owner: `CoordinationSM.validateGroupTuning`.
pub fn validate_group_tuning(t: &GroupTuning) -> bool {
    (10..=5000).contains(&t.tick_ms)
        && (1..=1000).contains(&t.heartbeat_interval_ticks)
        && t.election_timeout_min_ticks >= t.heartbeat_interval_ticks.saturating_mul(3)
        && t.election_timeout_min_ticks <= 10_000
        && t.election_timeout_max_ticks > t.election_timeout_min_ticks
        && t.election_timeout_max_ticks <= 20_000
        && (16..=1_000_000).contains(&t.snapshot_threshold_entries)
        && (1..=4096).contains(&t.max_entries_per_append)
        && (1024..=1_048_576).contains(&t.max_append_bytes)
        && (256..=(MAX_SNAPSHOT_CHUNK_BYTES as u64)).contains(&t.snapshot_chunk_bytes)
}

/// Lean owner: `CoordinationSM.applyGroupTune`.
pub fn apply_group_tune(
    state: &CoordState,
    commit_index: u64,
    tuning: &GroupTuning,
) -> (CoordState, GroupTuneOutcome) {
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    if validate_group_tuning(tuning) {
        next.tuning = tuning.clone();
        (next, GroupTuneOutcome::Applied)
    } else {
        (next, GroupTuneOutcome::InvalidTuning)
    }
}

/// Lean owner: `CoordinationSM.applyBarrierArrive`.
pub fn apply_barrier_arrive(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    participant_did: &str,
    payload: &str,
    required_count: u64,
) -> (CoordState, bool) {
    let req = required_count.max(1);
    let mut entry = state
        .barriers
        .iter()
        .find(|b| b.name == name)
        .cloned()
        .unwrap_or_else(|| BarrierEntry {
            name: name.to_owned(),
            required_count: req,
            arrivals: Vec::new(),
            released: false,
            coordinator_did: None,
        });
    if !entry
        .arrivals
        .iter()
        .any(|a| a.participant_did == participant_did)
    {
        entry.arrivals.push(BarrierArrival {
            participant_did: participant_did.to_owned(),
            payload: payload.to_owned(),
        });
    }
    entry.released = entry.released || (entry.arrivals.len() as u64) >= entry.required_count;
    if entry.coordinator_did.is_none() && entry.released {
        entry.coordinator_did = entry.arrivals.first().map(|a| a.participant_did.clone());
    }
    let released = entry.released;
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    next.barriers.retain(|b| b.name != name);
    next.barriers.push(entry);
    (next, released)
}

#[derive(Debug, Clone, Default)]
pub struct CoordinationStateMachine {
    state: CoordState,
}

impl CoordinationStateMachine {
    pub fn new() -> Self {
        Self::default()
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

    pub fn task_list(&self, queue: Option<&str>) -> Vec<TaskEntry> {
        self.state
            .tasks
            .iter()
            .filter(|t| queue.is_none_or(|q| t.queue == q))
            .cloned()
            .collect()
    }

    pub fn barrier_get(&self, name: &str) -> Option<&BarrierEntry> {
        self.state.barriers.iter().find(|b| b.name == name)
    }

    pub fn vote_get(&self, proposal_id: &str) -> Option<&VoteProposal> {
        self.state
            .votes
            .iter()
            .find(|v| v.proposal_id == proposal_id)
    }

    /// Apply a `ReplicatedCommand` with:
    /// 1. Snapshotted `(request_id, principal_did)` deduplication with `cmd_sha256` verification
    /// 2. Leader-stamped monotonic `leader_tick` override (clamped by `advance_clock`)
    /// 3. Authenticated `principal_did` enforcement on holder/worker/participant/proposer/voter fields.
    pub fn apply_replicated(
        &mut self,
        index: u64,
        term: u64,
        envelope: ReplicatedCommand,
    ) -> (u64, CoordOutput) {
        // Normalize volatile `now_tick` before hashing so retries with fresh local clocks
        // still match their original idempotency receipt.
        let mut normalized = envelope.cmd.clone();
        if let Some(tick) = normalized.now_tick_mut() {
            *tick = 0;
        }
        let cmd_sha256 = sha256_hex(&serde_json::to_vec(&normalized).unwrap_or_default());
        if let Some(ref rid) = envelope.request_id {
            if let Some(existing) = self
                .state
                .dedup
                .iter()
                .find(|d| d.request_id == *rid && d.principal_did == envelope.principal_did)
            {
                if existing.cmd_sha256 != cmd_sha256 {
                    self.advance_applied(index);
                    return (
                        index,
                        CoordOutput::RequestIdConflict {
                            request_id: rid.clone(),
                        },
                    );
                }
                if let Ok(prev_out) = serde_json::from_str::<CoordOutput>(&existing.outcome) {
                    let prev_idx = existing.commit_index;
                    self.advance_applied(index);
                    return (prev_idx, prev_out);
                }
            }
        }

        if index <= self.state.last_applied_index {
            return (index, self.apply(index, term, envelope.cmd));
        }

        // Enforce authenticated principal binding if present on the envelope.
        // Reject empty principals on actor-bound commands so unstamped writes can never spoof `""`.
        if let Some(ref principal) = envelope.principal_did {
            if let Some(c) = envelope.cmd.actor_did() {
                if principal.is_empty() || c != principal {
                    self.advance_applied(index);
                    let out = CoordOutput::UnauthorizedPrincipal {
                        expected: principal.clone(),
                        claimed: c.to_owned(),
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

        // Apply leader-stamped monotonic tick override when provided.
        let mut cmd = envelope.cmd;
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
            self.state.dedup.push(DedupEntry {
                request_id: rid,
                principal_did,
                cmd_sha256,
                commit_index: index,
                outcome,
            });
            if self.state.dedup.len() > MAX_DEDUP_ENTRIES {
                let excess = self.state.dedup.len() - MAX_DEDUP_ENTRIES;
                self.state.dedup.drain(0..excess);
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
            return match command {
                CoordCommand::KvPut { .. } => CoordOutput::KvPut { version: index },
                CoordCommand::KvCas { .. } => CoordOutput::KvCas {
                    outcome: KvCasOutcome::VersionMismatch,
                    version: None,
                },
                CoordCommand::KvDelete { .. } => CoordOutput::KvDelete { deleted: false },
                CoordCommand::LockAcquire { .. } => CoordOutput::LockAcquire {
                    outcome: LeaseOutcome::AlreadyHeld,
                    fencing_token: 0,
                    expires_at_tick: 0,
                },
                CoordCommand::LockRenew { .. } => CoordOutput::LockRenew {
                    outcome: LeaseOutcome::NotHolderOrStaleToken,
                    expires_at_tick: 0,
                },
                CoordCommand::LockRelease { .. } => CoordOutput::LockRelease {
                    outcome: LeaseOutcome::NotFound,
                },
                CoordCommand::TaskEnqueue { task_id, .. } => CoordOutput::TaskEnqueue {
                    outcome: TaskOutcome::DuplicateTaskId,
                    task_id,
                },
                CoordCommand::TaskClaim { .. } => CoordOutput::TaskClaim {
                    outcome: TaskOutcome::Empty,
                    task_id: None,
                    payload: None,
                    fencing_token: 0,
                    expires_at_tick: 0,
                    attempts: 0,
                },
                CoordCommand::TaskHeartbeat { .. } => CoordOutput::TaskHeartbeat {
                    outcome: TaskOutcome::StaleToken,
                    expires_at_tick: 0,
                },
                CoordCommand::TaskAck { .. } => CoordOutput::TaskAck {
                    outcome: TaskOutcome::StaleToken,
                },
                CoordCommand::TaskNack { .. } => CoordOutput::TaskNack {
                    outcome: TaskOutcome::StaleToken,
                },
                CoordCommand::TaskFail { .. } => CoordOutput::TaskFail {
                    outcome: TaskOutcome::StaleToken,
                },
                CoordCommand::BarrierArrive { name, .. } => {
                    let b = self.barrier_get(&name);
                    CoordOutput::BarrierArrive {
                        released: b.is_some_and(|x| x.released),
                        arrived: b.map_or(0, |x| x.arrivals.len() as u64),
                        required: b.map_or(0, |x| x.required_count),
                        coordinator_did: b.and_then(|x| x.coordinator_did.clone()),
                    }
                }
                CoordCommand::VotePropose { .. } => CoordOutput::VotePropose { created: false },
                CoordCommand::VoteCast { proposal_id, .. } => {
                    let v = self.vote_get(&proposal_id);
                    CoordOutput::VoteCast {
                        found: v.is_some(),
                        decided: v.is_some_and(|x| x.decided),
                        approved: v.is_some_and(|x| x.approved),
                        yes_count: v.map_or(0, |x| {
                            x.ballots.iter().filter(|b| b.approve).count() as u64
                        }),
                        threshold: v.map_or(0, |x| x.threshold),
                    }
                }
                CoordCommand::GroupTune { .. } => CoordOutput::GroupTune {
                    outcome: GroupTuneOutcome::InvalidTuning,
                    tuning: self.state.tuning.clone(),
                },
            };
        }

        match command {
            CoordCommand::KvPut { key, value } => {
                self.state.last_applied_index = index;
                self.state.kv.retain(|e| e.key != key);
                self.state.kv.push(KvEntry {
                    key,
                    value,
                    version: index,
                });
                CoordOutput::KvPut { version: index }
            }
            CoordCommand::KvCas {
                key,
                value,
                expected_version,
            } => {
                let (next, outcome) =
                    apply_kv_cas(&self.state, index, &key, &value, expected_version);
                self.state = next;
                CoordOutput::KvCas {
                    outcome,
                    version: (outcome == KvCasOutcome::Applied).then_some(index),
                }
            }
            CoordCommand::KvDelete {
                key,
                expected_version,
            } => {
                self.state.last_applied_index = index;
                let matches = self
                    .state
                    .kv
                    .iter()
                    .find(|e| e.key == key)
                    .is_some_and(|e| expected_version.is_none_or(|v| v == e.version));
                if matches {
                    self.state.kv.retain(|e| e.key != key);
                }
                CoordOutput::KvDelete { deleted: matches }
            }
            CoordCommand::LockAcquire {
                name,
                holder_did,
                ttl_ticks,
                now_tick,
            } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let (next, outcome, fencing_token) =
                    apply_lock_acquire(&self.state, index, &name, &holder_did, ttl, now_tick);
                let expires_at_tick = if outcome == LeaseOutcome::Acquired {
                    next.clock_tick.saturating_add(ttl)
                } else {
                    0
                };
                self.state = next;
                CoordOutput::LockAcquire {
                    outcome,
                    fencing_token,
                    expires_at_tick,
                }
            }
            CoordCommand::LockRenew {
                name,
                holder_did,
                fencing_token,
                ttl_ticks,
                now_tick,
            } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let (next, outcome) = apply_lock_renew(
                    &self.state,
                    index,
                    &name,
                    &holder_did,
                    fencing_token,
                    ttl,
                    now_tick,
                );
                let expires_at_tick = if outcome == LeaseOutcome::Renewed {
                    next.clock_tick.saturating_add(ttl)
                } else {
                    0
                };
                self.state = next;
                CoordOutput::LockRenew {
                    outcome,
                    expires_at_tick,
                }
            }
            CoordCommand::LockRelease {
                name,
                holder_did,
                fencing_token,
            } => {
                let (next, outcome) =
                    apply_lock_release(&self.state, index, &name, &holder_did, fencing_token);
                self.state = next;
                CoordOutput::LockRelease { outcome }
            }
            CoordCommand::TaskEnqueue {
                task_id,
                queue,
                payload,
            } => {
                let (next, outcome) =
                    apply_task_enqueue(&self.state, index, &task_id, &queue, &payload);
                self.state = next;
                CoordOutput::TaskEnqueue { outcome, task_id }
            }
            CoordCommand::TaskClaim {
                queue,
                worker_did,
                ttl_ticks,
                now_tick,
            } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let (next, outcome, task_id, fencing_token) =
                    apply_task_claim(&self.state, index, &queue, &worker_did, ttl, now_tick);
                let (payload, expires_at_tick, attempts) = match &task_id {
                    Some(tid) => next
                        .tasks
                        .iter()
                        .find(|t| t.task_id == *tid)
                        .map_or((None, 0, 0), |t| {
                            (Some(t.payload.clone()), t.lease_expires_at_tick, t.attempts)
                        }),
                    None => (None, 0, 0),
                };
                self.state = next;
                CoordOutput::TaskClaim {
                    outcome,
                    task_id,
                    payload,
                    fencing_token,
                    expires_at_tick,
                    attempts,
                }
            }
            CoordCommand::TaskHeartbeat {
                task_id,
                worker_did,
                fencing_token,
                ttl_ticks,
                now_tick,
            } => {
                let ttl = ttl_ticks.min(MAX_TTL_TICKS);
                let (next, outcome, expires_at_tick) = apply_task_heartbeat(
                    &self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    ttl,
                    now_tick,
                );
                self.state = next;
                CoordOutput::TaskHeartbeat {
                    outcome,
                    expires_at_tick,
                }
            }
            CoordCommand::TaskAck {
                task_id,
                worker_did,
                fencing_token,
                now_tick,
                result,
            } => {
                let (next, outcome) = apply_task_ack(
                    &self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    now_tick,
                    &result,
                );
                self.state = next;
                CoordOutput::TaskAck { outcome }
            }
            CoordCommand::TaskNack {
                task_id,
                worker_did,
                fencing_token,
                now_tick,
            } => {
                let (next, outcome) = apply_task_nack(
                    &self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    now_tick,
                );
                self.state = next;
                CoordOutput::TaskNack { outcome }
            }
            CoordCommand::TaskFail {
                task_id,
                worker_did,
                fencing_token,
                now_tick,
                error,
            } => {
                let (next, outcome) = apply_task_fail(
                    &self.state,
                    index,
                    &task_id,
                    &worker_did,
                    fencing_token,
                    now_tick,
                    &error,
                );
                self.state = next;
                CoordOutput::TaskFail { outcome }
            }
            CoordCommand::BarrierArrive {
                name,
                participant_did,
                payload,
                required_count,
            } => {
                let (next, released) = apply_barrier_arrive(
                    &self.state,
                    index,
                    &name,
                    &participant_did,
                    &payload,
                    required_count,
                );
                self.state = next;
                let b = self.barrier_get(&name).expect("barrier just updated");
                CoordOutput::BarrierArrive {
                    released,
                    arrived: b.arrivals.len() as u64,
                    required: b.required_count,
                    coordinator_did: b.coordinator_did.clone(),
                }
            }
            CoordCommand::VotePropose {
                proposal_id,
                proposer_did,
                threshold,
                payload,
            } => {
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
            CoordCommand::VoteCast {
                proposal_id,
                voter_did,
                approve,
            } => {
                self.state.last_applied_index = index;
                let Some(proposal) = self
                    .state
                    .votes
                    .iter_mut()
                    .find(|v| v.proposal_id == proposal_id)
                else {
                    return CoordOutput::VoteCast {
                        found: false,
                        decided: false,
                        approved: false,
                        yes_count: 0,
                        threshold: 0,
                    };
                };
                if !proposal.decided && !proposal.ballots.iter().any(|b| b.voter_did == voter_did) {
                    proposal.ballots.push(VoteBallot { voter_did, approve });
                    let yes_count = proposal.ballots.iter().filter(|b| b.approve).count() as u64;
                    if yes_count >= proposal.threshold {
                        proposal.decided = true;
                        proposal.approved = true;
                    }
                }
                let yes_count = proposal.ballots.iter().filter(|b| b.approve).count() as u64;
                CoordOutput::VoteCast {
                    found: true,
                    decided: proposal.decided,
                    approved: proposal.approved,
                    yes_count,
                    threshold: proposal.threshold,
                }
            }
            CoordCommand::GroupTune { tuning } => {
                let (next, outcome) = apply_group_tune(&self.state, index, &tuning);
                let active = next.tuning.clone();
                self.state = next;
                CoordOutput::GroupTune {
                    outcome,
                    tuning: active,
                }
            }
        }
    }

    fn snapshot(&self) -> Self::Snapshot {
        self.state.clone()
    }

    fn restore(&mut self, snapshot: Self::Snapshot) {
        self.state = snapshot;
    }

    fn last_applied(&self) -> u64 {
        self.state.last_applied_index
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_id_dedup_returns_original_result_without_reexecuting() {
        let mut sm = CoordinationStateMachine::new();
        let env = ReplicatedCommand {
            request_id: Some("req-cas-1".into()),
            leader_tick: Some(100),
            principal_did: Some("did:key:alice".into()),
            cmd: CoordCommand::KvCas {
                key: "k".into(),
                value: "v1".into(),
                expected_version: 0,
            },
        };
        let (idx1, out1) = sm.apply_replicated(1, 1, env.clone());
        assert_eq!(idx1, 1);
        assert_eq!(
            out1,
            CoordOutput::KvCas {
                outcome: KvCasOutcome::Applied,
                version: Some(1),
            }
        );

        // Retrying the exact same request_id at a later log index returns the original
        // Applied result instead of failing with VersionMismatch!
        let (idx2, out2) = sm.apply_replicated(2, 1, env);
        assert_eq!(idx2, 1);
        assert_eq!(out2, out1);
        assert_eq!(sm.state().last_applied_index, 2);
        assert_eq!(sm.kv_get("k").unwrap().version, 1);
    }

    #[test]
    fn principal_did_mismatch_is_rejected_and_clocks_never_regress() {
        let mut sm = CoordinationStateMachine::new();
        // Spoofed worker DID must be rejected
        let (_, out) = sm.apply_replicated(
            1,
            1,
            ReplicatedCommand {
                request_id: Some("req-spoof".into()),
                leader_tick: Some(500),
                principal_did: Some("did:key:alice".into()),
                cmd: CoordCommand::LockAcquire {
                    name: "l".into(),
                    holder_did: "did:key:bob".into(),
                    ttl_ticks: 100,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(out, CoordOutput::UnauthorizedPrincipal { .. }));
        assert!(sm.lease_get("l").is_none());

        // Leader tick advances clock to 500
        let (_, acq) = sm.apply_replicated(
            2,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(500),
                principal_did: Some("did:key:alice".into()),
                cmd: CoordCommand::LockAcquire {
                    name: "l".into(),
                    holder_did: "did:key:alice".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(
            acq,
            CoordOutput::LockAcquire {
                outcome: LeaseOutcome::Acquired,
                expires_at_tick: 550,
                ..
            }
        ));
        assert_eq!(sm.state().clock_tick, 500);

        // A new leader with a regressed wall clock (100 < 500) cannot move state clock backward
        let (_, acq2) = sm.apply_replicated(
            3,
            2,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(100),
                principal_did: Some("did:key:bob".into()),
                cmd: CoordCommand::LockAcquire {
                    name: "l".into(),
                    holder_did: "did:key:bob".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(
            acq2,
            CoordOutput::LockAcquire {
                outcome: LeaseOutcome::AlreadyHeld,
                ..
            }
        ));
        assert_eq!(sm.state().clock_tick, 500);
    }

    #[test]
    fn durable_task_queue_fencing_reclaim_nack_and_fail_lifecycle() {
        let mut sm = CoordinationStateMachine::new();

        // Enqueue task-1
        let (_, enq) = sm.apply_replicated(
            1,
            1,
            ReplicatedCommand {
                request_id: Some("enq-1".into()),
                leader_tick: Some(100),
                principal_did: None,
                cmd: CoordCommand::TaskEnqueue {
                    task_id: "task-1".into(),
                    queue: "amygdala".into(),
                    payload: "{\"job\":\"summarize\"}".into(),
                },
            },
        );
        assert_eq!(
            enq,
            CoordOutput::TaskEnqueue {
                outcome: TaskOutcome::Enqueued,
                task_id: "task-1".into(),
            }
        );

        // Worker 1 claims task-1 with lease until 150
        let (_, claim1) = sm.apply_replicated(
            2,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(100),
                principal_did: Some("did:key:w1".into()),
                cmd: CoordCommand::TaskClaim {
                    queue: "amygdala".into(),
                    worker_did: "did:key:w1".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        let tok1 = match claim1 {
            CoordOutput::TaskClaim {
                outcome: TaskOutcome::Claimed,
                task_id: Some(ref tid),
                fencing_token,
                expires_at_tick: 150,
                attempts: 1,
                ..
            } if tid == "task-1" => fencing_token,
            other => panic!("unexpected claim1: {other:?}"),
        };

        // Worker 2 cannot steal before expiry (tick 140 < 150)
        let (_, empty) = sm.apply_replicated(
            3,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(140),
                principal_did: Some("did:key:w2".into()),
                cmd: CoordCommand::TaskClaim {
                    queue: "amygdala".into(),
                    worker_did: "did:key:w2".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(
            empty,
            CoordOutput::TaskClaim {
                outcome: TaskOutcome::Empty,
                ..
            }
        ));

        // After lease expires (tick 160 >= 150), Worker 2 reclaims with strictly higher token
        let (_, claim2) = sm.apply_replicated(
            4,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(160),
                principal_did: Some("did:key:w2".into()),
                cmd: CoordCommand::TaskClaim {
                    queue: "amygdala".into(),
                    worker_did: "did:key:w2".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        let tok2 = match claim2 {
            CoordOutput::TaskClaim {
                outcome: TaskOutcome::Claimed,
                task_id: Some(ref tid),
                fencing_token,
                attempts: 2,
                ..
            } if tid == "task-1" => fencing_token,
            other => panic!("unexpected claim2: {other:?}"),
        };
        assert!(tok2 > tok1);

        // Zombie Worker 1 tries to ack with stale token -> REJECTED!
        let (_, stale_ack) = sm.apply_replicated(
            5,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(165),
                principal_did: Some("did:key:w1".into()),
                cmd: CoordCommand::TaskAck {
                    task_id: "task-1".into(),
                    worker_did: "did:key:w1".into(),
                    fencing_token: tok1,
                    now_tick: 0,
                    result: "stale".into(),
                },
            },
        );
        assert_eq!(
            stale_ack,
            CoordOutput::TaskAck {
                outcome: TaskOutcome::StaleToken,
            }
        );

        // Worker 2 nacks -> requeued as Pending
        let (_, nack) = sm.apply_replicated(
            6,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(170),
                principal_did: Some("did:key:w2".into()),
                cmd: CoordCommand::TaskNack {
                    task_id: "task-1".into(),
                    worker_did: "did:key:w2".into(),
                    fencing_token: tok2,
                    now_tick: 0,
                },
            },
        );
        assert_eq!(
            nack,
            CoordOutput::TaskNack {
                outcome: TaskOutcome::Nacked,
            }
        );
        assert_eq!(sm.task_get("task-1").unwrap().status, TaskStatus::Pending);

        // Worker 2 reclaims with tok3 > tok2, heartbeats, then acks
        let (_, claim3) = sm.apply_replicated(
            7,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(171),
                principal_did: Some("did:key:w2".into()),
                cmd: CoordCommand::TaskClaim {
                    queue: "amygdala".into(),
                    worker_did: "did:key:w2".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        let tok3 = match claim3 {
            CoordOutput::TaskClaim {
                outcome: TaskOutcome::Claimed,
                fencing_token,
                attempts: 3,
                ..
            } => fencing_token,
            other => panic!("unexpected claim3: {other:?}"),
        };
        assert!(tok3 > tok2);

        let (_, hb) = sm.apply_replicated(
            8,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(200),
                principal_did: Some("did:key:w2".into()),
                cmd: CoordCommand::TaskHeartbeat {
                    task_id: "task-1".into(),
                    worker_did: "did:key:w2".into(),
                    fencing_token: tok3,
                    ttl_ticks: 100,
                    now_tick: 0,
                },
            },
        );
        assert_eq!(
            hb,
            CoordOutput::TaskHeartbeat {
                outcome: TaskOutcome::Claimed,
                expires_at_tick: 300,
            }
        );

        let (_, ack) = sm.apply_replicated(
            9,
            1,
            ReplicatedCommand {
                request_id: Some("ack-1".into()),
                leader_tick: Some(210),
                principal_did: Some("did:key:w2".into()),
                cmd: CoordCommand::TaskAck {
                    task_id: "task-1".into(),
                    worker_did: "did:key:w2".into(),
                    fencing_token: tok3,
                    now_tick: 0,
                    result: "done-ok".into(),
                },
            },
        );
        assert_eq!(
            ack,
            CoordOutput::TaskAck {
                outcome: TaskOutcome::Acked,
            }
        );
        let t = sm.task_get("task-1").unwrap();
        assert_eq!(t.status, TaskStatus::Completed);
        assert_eq!(t.result, "done-ok");
    }

    #[test]
    fn dedup_isolates_principals_and_detects_command_conflicts() {
        let mut sm = CoordinationStateMachine::new();
        sm.apply_replicated(
            1,
            1,
            ReplicatedCommand {
                request_id: Some("enq-a".into()),
                leader_tick: Some(100),
                principal_did: None,
                cmd: CoordCommand::TaskEnqueue {
                    task_id: "t-a".into(),
                    queue: "q".into(),
                    payload: "pa".into(),
                },
            },
        );
        sm.apply_replicated(
            2,
            1,
            ReplicatedCommand {
                request_id: Some("enq-b".into()),
                leader_tick: Some(100),
                principal_did: None,
                cmd: CoordCommand::TaskEnqueue {
                    task_id: "t-b".into(),
                    queue: "q".into(),
                    payload: "pb".into(),
                },
            },
        );

        // Worker A claims with request_id = "claim-1" -> gets t-a
        let (_, c_a) = sm.apply_replicated(
            3,
            1,
            ReplicatedCommand {
                request_id: Some("claim-1".into()),
                leader_tick: Some(100),
                principal_did: Some("did:key:wA".into()),
                cmd: CoordCommand::TaskClaim {
                    queue: "q".into(),
                    worker_did: "did:key:wA".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(
            c_a,
            CoordOutput::TaskClaim {
                task_id: Some(ref tid),
                ..
            } if tid == "t-a"
        ));

        // Worker B also uses request_id = "claim-1" -> MUST NOT receive Worker A's claim! Gets t-b!
        let (_, c_b) = sm.apply_replicated(
            4,
            1,
            ReplicatedCommand {
                request_id: Some("claim-1".into()),
                leader_tick: Some(100),
                principal_did: Some("did:key:wB".into()),
                cmd: CoordCommand::TaskClaim {
                    queue: "q".into(),
                    worker_did: "did:key:wB".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(
            c_b,
            CoordOutput::TaskClaim {
                task_id: Some(ref tid),
                ..
            } if tid == "t-b"
        ));

        // Same principal reusing "claim-1" for a DIFFERENT command returns RequestIdConflict!
        let (_, conflict) = sm.apply_replicated(
            5,
            1,
            ReplicatedCommand {
                request_id: Some("claim-1".into()),
                leader_tick: Some(100),
                principal_did: Some("did:key:wA".into()),
                cmd: CoordCommand::KvPut {
                    key: "k".into(),
                    value: "v".into(),
                },
            },
        );
        assert_eq!(
            conflict,
            CoordOutput::RequestIdConflict {
                request_id: "claim-1".into(),
            }
        );

        // Empty principal_did MUST be rejected on actor-bound commands even if actor is also "".
        let (_, empty_p) = sm.apply_replicated(
            6,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(100),
                principal_did: Some("".into()),
                cmd: CoordCommand::LockAcquire {
                    name: "l".into(),
                    holder_did: "".into(),
                    ttl_ticks: 50,
                    now_tick: 0,
                },
            },
        );
        assert!(matches!(empty_p, CoordOutput::UnauthorizedPrincipal { .. }));

        // Even WITHOUT a prior TaskHeartbeat advancing clock_tick (state.clock_tick is still 100!),
        // a late TaskAck or TaskFail with leader_tick >= 150 advances clock_tick and rejects!
        let tok_a = sm.task_get("t-a").unwrap().fencing_token;
        let (_, late_ack) = sm.apply_replicated(
            7,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(150),
                principal_did: Some("did:key:wA".into()),
                cmd: CoordCommand::TaskAck {
                    task_id: "t-a".into(),
                    worker_did: "did:key:wA".into(),
                    fencing_token: tok_a,
                    now_tick: 0,
                    result: "late".into(),
                },
            },
        );
        assert_eq!(
            late_ack,
            CoordOutput::TaskAck {
                outcome: TaskOutcome::StaleToken,
            }
        );
        let (_, late_fail) = sm.apply_replicated(
            8,
            1,
            ReplicatedCommand {
                request_id: None,
                leader_tick: Some(151),
                principal_did: Some("did:key:wA".into()),
                cmd: CoordCommand::TaskFail {
                    task_id: "t-a".into(),
                    worker_did: "did:key:wA".into(),
                    fencing_token: tok_a,
                    now_tick: 0,
                    error: "boom".into(),
                },
            },
        );
        assert_eq!(
            late_fail,
            CoordOutput::TaskFail {
                outcome: TaskOutcome::StaleToken,
            }
        );
        assert_eq!(sm.task_get("t-a").unwrap().status, TaskStatus::Claimed);
    }
}
