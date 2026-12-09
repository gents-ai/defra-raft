//! Pure Lean-owned coordination state transitions operating in place on
//! `&mut CoordState` (zero full-state/dedup-table cloning on the Raft commit hot path).
//!
//! Lean owner: `proofs/lean/DefraRaft/StateMachine/Coordination.lean`.

use crate::node::MAX_SNAPSHOT_CHUNK_BYTES;

use super::{
    BarrierArrival, BarrierEntry, CoordState, GroupTuneOutcome, GroupTuning, KvCasOutcome, KvEntry,
    LeaseEntry, LeaseOutcome, TaskEntry, TaskOutcome, TaskStatus,
};

/// Lean owner: `CoordinationSM.advanceClock`.
pub fn advance_clock(current_tick: u64, stamped_tick: u64) -> u64 {
    current_tick.max(stamped_tick)
}

/// Lean owner: `CoordinationSM.nextToken`.
pub fn next_token(commit_index: u64, max_token: u64) -> u64 {
    if commit_index > max_token {
        commit_index
    } else {
        max_token.saturating_add(1)
    }
}

/// Lean owner: `CoordinationSM.applyKvCas`.
pub fn apply_kv_cas(
    state: &mut CoordState,
    commit_index: u64,
    key: &str,
    value: &str,
    expected_version: u64,
) -> KvCasOutcome {
    state.last_applied_index = commit_index;
    let ok = match state.kv.iter().find(|e| e.key == key) {
        None => expected_version == 0,
        Some(e) => expected_version == e.version,
    };
    if !ok {
        return KvCasOutcome::VersionMismatch;
    }
    state.kv.retain(|e| e.key != key);
    state.kv.push(KvEntry {
        key: key.to_owned(),
        value: value.to_owned(),
        version: commit_index,
    });
    KvCasOutcome::Applied
}

/// Lean owner: `CoordinationSM.applyLockAcquire`.
pub fn apply_lock_acquire(
    state: &mut CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (LeaseOutcome, u64) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    state.last_applied_index = commit_index;
    state.clock_tick = now_tick;
    if state
        .leases
        .iter()
        .find(|l| l.name == name)
        .is_some_and(|l| l.expires_at_tick > now_tick)
    {
        return (LeaseOutcome::AlreadyHeld, 0);
    }
    let token = next_token(commit_index, state.max_fencing_token);
    state.max_fencing_token = token;
    state.leases.retain(|l| l.name != name);
    state.leases.push(LeaseEntry {
        name: name.to_owned(),
        holder_did: holder_did.to_owned(),
        fencing_token: token,
        expires_at_tick: now_tick.saturating_add(ttl_ticks),
    });
    (LeaseOutcome::Acquired, token)
}

/// Lean owner: `CoordinationSM.applyLockRenew`.
pub fn apply_lock_renew(
    state: &mut CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    fencing_token: u64,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> LeaseOutcome {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    state.last_applied_index = commit_index;
    state.clock_tick = now_tick;
    let Some(existing) = state.leases.iter().find(|l| l.name == name).cloned() else {
        return LeaseOutcome::NotFound;
    };
    if existing.expires_at_tick <= now_tick
        || existing.holder_did != holder_did
        || existing.fencing_token != fencing_token
    {
        return LeaseOutcome::NotHolderOrStaleToken;
    }
    state.leases.retain(|l| l.name != name);
    state.leases.push(LeaseEntry {
        expires_at_tick: now_tick.saturating_add(ttl_ticks),
        ..existing
    });
    LeaseOutcome::Renewed
}

/// Lean owner: `CoordinationSM.applyLockRelease`.
pub fn apply_lock_release(
    state: &mut CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    fencing_token: u64,
) -> LeaseOutcome {
    state.last_applied_index = commit_index;
    let Some(existing) = state.leases.iter().find(|l| l.name == name) else {
        return LeaseOutcome::NotFound;
    };
    if existing.holder_did != holder_did || existing.fencing_token != fencing_token {
        return LeaseOutcome::NotHolderOrStaleToken;
    }
    state.leases.retain(|l| l.name != name);
    LeaseOutcome::Released
}

/// Lean owner: `CoordinationSM.applyTaskEnqueue`.
pub fn apply_task_enqueue(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    queue: &str,
    payload: &str,
) -> TaskOutcome {
    state.last_applied_index = commit_index;
    if state.tasks.iter().any(|t| t.task_id == task_id) {
        return TaskOutcome::DuplicateTaskId;
    }
    state.tasks.push(TaskEntry {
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
    TaskOutcome::Enqueued
}

/// Lean owner: `CoordinationSM.applyTaskClaim`.
pub fn apply_task_claim(
    state: &mut CoordState,
    commit_index: u64,
    queue: &str,
    worker_did: &str,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (TaskOutcome, Option<String>, u64) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    state.last_applied_index = commit_index;
    state.clock_tick = now_tick;
    let Some(pos) = state.tasks.iter().position(|t| {
        t.queue == queue
            && (t.status == TaskStatus::Pending
                || (t.status == TaskStatus::Claimed && t.lease_expires_at_tick <= now_tick))
    }) else {
        return (TaskOutcome::Empty, None, 0);
    };
    let token = next_token(commit_index, state.max_fencing_token);
    state.max_fencing_token = token;
    let t = &mut state.tasks[pos];
    t.status = TaskStatus::Claimed;
    t.holder_did = Some(worker_did.to_owned());
    t.fencing_token = token;
    t.lease_expires_at_tick = now_tick.saturating_add(ttl_ticks);
    t.attempts = t.attempts.saturating_add(1);
    (TaskOutcome::Claimed, Some(t.task_id.clone()), token)
}

fn update_claimed_task<R: Default>(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    on_valid: impl FnOnce(&mut TaskEntry, u64) -> (TaskOutcome, R),
) -> (TaskOutcome, R) {
    let now_tick = advance_clock(state.clock_tick, stamped_tick);
    state.last_applied_index = commit_index;
    state.clock_tick = now_tick;
    let Some(t) = state.tasks.iter_mut().find(|t| t.task_id == task_id) else {
        return (TaskOutcome::NotFound, R::default());
    };
    match t.status {
        TaskStatus::Completed | TaskStatus::Failed => (TaskOutcome::AlreadyTerminal, R::default()),
        TaskStatus::Pending => (TaskOutcome::StaleToken, R::default()),
        TaskStatus::Claimed => {
            if t.lease_expires_at_tick <= now_tick
                || t.holder_did.as_deref() != Some(worker_did)
                || t.fencing_token != fencing_token
            {
                return (TaskOutcome::StaleToken, R::default());
            }
            on_valid(t, now_tick)
        }
    }
}

fn finish_claimed_task(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    (terminal_status, text): (TaskStatus, &str),
) -> TaskOutcome {
    update_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        |t, _| {
            t.status = terminal_status;
            t.lease_expires_at_tick = 0;
            t.result = text.to_owned();
            (TaskOutcome::Acked, ())
        },
    )
    .0
}

/// Lean owner: `CoordinationSM.applyTaskAck`.
pub fn apply_task_ack(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    result: &str,
) -> TaskOutcome {
    finish_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        (TaskStatus::Completed, result),
    )
}

/// Lean owner: `CoordinationSM.applyTaskFail`.
pub fn apply_task_fail(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
    error: &str,
) -> TaskOutcome {
    finish_claimed_task(
        state,
        commit_index,
        task_id,
        worker_did,
        fencing_token,
        stamped_tick,
        (TaskStatus::Failed, error),
    )
}

/// Lean owner: `CoordinationSM.applyTaskNack`.
pub fn apply_task_nack(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    stamped_tick: u64,
) -> TaskOutcome {
    update_claimed_task(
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
    )
    .0
}

/// Lean owner: `CoordinationSM.applyTaskHeartbeat`.
pub fn apply_task_heartbeat(
    state: &mut CoordState,
    commit_index: u64,
    task_id: &str,
    worker_did: &str,
    fencing_token: u64,
    ttl_ticks: u64,
    stamped_tick: u64,
) -> (TaskOutcome, u64) {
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
    state: &mut CoordState,
    commit_index: u64,
    tuning: &GroupTuning,
) -> GroupTuneOutcome {
    state.last_applied_index = commit_index;
    if validate_group_tuning(tuning) {
        state.tuning = tuning.clone();
        GroupTuneOutcome::Applied
    } else {
        GroupTuneOutcome::InvalidTuning
    }
}

/// Lean owner: `CoordinationSM.applyBarrierArrive`.
pub fn apply_barrier_arrive(
    state: &mut CoordState,
    commit_index: u64,
    name: &str,
    participant_did: &str,
    payload: &str,
    required_count: u64,
) -> bool {
    let mut entry = state
        .barriers
        .iter()
        .find(|b| b.name == name)
        .cloned()
        .unwrap_or_else(|| BarrierEntry {
            name: name.to_owned(),
            required_count: required_count.max(1),
            arrivals: Vec::new(),
            released: false,
            coordinator_did: None,
        });
    if !entry.arrivals.iter().any(|a| a.participant_did == participant_did) {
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
    state.last_applied_index = commit_index;
    state.barriers.retain(|b| b.name != name);
    state.barriers.push(entry);
    released
}
