//! Pure, zero-IO Multi-Raft consensus core and deterministic coordination state machine.
//! Every decision rule and invariant is modeled and proved in `proofs/lean/DefraRaft/`
//! and model-checked under concurrent interleavings in `proofs/tla/`.

pub mod decisions;
pub mod log;
pub mod node;
pub mod recovery;
pub mod state_machine;

pub use decisions::{
    append_decision, may_advance_commit, may_propose_conf_change, may_serve_read_index,
    term_action, vote_decision, AppendVerdict, ConfChangeAction, LogOrder, MemberKind, Ord, Role,
    TermAction, VoteGrant, VoteState,
};
pub use log::{
    cmp_nat, compare_log, compute_commit_index, compute_next_index_on_conflict, is_quorum,
    ConfState, LogEntry, LogState,
};
pub use node::{
    sha256_hex, AppendReq, AppendResp, EntryPayload, HardState, InstallSnapReq, InstallSnapResp,
    ProposeError, RaftAction, RaftConfig, RaftEntry, RaftMessage, RaftNode, SnapshotData,
    SnapshotMeta, VoteReq, VoteResp, DEFAULT_MAX_APPEND_BYTES, DEFAULT_MAX_ENTRIES_PER_APPEND,
    DEFAULT_MAX_INFLIGHT_MSGS, DEFAULT_SNAPSHOT_CHUNK_BYTES, MAX_COMMAND_BYTES,
    MAX_SNAPSHOT_CHUNK_BYTES, MAX_SNAPSHOT_REASSEMBLY_BYTES,
};
pub use recovery::{
    ancestors, dag_head_ids, find_lca, inspect_checkpoints, reconcile_forked_state, CheckpointNode,
    KvConflict, LineageKind, LineageReport, ReconcileResult, TaskConflict,
};
pub use state_machine::{
    advance_clock, apply_barrier_arrive, apply_group_tune, apply_kv_cas, apply_lock_acquire,
    apply_lock_release, apply_lock_renew, apply_task_ack, apply_task_claim, apply_task_enqueue,
    apply_task_fail, apply_task_heartbeat, apply_task_nack, next_token, validate_group_tuning,
    BarrierArrival, BarrierEntry, CoordCommand, CoordOutput, CoordState, CoordinationStateMachine,
    DedupEntry, GroupTuneOutcome, GroupTuning, KvCasOutcome, KvEntry, LeaseEntry, LeaseOutcome,
    PrunedViews, ReplicatedCommand, StateMachine, TaskEntry, TaskOutcome, TaskStatus, VoteBallot,
    VoteProposal, MAX_DECIDED_VOTES, MAX_DEDUP_ENTRIES, MAX_EXPIRED_LEASES,
    MAX_RELEASED_BARRIERS, MAX_TERMINAL_TASKS, MAX_TTL_TICKS,
};
