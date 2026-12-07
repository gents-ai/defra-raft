//! Pure, zero-IO Multi-Raft consensus core and deterministic coordination state machine.
//! Every decision rule and invariant is modeled and proved in `proofs/lean/DefraRaft/`
//! and model-checked under concurrent interleavings in `proofs/tla/`.

pub mod decisions;
pub mod log;
pub mod node;
pub mod state_machine;

pub use decisions::{
    append_decision, may_advance_commit, may_propose_conf_change, may_serve_read_index,
    term_action, vote_decision, AppendVerdict, ConfChangeAction, LogOrder, MemberKind, Ord, Role,
    TermAction, VoteGrant, VoteState,
};
pub use log::{cmp_nat, compare_log, compute_commit_index, is_quorum, ConfState, LogEntry, LogState};
pub use node::{
    EntryPayload, HardState, ProposeError, RaftAction, RaftConfig, RaftEntry, RaftMessage,
    RaftNode, SnapshotData, SnapshotMeta,
};
pub use state_machine::{
    apply_barrier_arrive, apply_kv_cas, apply_lock_acquire, apply_lock_release, apply_lock_renew,
    BarrierArrival, BarrierEntry, CoordCommand, CoordOutput, CoordState, CoordinationStateMachine,
    KvCasOutcome, KvEntry, LeaseEntry, LeaseOutcome, StateMachine, VoteBallot, VoteProposal,
};
