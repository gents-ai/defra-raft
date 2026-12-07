//! Stack-native Multi-Raft runtime embedded directly on `defra_node::Node`.
//!
//! - Transport: 2 multiplexed `defra-pinc` stream protocols (`/gents/raft-rpc/1`, `/gents/raft-snap/1`)
//!   with cryptographic `PeerId <-> DID` verification via `STREAM_IDENTITY`.
//! - Storage: Dedicated Regolith embedder prefix (`x/raft/`) with `Immediate` fsync durability.
//! - Control plane: Local, non-`@branchable` DefraDB documents (`RaftGroupStatus`, `RaftGroupConfig`,
//!   `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, `RaftCommand`, `RaftCheckpoint`).

pub mod docs;
pub mod engine;
pub mod storage;
pub mod transport;

pub use docs::{
    anchor_checkpoint, compute_checkpoint_id, ensure_raft_schemas, list_checkpoints,
    StoredCheckpoint,
};
pub use engine::{
    patch_tuning, GroupStatus, HostOptions, MultiRaftHost, RecoveryInspection,
    RecoveryReconcileReport,
};
pub use storage::{GroupMeta, LoadedGroup, RegolithRaftStore, StorageError};
pub use transport::{
    send_envelope, RaftEnvelope, RaftMount, VerifiedInbound, RAFT_RPC_PROTOCOL, RAFT_SNAP_PROTOCOL,
};
