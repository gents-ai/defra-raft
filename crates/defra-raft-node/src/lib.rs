//! Stack-native Multi-Raft runtime embedded directly on `defra_node::Node`.
//!
//! - Transport: 2 multiplexed `defra-pinc` stream protocols (`/gents/raft-rpc/1`, `/gents/raft-snap/1`)
//!   with cryptographic `PeerId <-> DID` verification via `STREAM_IDENTITY`.
//! - Storage: Dedicated Regolith embedder prefix (`x/raft/`) with `Immediate` fsync durability.
//! - Control plane: Local, non-`@branchable` DefraDB documents (`RaftGroupStatus`, `RaftKvView`,
//!   `RaftLeaseView`, `RaftCommand`) — zero unbounded CRDT history.

pub mod docs;
pub mod engine;
pub mod storage;
pub mod transport;

pub use docs::{ensure_raft_schemas, RAFT_SCHEMA_SDL};
pub use engine::{GroupStatus, HostTiming, MultiRaftHost};
pub use storage::{GroupMeta, LoadedGroup, RegolithRaftStore, StorageError};
pub use transport::{
    send_envelope, RaftEnvelope, RaftMount, VerifiedInbound, RAFT_RPC_PROTOCOL, RAFT_SNAP_PROTOCOL,
};
