use std::collections::BTreeMap;
use std::sync::Arc;

use defra_raft_core::{ConfState, HardState, RaftEntry, SnapshotData, SnapshotMeta};
use serde::{Deserialize, Serialize};
use storage::corekv::{IterOptions, Reader, Store, Writer};
use storage::RegolithStore;
use thiserror::Error;

/// Private embedder namespace prefix (`b'x'`), disjoint from DefraDB's 7 namespaces
/// (`d`, `b`, `h`, `s`, `p`, `e`, `a`). Inherits DefraDB's WAL, `Immediate` fsync,
/// and at-rest encryption automatically.
const RAFT_PREFIX: &[u8] = b"x/raft/";

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("regolith storage error: {0}")]
    Storage(#[from] storage::corekv::Error),
    #[error("serialization error: {0}")]
    Codec(#[from] serde_json::Error),
    #[error("group {0:?} already exists in durable storage")]
    GroupAlreadyExists(String),
    #[error("invalid empty group id")]
    EmptyGroupId,
    #[error("worker pool error: {0}")]
    WorkerPool(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMeta {
    pub group_id: String,
    pub initial_conf: ConfState,
    /// Mutable DID -> PINC peer address directory (`<peer_id>@<ip>:<port>`).
    /// Updating an entry allows live IP/host mobility with zero Raft reconfig.
    pub peer_addrs: BTreeMap<String, String>,
    /// Most recent DefraDB Merkle-DAG checkpoint anchored for this group,
    /// forming the causal `parent_checkpoint_id` chain for quorum-loss recovery.
    #[serde(default)]
    pub last_checkpoint_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LoadedGroup {
    pub meta: GroupMeta,
    pub hard_state: HardState,
    pub snapshot: Option<SnapshotData>,
    pub entries: Vec<RaftEntry>,
}

#[derive(Clone)]
pub struct RegolithRaftStore {
    store: Arc<RegolithStore>,
    pool: Option<workers::Pool>,
}

impl RegolithRaftStore {
    pub fn from_node(node: &defra_node::Node) -> Self {
        Self {
            store: Arc::clone(node.database().store()),
            pool: node.database().pool().cloned(),
        }
    }

    fn encoded_group(group_id: &str) -> String {
        format!("{:08x}:{}", group_id.len(), group_id)
    }

    fn meta_key(group_id: &str) -> Vec<u8> {
        let enc = Self::encoded_group(group_id);
        [RAFT_PREFIX, enc.as_bytes(), b"/meta"].concat()
    }

    fn hard_state_key(group_id: &str) -> Vec<u8> {
        let enc = Self::encoded_group(group_id);
        [RAFT_PREFIX, enc.as_bytes(), b"/hs"].concat()
    }

    fn snapshot_key(group_id: &str) -> Vec<u8> {
        let enc = Self::encoded_group(group_id);
        [RAFT_PREFIX, enc.as_bytes(), b"/snap"].concat()
    }

    fn snapshot_meta_key(group_id: &str) -> Vec<u8> {
        let enc = Self::encoded_group(group_id);
        [RAFT_PREFIX, enc.as_bytes(), b"/snap_meta"].concat()
    }

    fn snapshot_bytes_key(group_id: &str) -> Vec<u8> {
        let enc = Self::encoded_group(group_id);
        [RAFT_PREFIX, enc.as_bytes(), b"/snap_bytes"].concat()
    }

    fn log_prefix(group_id: &str) -> Vec<u8> {
        let enc = Self::encoded_group(group_id);
        [RAFT_PREFIX, enc.as_bytes(), b"/log/"].concat()
    }

    fn log_key(group_id: &str, index: u64) -> Vec<u8> {
        let mut key = Self::log_prefix(group_id);
        key.extend_from_slice(format!("{index:020}").as_bytes());
        key
    }

    async fn run_on_pool<F, Fut, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(Arc<RegolithStore>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T, StorageError>> + Send + 'static,
        T: Send + 'static,
    {
        let store = Arc::clone(&self.store);
        workers::run_on(self.pool.as_ref(), workers::Target::LeastLoaded, move || {
            f(store)
        })
        .await
        .map_err(|e| StorageError::WorkerPool(e.to_string()))?
    }

    pub async fn create_group_meta_if_absent(&self, meta: GroupMeta) -> Result<(), StorageError> {
        if meta.group_id.is_empty() {
            return Err(StorageError::EmptyGroupId);
        }
        let gid = meta.group_id.clone();
        let key = Self::meta_key(&meta.group_id);
        let val = serde_json::to_vec(&meta)?;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            if txn.get(&key).await?.is_some() {
                txn.discard();
                return Err(StorageError::GroupAlreadyExists(gid));
            }
            txn.set(&key, &val).await?;
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn save_group_meta(&self, meta: GroupMeta) -> Result<(), StorageError> {
        if meta.group_id.is_empty() {
            return Err(StorageError::EmptyGroupId);
        }
        let key = Self::meta_key(&meta.group_id);
        let val = serde_json::to_vec(&meta)?;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&key, &val).await?;
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn save_hard_state(
        &self,
        group_id: &str,
        hs: HardState,
    ) -> Result<(), StorageError> {
        let key = Self::hard_state_key(group_id);
        let val = serde_json::to_vec(&hs)?;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&key, &val).await?;
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    /// Atomically truncate conflicting uncommitted suffix `>= truncate_from` and append `entries`.
    pub async fn persist_entries(
        &self,
        group_id: &str,
        truncate_from: Option<u64>,
        entries: Vec<RaftEntry>,
    ) -> Result<(), StorageError> {
        let group_id = group_id.to_owned();
        let encoded: Vec<(Vec<u8>, Vec<u8>)> = entries
            .iter()
            .map(|e| Ok((Self::log_key(&group_id, e.index), serde_json::to_vec(e)?)))
            .collect::<Result<_, serde_json::Error>>()?;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            if let Some(from_idx) = truncate_from {
                let prefix = Self::log_prefix(&group_id);
                let start = Self::log_key(&group_id, from_idx);
                let mut to_delete = Vec::new();
                {
                    let mut iter = txn
                        .iterator(IterOptions::new().with_prefix(prefix).with_start(start))
                        .await?;
                    while let Some(pair) = iter.next().await? {
                        to_delete.push(pair.key.to_vec());
                    }
                    iter.close().await?;
                }
                for key in to_delete {
                    txn.delete(&key).await?;
                }
            }
            for (k, v) in encoded {
                txn.set(&k, &v).await?;
            }
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    /// Atomically persist snapshot (metadata JSON + raw binary bytes, avoiding ~3.7x JSON byte-array
    /// bloat) and compact obsolete log entries.
    /// When `clear_all_entries` is true (divergent suffix on snapshot install), deletes
    /// EVERY log entry for this group so restart can never resurrect discarded entries.
    pub async fn save_snapshot_and_compact(
        &self,
        group_id: &str,
        snapshot: SnapshotData,
        clear_all_entries: bool,
    ) -> Result<(), StorageError> {
        let group_id = group_id.to_owned();
        let meta_key = Self::snapshot_meta_key(&group_id);
        let bytes_key = Self::snapshot_bytes_key(&group_id);
        let legacy_key = Self::snapshot_key(&group_id);
        let meta_val = serde_json::to_vec(&snapshot.meta)?;
        let raw_bytes = snapshot.bytes;
        let compact_end = Self::log_key(&group_id, snapshot.meta.index.saturating_add(1));
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&meta_key, &meta_val).await?;
            txn.set(&bytes_key, &raw_bytes).await?;
            let _ = txn.delete(&legacy_key).await;
            let prefix = Self::log_prefix(&group_id);
            let opts = if clear_all_entries {
                IterOptions::new().with_prefix(prefix)
            } else {
                IterOptions::new().with_prefix(prefix).with_end(compact_end)
            };
            let mut to_delete = Vec::new();
            {
                let mut iter = txn.iterator(opts).await?;
                while let Some(pair) = iter.next().await? {
                    to_delete.push(pair.key.to_vec());
                }
                iter.close().await?;
            }
            for key in to_delete {
                txn.delete(&key).await?;
            }
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    /// Atomically replace a group's durable metadata, hard state, and snapshot
    /// while clearing all obsolete log entries (used by explicit quorum-loss
    /// force-recovery and DAG-guided fork reconciliation).
    pub async fn reset_group_for_recovery(
        &self,
        meta: GroupMeta,
        hard_state: HardState,
        snapshot: SnapshotData,
    ) -> Result<(), StorageError> {
        if meta.group_id.is_empty() {
            return Err(StorageError::EmptyGroupId);
        }
        let group_id = meta.group_id.clone();
        let meta_key = Self::meta_key(&group_id);
        let meta_val = serde_json::to_vec(&meta)?;
        let hs_key = Self::hard_state_key(&group_id);
        let hs_val = serde_json::to_vec(&hard_state)?;
        let snap_meta_key = Self::snapshot_meta_key(&group_id);
        let snap_bytes_key = Self::snapshot_bytes_key(&group_id);
        let legacy_snap_key = Self::snapshot_key(&group_id);
        let snap_meta_val = serde_json::to_vec(&snapshot.meta)?;
        let snap_raw = snapshot.bytes;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&meta_key, &meta_val).await?;
            txn.set(&hs_key, &hs_val).await?;
            txn.set(&snap_meta_key, &snap_meta_val).await?;
            txn.set(&snap_bytes_key, &snap_raw).await?;
            let _ = txn.delete(&legacy_snap_key).await;
            let prefix = Self::log_prefix(&group_id);
            let mut to_delete = Vec::new();
            {
                let mut iter = txn.iterator(IterOptions::new().with_prefix(prefix)).await?;
                while let Some(pair) = iter.next().await? {
                    to_delete.push(pair.key.to_vec());
                }
                iter.close().await?;
            }
            for key in to_delete {
                txn.delete(&key).await?;
            }
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn load_group(&self, group_id: &str) -> Result<Option<LoadedGroup>, StorageError> {
        let group_id = group_id.to_owned();
        self.run_on_pool(move |store| async move {
            let txn = store.new_txn(true).await?;
            let Some(meta_bytes) = txn.get(&Self::meta_key(&group_id)).await? else {
                txn.discard();
                return Ok(None);
            };
            let meta: GroupMeta = serde_json::from_slice(&meta_bytes)?;
            let hard_state = match txn.get(&Self::hard_state_key(&group_id)).await? {
                Some(bytes) => serde_json::from_slice(&bytes)?,
                None => HardState::default(),
            };
            let snapshot = match (
                txn.get(&Self::snapshot_meta_key(&group_id)).await?,
                txn.get(&Self::snapshot_bytes_key(&group_id)).await?,
            ) {
                (Some(meta_bytes), Some(raw_bytes)) => {
                    let meta: SnapshotMeta = serde_json::from_slice(&meta_bytes)?;
                    Some(SnapshotData {
                        meta,
                        bytes: raw_bytes.to_vec(),
                    })
                }
                _ => match txn.get(&Self::snapshot_key(&group_id)).await? {
                    Some(bytes) => Some(serde_json::from_slice(&bytes)?),
                    None => None,
                },
            };
            let mut entries = Vec::new();
            {
                let mut iter = txn
                    .iterator(IterOptions::new().with_prefix(Self::log_prefix(&group_id)))
                    .await?;
                while let Some(pair) = iter.next().await? {
                    let entry: RaftEntry = serde_json::from_slice(&pair.value)?;
                    entries.push(entry);
                }
                iter.close().await?;
            }
            txn.discard();
            Ok(Some(LoadedGroup {
                meta,
                hard_state,
                snapshot,
                entries,
            }))
        })
        .await
    }

    pub async fn list_group_ids(&self) -> Result<Vec<String>, StorageError> {
        self.run_on_pool(move |store| async move {
            let txn = store.new_txn(true).await?;
            let mut ids = Vec::new();
            {
                let mut iter = txn
                    .iterator(
                        IterOptions::new()
                            .with_prefix(RAFT_PREFIX.to_vec())
                            .with_keys_only(true),
                    )
                    .await?;
                while let Some(pair) = iter.next().await? {
                    if let Ok(key_str) = std::str::from_utf8(&pair.key) {
                        if let Some(rest) = key_str.strip_prefix("x/raft/") {
                            if let Some((len_hex, after_colon)) = rest.split_once(':') {
                                if let Ok(len) = usize::from_str_radix(len_hex, 16) {
                                    if after_colon.len() == len + "/meta".len()
                                        && after_colon.ends_with("/meta")
                                    {
                                        ids.push(after_colon[..len].to_owned());
                                    }
                                }
                            }
                        }
                    }
                }
                iter.close().await?;
            }
            txn.discard();
            Ok(ids)
        })
        .await
    }
}
