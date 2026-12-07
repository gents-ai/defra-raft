use std::collections::BTreeMap;
use std::sync::Arc;

use defra_raft_core::{ConfState, HardState, RaftEntry, SnapshotData, SnapshotMeta};
use serde::{Deserialize, Serialize};
use storage::corekv::{IterOptions, Reader, Store, Txn, Writer};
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

async fn delete_iter(txn: &mut Box<dyn Txn>, opts: IterOptions) -> Result<(), StorageError> {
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
    Ok(())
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

    fn group_key(group_id: &str, suffix: &[u8]) -> Vec<u8> {
        let enc = format!("{:08x}:{}", group_id.len(), group_id);
        [RAFT_PREFIX, enc.as_bytes(), suffix].concat()
    }

    fn log_key(group_id: &str, index: u64) -> Vec<u8> {
        let mut key = Self::group_key(group_id, b"/log/");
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

    async fn put_json<T: Serialize>(&self, key: Vec<u8>, value: &T) -> Result<(), StorageError> {
        let val = serde_json::to_vec(value)?;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&key, &val).await?;
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn create_group_meta_if_absent(&self, meta: GroupMeta) -> Result<(), StorageError> {
        if meta.group_id.is_empty() {
            return Err(StorageError::EmptyGroupId);
        }
        let gid = meta.group_id.clone();
        let key = Self::group_key(&gid, b"/meta");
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
        self.put_json(Self::group_key(&meta.group_id, b"/meta"), &meta)
            .await
    }

    pub async fn save_hard_state(
        &self,
        group_id: &str,
        hs: HardState,
    ) -> Result<(), StorageError> {
        self.put_json(Self::group_key(group_id, b"/hs"), &hs).await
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
                let opts = IterOptions::new()
                    .with_prefix(Self::group_key(&group_id, b"/log/"))
                    .with_start(Self::log_key(&group_id, from_idx));
                delete_iter(&mut txn, opts).await?;
            }
            for (k, v) in encoded {
                txn.set(&k, &v).await?;
            }
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    /// Atomically persist snapshot (metadata JSON + raw binary bytes) and compact obsolete log entries.
    pub async fn save_snapshot_and_compact(
        &self,
        group_id: &str,
        snapshot: SnapshotData,
        clear_all_entries: bool,
    ) -> Result<(), StorageError> {
        let group_id = group_id.to_owned();
        let meta_key = Self::group_key(&group_id, b"/snap_meta");
        let bytes_key = Self::group_key(&group_id, b"/snap_bytes");
        let meta_val = serde_json::to_vec(&snapshot.meta)?;
        let raw_bytes = snapshot.bytes;
        let compact_end = Self::log_key(&group_id, snapshot.meta.index.saturating_add(1));
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&meta_key, &meta_val).await?;
            txn.set(&bytes_key, &raw_bytes).await?;
            let prefix = Self::group_key(&group_id, b"/log/");
            let opts = if clear_all_entries {
                IterOptions::new().with_prefix(prefix)
            } else {
                IterOptions::new().with_prefix(prefix).with_end(compact_end)
            };
            delete_iter(&mut txn, opts).await?;
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    /// Atomically replace a group's durable metadata, hard state, and snapshot
    /// while clearing all obsolete log entries (used by explicit quorum-loss
    /// force-recovery, rejoin, and DAG-guided fork reconciliation).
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
        let meta_key = Self::group_key(&group_id, b"/meta");
        let hs_key = Self::group_key(&group_id, b"/hs");
        let snap_meta_key = Self::group_key(&group_id, b"/snap_meta");
        let snap_bytes_key = Self::group_key(&group_id, b"/snap_bytes");
        let meta_val = serde_json::to_vec(&meta)?;
        let hs_val = serde_json::to_vec(&hard_state)?;
        let snap_meta_val = serde_json::to_vec(&snapshot.meta)?;
        let snap_raw = snapshot.bytes;
        self.run_on_pool(move |store| async move {
            let mut txn = store.new_txn(false).await?;
            txn.set(&meta_key, &meta_val).await?;
            txn.set(&hs_key, &hs_val).await?;
            txn.set(&snap_meta_key, &snap_meta_val).await?;
            txn.set(&snap_bytes_key, &snap_raw).await?;
            let opts = IterOptions::new().with_prefix(Self::group_key(&group_id, b"/log/"));
            delete_iter(&mut txn, opts).await?;
            txn.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn load_group(&self, group_id: &str) -> Result<Option<LoadedGroup>, StorageError> {
        let group_id = group_id.to_owned();
        self.run_on_pool(move |store| async move {
            let txn = store.new_txn(true).await?;
            let Some(meta_bytes) = txn.get(&Self::group_key(&group_id, b"/meta")).await? else {
                txn.discard();
                return Ok(None);
            };
            let meta: GroupMeta = serde_json::from_slice(&meta_bytes)?;
            let hard_state = match txn.get(&Self::group_key(&group_id, b"/hs")).await? {
                Some(bytes) => serde_json::from_slice(&bytes)?,
                None => HardState::default(),
            };
            let snapshot = match (
                txn.get(&Self::group_key(&group_id, b"/snap_meta")).await?,
                txn.get(&Self::group_key(&group_id, b"/snap_bytes")).await?,
            ) {
                (Some(meta_bytes), Some(raw_bytes)) => Some(SnapshotData {
                    meta: serde_json::from_slice::<SnapshotMeta>(&meta_bytes)?,
                    bytes: raw_bytes.to_vec(),
                }),
                _ => None,
            };
            let mut entries = Vec::new();
            {
                let mut iter = txn
                    .iterator(IterOptions::new().with_prefix(Self::group_key(&group_id, b"/log/")))
                    .await?;
                while let Some(pair) = iter.next().await? {
                    entries.push(serde_json::from_slice::<RaftEntry>(&pair.value)?);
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
                        if let Some((len_hex, after_colon)) =
                            key_str.strip_prefix("x/raft/").and_then(|r| r.split_once(':'))
                        {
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
                iter.close().await?;
            }
            txn.discard();
            Ok(ids)
        })
        .await
    }
}
