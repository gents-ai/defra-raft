mod actor;
mod recovery;
mod watcher;

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use defra_raft_core::{
    ConfChangeAction, ConfState, CoordCommand, CoordOutput, CoordState, CoordinationStateMachine,
    GroupTuning, HardState, RaftConfig, RaftEntry, RaftNode, Role, SnapshotData, SnapshotMeta,
    StateMachine,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot, RwLock};
use tracing::{debug, info};

use crate::docs::{ensure_raft_schemas, StoredCheckpoint};
use crate::storage::{GroupMeta, RegolithRaftStore};
use crate::transport::{p2p_ops_as_node, RaftMount, VerifiedInbound};

use self::actor::{GroupActor, ViewProjector};
pub use self::recovery::{RecoveryInspection, RecoveryReconcileReport};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupStatus {
    pub group_id: String,
    pub self_did: String,
    pub role: Role,
    pub term: u64,
    pub leader_did: Option<String>,
    pub commit_index: u64,
    pub committed_in_current_term: bool,
    pub applied_index: u64,
    pub snapshot_index: u64,
    pub voters: Vec<String>,
    pub learners: Vec<String>,
}

/// Host-local runtime options (ZERO Raft protocol tuning parameters live here;
/// all per-group Raft timing/batch/snapshot config lives inside replicated
/// `CoordState.tuning` / `RaftGroupConfig` documents).
#[derive(Debug, Clone, Default)]
pub struct HostOptions {
    pub allow_client_ticks: bool,
}

/// Merge any present `GroupTuning` fields from a JSON object onto `base`.
pub fn patch_tuning(base: &GroupTuning, raw: &Value) -> Result<GroupTuning> {
    let mut merged = serde_json::to_value(base)?;
    let dst = merged.as_object_mut().expect("GroupTuning is JSON object");
    if let Some(src) = raw.as_object() {
        for (k, v) in src {
            if dst.contains_key(k) && !v.is_null() {
                dst.insert(k.clone(), v.clone());
            }
        }
    }
    serde_json::from_value(merged).context("invalid group_tune fields")
}

pub(crate) type ProposalReply = oneshot::Sender<Result<(u64, CoordOutput), String>>;

pub(crate) enum GroupReq {
    Inbound(VerifiedInbound),
    Propose {
        request_id: Option<String>,
        principal_did: Option<String>,
        cmd: CoordCommand,
        reply: ProposalReply,
    },
    ProposeConf {
        action: ConfChangeAction,
        target_did: String,
        target_addr: Option<String>,
        reply: oneshot::Sender<Result<u64, String>>,
    },
    ReadIndex {
        reply: oneshot::Sender<Result<u64, String>>,
    },
    TransferLeader {
        target_did: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    UpdatePeerAddr {
        did: String,
        addr: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    CompactNow {
        reply: oneshot::Sender<Result<u64, String>>,
    },
    AnchorCheckpoint {
        reply: oneshot::Sender<Result<StoredCheckpoint, String>>,
    },
    Status {
        reply: oneshot::Sender<GroupStatus>,
    },
    SnapshotCoord {
        reply: oneshot::Sender<CoordState>,
    },
    Shutdown,
}

struct GroupHandle {
    tx: mpsc::UnboundedSender<GroupReq>,
    task: tokio::task::JoinHandle<()>,
}

/// Multi-Raft host mounted directly onto an embedded `defra_node::Node`.
pub struct MultiRaftHost {
    pub(crate) node: Arc<defra_node::Node>,
    self_did: String,
    pub(crate) store: RegolithRaftStore,
    options: HostOptions,
    groups: Arc<RwLock<BTreeMap<String, GroupHandle>>>,
    pub(crate) create_lock: tokio::sync::Mutex<()>,
    router_task: tokio::task::JoinHandle<()>,
    pub(crate) watcher_task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl MultiRaftHost {
    pub async fn start(
        node: Arc<defra_node::Node>,
        mount: Arc<RaftMount>,
        options: HostOptions,
    ) -> Result<Arc<Self>> {
        let self_did = node
            .node_identity_did()
            .context("defra-node must be built with a signing identity DID for MultiRaftHost")?
            .to_owned();
        ensure_raft_schemas(&node).await?;
        let store = RegolithRaftStore::from_node(&node);
        let groups: Arc<RwLock<BTreeMap<String, GroupHandle>>> =
            Arc::new(RwLock::new(BTreeMap::new()));

        let (inbound_tx, mut inbound_rx) = mpsc::unbounded_channel::<VerifiedInbound>();
        mount.attach(&node, self_did.clone(), inbound_tx)?;

        let router_groups = Arc::clone(&groups);
        let router_task = tokio::spawn(async move {
            while let Some(msg) = inbound_rx.recv().await {
                let tx = router_groups
                    .read()
                    .await
                    .get(&msg.envelope.group_id)
                    .map(|h| h.tx.clone());
                if let Some(tx) = tx {
                    let _ = tx.send(GroupReq::Inbound(msg));
                } else {
                    debug!(
                        group = %msg.envelope.group_id,
                        from = %msg.verified_did,
                        "ignoring raft message for unknown/unjoined group"
                    );
                }
            }
        });

        let host = Arc::new(Self {
            node,
            self_did,
            store,
            options,
            groups,
            create_lock: tokio::sync::Mutex::new(()),
            router_task,
            watcher_task: tokio::sync::Mutex::new(None),
        });
        host.resume_persisted_groups().await?;
        Ok(host)
    }

    pub fn self_did(&self) -> &str {
        &self.self_did
    }

    pub fn node(&self) -> &Arc<defra_node::Node> {
        &self.node
    }

    pub async fn listen_addr(&self) -> Result<String> {
        let p2p = p2p_ops_as_node(&self.node)
            .ok_or_else(|| anyhow!("P2P is disabled on defra-node"))?;
        p2p.listen_addresses()
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("defra-node has no P2P listen address"))
    }

    async fn resume_persisted_groups(&self) -> Result<()> {
        for gid in self.store.list_group_ids().await? {
            if let Some(loaded) = self.store.load_group(&gid).await? {
                info!(
                    group = %gid,
                    term = loaded.hard_state.current_term,
                    entries = loaded.entries.len(),
                    "resuming persisted raft group"
                );
                self.spawn_group_actor(
                    loaded.meta,
                    loaded.hard_state,
                    loaded.snapshot,
                    loaded.entries,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn init_group(
        &self,
        group_id: String,
        initial_conf: ConfState,
        peers: Vec<(String, String)>,
    ) -> Result<()> {
        let _guard = self.create_lock.lock().await;
        if self.groups.read().await.contains_key(&group_id) {
            bail!("raft group {group_id:?} already exists on this node");
        }
        let meta = GroupMeta {
            group_id,
            initial_conf,
            peer_addrs: peers.into_iter().collect(),
            last_checkpoint_id: None,
        };
        self.store.create_group_meta_if_absent(meta.clone()).await?;
        self.spawn_group_actor(meta, HardState::default(), None, Vec::new())
            .await
    }

    pub async fn create_group(
        &self,
        group_id: impl Into<String>,
        voters: Vec<(String, String)>,
    ) -> Result<()> {
        let group_id = group_id.into();
        if voters.is_empty() {
            bail!("raft group {group_id:?} requires at least one initial voter");
        }
        let voter_dids: Vec<String> = voters.iter().map(|(d, _)| d.clone()).collect();
        self.init_group(group_id, ConfState::with_voters(voter_dids), voters)
            .await
    }

    pub async fn join_group(
        &self,
        group_id: impl Into<String>,
        known_peers: Vec<(String, String)>,
    ) -> Result<()> {
        self.init_group(group_id.into(), ConfState::default(), known_peers)
            .await
    }

    pub async fn rejoin_group(
        &self,
        group_id: impl Into<String>,
        known_peers: Vec<(String, String)>,
    ) -> Result<()> {
        let group_id = group_id.into();
        let _guard = self.create_lock.lock().await;
        self.stop_group_actor(&group_id).await;
        let meta = GroupMeta {
            group_id,
            initial_conf: ConfState::default(),
            peer_addrs: known_peers.into_iter().collect(),
            last_checkpoint_id: None,
        };
        let empty_snap = SnapshotData {
            meta: SnapshotMeta {
                index: 0,
                term: 0,
                conf: ConfState::default(),
            },
            bytes: serde_json::to_vec(&CoordState::default())?,
        };
        self.store
            .reset_group_for_recovery(meta.clone(), HardState::default(), empty_snap)
            .await?;
        self.spawn_group_actor(meta, HardState::default(), None, Vec::new())
            .await
    }

    pub(crate) async fn spawn_group_actor(
        &self,
        meta: GroupMeta,
        hard_state: HardState,
        snapshot: Option<SnapshotData>,
        entries: Vec<RaftEntry>,
    ) -> Result<()> {
        let group_id = meta.group_id.clone();
        let mut sm = CoordinationStateMachine::new();
        if let Some(ref snap) = snapshot {
            let coord_snap: CoordState = serde_json::from_slice(&snap.bytes)
                .context("corrupt persisted Raft snapshot state")?;
            if coord_snap.last_applied_index != snap.meta.index {
                bail!(
                    "persisted snapshot applied index {} != snapshot index {}",
                    coord_snap.last_applied_index,
                    snap.meta.index
                );
            }
            sm.restore(coord_snap);
        }
        let active_tuning = sm.state().tuning.clone();
        let mut cfg = RaftConfig::new(self.self_did.clone());
        cfg.election_timeout_ticks = rand::rng().random_range(
            active_tuning.election_timeout_min_ticks..=active_tuning.election_timeout_max_ticks,
        );
        let mut raft = RaftNode::new(cfg, hard_state, snapshot, entries, meta.initial_conf.clone());
        raft.apply_tuning(&active_tuning);

        let (tx, rx) = mpsc::unbounded_channel();
        let initial_clock = sm.state().clock_tick;
        let actor = GroupActor::new(
            group_id.clone(),
            Arc::clone(&self.node),
            self.store.clone(),
            self.options.allow_client_ticks,
            active_tuning,
            meta,
            raft,
            sm,
            rx,
            ViewProjector::spawn(Arc::clone(&self.node), group_id.clone()),
            initial_clock,
        );
        let task = tokio::spawn(actor.run());
        self.groups.write().await.insert(group_id, GroupHandle { tx, task });
        Ok(())
    }

    pub(crate) async fn stop_group_actor(&self, group_id: &str) {
        if let Some(h) = self.groups.write().await.remove(group_id) {
            let _ = h.tx.send(GroupReq::Shutdown);
            let _ = h.task.await;
        }
    }

    pub(crate) async fn call_group<T>(
        &self,
        group_id: &str,
        make: impl FnOnce(oneshot::Sender<T>) -> GroupReq,
    ) -> Result<T> {
        let tx = self
            .groups
            .read()
            .await
            .get(group_id)
            .map(|h| h.tx.clone())
            .ok_or_else(|| anyhow!("unknown raft group {group_id:?}"))?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(make(reply_tx))
            .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await.map_err(|_| anyhow!("group actor dropped reply"))
    }

    pub(crate) async fn call_group_res<T>(
        &self,
        group_id: &str,
        make: impl FnOnce(oneshot::Sender<Result<T, String>>) -> GroupReq,
    ) -> Result<T> {
        self.call_group(group_id, make).await?.map_err(|e| anyhow!(e))
    }

    pub async fn status(&self, group_id: &str) -> Result<GroupStatus> {
        self.call_group(group_id, |reply| GroupReq::Status { reply }).await
    }

    pub async fn coord_state(&self, group_id: &str, linearizable: bool) -> Result<CoordState> {
        if linearizable {
            self.read_index(group_id).await?;
        }
        self.call_group(group_id, |reply| GroupReq::SnapshotCoord { reply })
            .await
    }

    pub async fn tune_group(
        &self,
        group_id: &str,
        request_id: Option<String>,
        principal_did: Option<String>,
        patch: &Value,
    ) -> Result<(u64, CoordOutput)> {
        let current = self.coord_state(group_id, false).await?.tuning;
        let tuning = patch_tuning(&current, patch)?;
        self.propose_idempotent(
            group_id,
            request_id,
            principal_did,
            CoordCommand::GroupTune { tuning },
        )
        .await
    }

    pub async fn propose_idempotent(
        &self,
        group_id: &str,
        request_id: Option<String>,
        principal_did: Option<String>,
        cmd: CoordCommand,
    ) -> Result<(u64, CoordOutput)> {
        self.call_group_res(group_id, |reply| GroupReq::Propose {
            request_id,
            principal_did,
            cmd,
            reply,
        })
        .await
    }

    pub async fn propose_conf_change(
        &self,
        group_id: &str,
        action: ConfChangeAction,
        target_did: impl Into<String>,
        target_addr: Option<String>,
    ) -> Result<u64> {
        let target_did = target_did.into();
        self.call_group_res(group_id, |reply| GroupReq::ProposeConf {
            action,
            target_did,
            target_addr,
            reply,
        })
        .await
    }

    pub async fn update_peer_addr(
        &self,
        group_id: &str,
        did: impl Into<String>,
        addr: impl Into<String>,
    ) -> Result<()> {
        let (did, addr) = (did.into(), addr.into());
        self.call_group_res(group_id, |reply| GroupReq::UpdatePeerAddr { did, addr, reply })
            .await
    }

    pub async fn read_index(&self, group_id: &str) -> Result<u64> {
        self.call_group_res(group_id, |reply| GroupReq::ReadIndex { reply }).await
    }

    pub async fn transfer_leader(&self, group_id: &str, target_did: impl Into<String>) -> Result<()> {
        let target_did = target_did.into();
        self.call_group_res(group_id, |reply| GroupReq::TransferLeader { target_did, reply })
            .await
    }

    pub async fn compact_now(&self, group_id: &str) -> Result<u64> {
        self.call_group_res(group_id, |reply| GroupReq::CompactNow { reply }).await
    }

    pub async fn shutdown(&self) {
        if let Some(w) = self.watcher_task.lock().await.take() {
            w.abort();
        }
        self.router_task.abort();
        let handles: Vec<GroupHandle> = std::mem::take(&mut *self.groups.write().await)
            .into_values()
            .collect();
        for h in &handles {
            let _ = h.tx.send(GroupReq::Shutdown);
        }
        for h in handles {
            let _ = h.task.await;
        }
    }
}
