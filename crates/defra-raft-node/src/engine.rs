use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use defra_raft_core::{
    advance_clock, find_lca, inspect_checkpoints, reconcile_forked_state, sha256_hex,
    CheckpointNode, ConfChangeAction, ConfState, CoordCommand, CoordOutput, CoordState,
    CoordinationStateMachine, EntryPayload, HardState, KvEntry, LeaseEntry, LineageReport,
    MemberKind, ProposeError, RaftAction, RaftConfig, RaftMessage, RaftNode, ReconcileResult,
    ReplicatedCommand, Role, SnapshotData, SnapshotMeta, StateMachine, TaskEntry,
    DEFAULT_MAX_APPEND_BYTES, DEFAULT_MAX_ENTRIES_PER_APPEND, DEFAULT_SNAPSHOT_CHUNK_BYTES,
    MAX_SNAPSHOT_CHUNK_BYTES,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, RwLock};
use tracing::{debug, info, warn};

use crate::docs::{
    anchor_checkpoint as anchor_checkpoint_doc, compute_checkpoint_id, ensure_raft_schemas,
    escape_gql, list_checkpoints, project_coord_state, project_group_status, StoredCheckpoint,
};
use crate::storage::{GroupMeta, RegolithRaftStore};
use crate::transport::{p2p_ops_as_node, send_envelope, RaftEnvelope, RaftMount, VerifiedInbound};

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryInspection {
    pub group_id: String,
    pub lineage: LineageReport,
    pub checkpoints: Vec<StoredCheckpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryReconcileReport {
    pub group_id: String,
    pub lineage: LineageReport,
    pub head_a_id: String,
    pub head_b_id: String,
    pub lca_id: Option<String>,
    pub new_term: u64,
    pub checkpoint: StoredCheckpoint,
    pub reconcile: ReconcileResult,
}

#[derive(Debug, Clone)]
pub struct HostTiming {
    pub tick_interval: Duration,
    pub election_timeout_min_ticks: u64,
    pub election_timeout_max_ticks: u64,
    pub heartbeat_interval_ticks: u64,
    pub snapshot_threshold_entries: u64,
    pub max_entries_per_append: usize,
    pub max_append_bytes: usize,
    pub snapshot_chunk_bytes: usize,
    /// When `false` (production default), the leader ignores client-supplied `now_tick`
    /// and stamps its own monotonic wall-ms clock so clients cannot jump/DoS lease clocks.
    /// Set `true` only in deterministic tests that drive synthetic logical ticks.
    pub allow_client_ticks: bool,
}

impl Default for HostTiming {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(50),
            election_timeout_min_ticks: 8,
            election_timeout_max_ticks: 16,
            heartbeat_interval_ticks: 2,
            snapshot_threshold_entries: 64,
            max_entries_per_append: DEFAULT_MAX_ENTRIES_PER_APPEND,
            max_append_bytes: DEFAULT_MAX_APPEND_BYTES,
            snapshot_chunk_bytes: DEFAULT_SNAPSHOT_CHUNK_BYTES,
            allow_client_ticks: false,
        }
    }
}

enum GroupReq {
    Inbound(VerifiedInbound),
    Propose {
        request_id: Option<String>,
        principal_did: Option<String>,
        cmd: CoordCommand,
        reply: oneshot::Sender<Result<(u64, CoordOutput), String>>,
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
/// Zero sidecars, zero extra ports — rides DefraDB's own `defra-pinc` transport
/// and `RegolithStore` WAL.
pub struct MultiRaftHost {
    node: Arc<defra_node::Node>,
    self_did: String,
    store: RegolithRaftStore,
    timing: HostTiming,
    groups: Arc<RwLock<BTreeMap<String, GroupHandle>>>,
    create_lock: tokio::sync::Mutex<()>,
    router_task: tokio::task::JoinHandle<()>,
    watcher_task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl MultiRaftHost {
    /// Attach a `RaftMount` (already registered on `NodeBuilder`) to a built `defra_node::Node`.
    pub async fn start(
        node: Arc<defra_node::Node>,
        mount: Arc<RaftMount>,
        timing: HostTiming,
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
                let tx = {
                    let guard = router_groups.read().await;
                    guard.get(&msg.envelope.group_id).map(|h| h.tx.clone())
                };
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
            timing,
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
        let addrs = p2p.listen_addresses().await?;
        addrs
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("defra-node has no P2P listen address"))
    }

    /// Start watching local non-`@branchable` `RaftCommand` documents in DefraDB so
    /// agents/packs/CLI writing a pending `RaftCommand` automatically drive consensus.
    /// Subscribes first, then immediately scans preexisting pending docs (crash recovery).
    pub async fn start_command_watcher(self: &Arc<Self>) -> Result<()> {
        let mut guard = self.watcher_task.lock().await;
        if let Some(prev) = guard.take() {
            prev.abort();
        }
        let col_id = self
            .node
            .get_collection("RaftCommand")?
            .context("RaftCommand schema missing")?
            .collection_id;
        let mut sub = self.node.subscribe_collection_changes(vec![col_id]);
        let host = Arc::clone(self);
        let handle = tokio::spawn(async move {
            if let Err(err) = host.process_pending_command_docs().await {
                warn!(%err, "failed initial scan of pending RaftCommand docs");
            }
            while let Some(_batch) = sub.recv().await {
                if let Err(err) = host.process_pending_command_docs().await {
                    warn!(%err, "failed processing pending RaftCommand docs");
                }
            }
        });
        *guard = Some(handle);
        Ok(())
    }

    async fn process_pending_command_docs(&self) -> Result<()> {
        let q = r#"query { RaftCommand(filter: { status: { _eq: "pending" } }) { _docID group_id request_id principal_did command_json } }"#;
        let resp = self.node.execute(q).await;
        if resp.has_errors() {
            bail!("query RaftCommand failed: {:?}", resp.errors);
        }
        let Some(rows) = resp
            .data
            .as_ref()
            .and_then(|d| d.get("RaftCommand"))
            .and_then(|v| v.as_array())
        else {
            return Ok(());
        };
        for row in rows {
            let Some(doc_id) = row.get("_docID").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(group_id) = row.get("group_id").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(cmd_json) = row.get("command_json").and_then(|v| v.as_str()) else {
                continue;
            };
            let request_id = row
                .get("request_id")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let principal_str = row
                .get("principal_did")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            // Always pass Some(principal) from RaftCommand documents (empty string when unstamped)
            // so actor-bound commands (locks, tasks, barriers, votes) CANNOT bypass principal checks
            // via an unstamped GraphQL insert while actor-less KV/enqueue commands still succeed.
            let principal_did = Some(principal_str.clone());
            let (status, result_json) = if serde_json::from_str::<serde_json::Value>(cmd_json)
                .ok()
                .and_then(|v| v.get("op").and_then(|o| o.as_str()).map(str::to_owned))
                .as_deref()
                == Some("recovery_checkpoint")
            {
                match tokio::time::timeout(
                    Duration::from_secs(15),
                    self.anchor_checkpoint(group_id),
                )
                .await
                {
                    Ok(Ok(cp)) => (
                        "committed",
                        serde_json::json!({
                            "checkpoint_id": cp.checkpoint_id,
                            "parent_ids": cp.parent_ids,
                            "term": cp.term,
                            "last_index": cp.last_index,
                            "state_sha256": cp.state_sha256,
                        })
                        .to_string(),
                    ),
                    Ok(Err(err)) => (
                        "error",
                        serde_json::json!({ "error": err.to_string() }).to_string(),
                    ),
                    Err(_) => (
                        "error",
                        serde_json::json!({ "error": "checkpoint anchor timed out" }).to_string(),
                    ),
                }
            } else {
                match serde_json::from_str::<CoordCommand>(cmd_json) {
                    Ok(mut cmd) => {
                        // If Gents cryptographically stamped `principal_did` (`caller_did`)
                        // and the caller omitted an explicit actor DID, default it to the
                        // verified principal so agents don't need to hardcode their own DID.
                        if !principal_str.is_empty() {
                            match &mut cmd {
                                CoordCommand::LockAcquire { holder_did, .. }
                                | CoordCommand::LockRenew { holder_did, .. }
                                | CoordCommand::LockRelease { holder_did, .. }
                                    if holder_did.is_empty() =>
                                {
                                    *holder_did = principal_str.clone();
                                }
                                CoordCommand::TaskClaim { worker_did, .. }
                                | CoordCommand::TaskHeartbeat { worker_did, .. }
                                | CoordCommand::TaskAck { worker_did, .. }
                                | CoordCommand::TaskNack { worker_did, .. }
                                | CoordCommand::TaskFail { worker_did, .. }
                                    if worker_did.is_empty() =>
                                {
                                    *worker_did = principal_str.clone();
                                }
                                CoordCommand::BarrierArrive {
                                    participant_did, ..
                                } if participant_did.is_empty() => {
                                    *participant_did = principal_str.clone();
                                }
                                CoordCommand::VotePropose { proposer_did, .. }
                                    if proposer_did.is_empty() =>
                                {
                                    *proposer_did = principal_str.clone();
                                }
                                CoordCommand::VoteCast { voter_did, .. }
                                    if voter_did.is_empty() =>
                                {
                                    *voter_did = principal_str.clone();
                                }
                                _ => {}
                            }
                        }
                        match tokio::time::timeout(
                            Duration::from_secs(15),
                            self.propose_idempotent(group_id, request_id, principal_did, cmd),
                        )
                        .await
                        {
                            Ok(Ok((index, output))) => (
                                "committed",
                                serde_json::json!({ "index": index, "output": output }).to_string(),
                            ),
                            Ok(Err(err)) => (
                                "error",
                                serde_json::json!({ "error": err.to_string() }).to_string(),
                            ),
                            Err(_) => (
                                "error",
                                serde_json::json!({ "error": "proposal timed out; retry with same request_id" })
                                    .to_string(),
                            ),
                        }
                    }
                    Err(err) => (
                        "error",
                        serde_json::json!({ "error": format!("invalid command_json: {err}") })
                            .to_string(),
                    ),
                }
            };
            let escaped = escape_gql(&result_json);
            let m = format!(
                r#"mutation {{ update_RaftCommand(docID: "{doc_id}", input: {{ status: "{status}", result_json: "{escaped}" }}) {{ _docID }} }}"#
            );
            let upd = self.node.execute(&m).await;
            if upd.has_errors() {
                warn!(doc_id, status, errors = ?upd.errors, "failed updating RaftCommand status");
            }
        }
        Ok(())
    }

    async fn resume_persisted_groups(&self) -> Result<()> {
        let ids = self.store.list_group_ids().await?;
        for gid in ids {
            if let Some(loaded) = self.store.load_group(&gid).await? {
                info!(group = %gid, term = loaded.hard_state.current_term, entries = loaded.entries.len(), "resuming persisted raft group");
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

    /// Bootstrap a new ad hoc Raft group on this node with initial voters `(did, peer_addr)`.
    pub async fn create_group(
        &self,
        group_id: impl Into<String>,
        voters: Vec<(String, String)>,
    ) -> Result<()> {
        let group_id = group_id.into();
        if voters.is_empty() {
            bail!("raft group {group_id:?} requires at least one initial voter");
        }
        let _guard = self.create_lock.lock().await;
        if self.groups.read().await.contains_key(&group_id) {
            bail!("raft group {group_id:?} already exists on this node");
        }
        let voter_dids: Vec<String> = voters.iter().map(|(d, _)| d.clone()).collect();
        let peer_addrs: BTreeMap<String, String> = voters.into_iter().collect();
        let meta = GroupMeta {
            group_id: group_id.clone(),
            initial_conf: ConfState::with_voters(voter_dids),
            peer_addrs,
            last_checkpoint_id: None,
        };
        self.store.create_group_meta_if_absent(meta.clone()).await?;
        self.spawn_group_actor(meta, HardState::default(), None, Vec::new())
            .await
    }

    /// Join an existing Raft group as a blank node (awaiting `AddLearner` + snapshot/log catch-up
    /// from the cluster's leader).
    pub async fn join_group(
        &self,
        group_id: impl Into<String>,
        known_peers: Vec<(String, String)>,
    ) -> Result<()> {
        let group_id = group_id.into();
        let _guard = self.create_lock.lock().await;
        if self.groups.read().await.contains_key(&group_id) {
            bail!("raft group {group_id:?} already exists on this node");
        }
        let peer_addrs: BTreeMap<String, String> = known_peers.into_iter().collect();
        let meta = GroupMeta {
            group_id: group_id.clone(),
            initial_conf: ConfState::default(),
            peer_addrs,
            last_checkpoint_id: None,
        };
        self.store.create_group_meta_if_absent(meta.clone()).await?;
        self.spawn_group_actor(meta, HardState::default(), None, Vec::new())
            .await
    }

    /// Reset a node's local Raft state for `group_id` back to a clean blank
    /// replica so it can safely rejoin a reconciled/new-epoch cluster via
    /// `AddLearner` + chunked SHA-256 `InstallSnapshot` without stale WAL entries.
    pub async fn rejoin_group(
        &self,
        group_id: impl Into<String>,
        known_peers: Vec<(String, String)>,
    ) -> Result<()> {
        let group_id = group_id.into();
        let _guard = self.create_lock.lock().await;
        self.stop_group_actor(&group_id).await;
        let peer_addrs: BTreeMap<String, String> = known_peers.into_iter().collect();
        let meta = GroupMeta {
            group_id: group_id.clone(),
            initial_conf: ConfState::default(),
            peer_addrs,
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

    async fn spawn_group_actor(
        &self,
        meta: GroupMeta,
        hard_state: HardState,
        snapshot: Option<defra_raft_core::SnapshotData>,
        entries: Vec<defra_raft_core::RaftEntry>,
    ) -> Result<()> {
        let group_id = meta.group_id.clone();
        let mut cfg = RaftConfig::new(self.self_did.clone());
        let timeout_ticks = rand::rng()
            .random_range(self.timing.election_timeout_min_ticks..=self.timing.election_timeout_max_ticks);
        cfg.election_timeout_ticks = timeout_ticks;
        cfg.heartbeat_interval_ticks = self.timing.heartbeat_interval_ticks;
        cfg.max_entries_per_append = self.timing.max_entries_per_append;
        cfg.max_append_bytes = self.timing.max_append_bytes;
        cfg.snapshot_chunk_bytes = self
            .timing
            .snapshot_chunk_bytes
            .clamp(1, MAX_SNAPSHOT_CHUNK_BYTES);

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
        let raft = RaftNode::new(cfg, hard_state, snapshot, entries, meta.initial_conf.clone());

        let (tx, rx) = mpsc::unbounded_channel();
        let initial_clock = sm.state().clock_tick;
        let projector = ViewProjector::spawn(Arc::clone(&self.node), group_id.clone());
        let actor = GroupActor {
            group_id: group_id.clone(),
            node: Arc::clone(&self.node),
            store: self.store.clone(),
            timing: self.timing.clone(),
            meta,
            raft,
            sm,
            rx,
            peer_senders: BTreeMap::new(),
            projector,
            last_stamped_tick: initial_clock,
            pending_proposals: BTreeMap::new(),
            pending_conf: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_read_req_id: 1,
            uncompacted_applied: 0,
        };
        let task = tokio::spawn(actor.run());
        self.groups
            .write()
            .await
            .insert(group_id, GroupHandle { tx, task });
        Ok(())
    }

    async fn group_tx(&self, group_id: &str) -> Result<mpsc::UnboundedSender<GroupReq>> {
        self.groups
            .read()
            .await
            .get(group_id)
            .map(|h| h.tx.clone())
            .ok_or_else(|| anyhow!("unknown raft group {group_id:?}"))
    }

    pub async fn status(&self, group_id: &str) -> Result<GroupStatus> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::Status { reply: reply_tx })
            .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await.map_err(|_| anyhow!("group actor dropped reply"))
    }

    pub async fn propose(&self, group_id: &str, cmd: CoordCommand) -> Result<(u64, CoordOutput)> {
        self.propose_idempotent(group_id, None, None, cmd).await
    }

    pub async fn propose_idempotent(
        &self,
        group_id: &str,
        request_id: Option<String>,
        principal_did: Option<String>,
        cmd: CoordCommand,
    ) -> Result<(u64, CoordOutput)> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::Propose {
            request_id,
            principal_did,
            cmd,
            reply: reply_tx,
        })
        .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    pub async fn propose_conf_change(
        &self,
        group_id: &str,
        action: ConfChangeAction,
        target_did: impl Into<String>,
        target_addr: Option<String>,
    ) -> Result<u64> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::ProposeConf {
            action,
            target_did: target_did.into(),
            target_addr,
            reply: reply_tx,
        })
        .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    pub async fn update_peer_addr(
        &self,
        group_id: &str,
        did: impl Into<String>,
        addr: impl Into<String>,
    ) -> Result<()> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::UpdatePeerAddr {
            did: did.into(),
            addr: addr.into(),
            reply: reply_tx,
        })
        .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    pub async fn read_index(&self, group_id: &str) -> Result<u64> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::ReadIndex { reply: reply_tx })
            .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    pub async fn transfer_leader(&self, group_id: &str, target_did: impl Into<String>) -> Result<()> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::TransferLeader {
            target_did: target_did.into(),
            reply: reply_tx,
        })
        .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    pub async fn compact_now(&self, group_id: &str) -> Result<u64> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::CompactNow { reply: reply_tx })
            .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    /// Snapshot and anchor the current committed coordination state as a
    /// content-addressed `RaftCheckpoint` document in DefraDB's Merkle-DAG.
    pub async fn anchor_checkpoint(&self, group_id: &str) -> Result<StoredCheckpoint> {
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::AnchorCheckpoint { reply: reply_tx })
            .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("group actor dropped reply"))?
            .map_err(|e| anyhow!(e))
    }

    /// Idempotently import `RaftCheckpoint` documents gathered from surviving
    /// peers into this node's DefraDB checkpoint DAG before inspection/reconciliation.
    pub async fn import_checkpoints(&self, checkpoints: &[StoredCheckpoint]) -> Result<usize> {
        for cp in checkpoints {
            // Verify content integrity before admitting into the local checkpoint DAG.
            let _ = cp.parse_state()?;
            anchor_checkpoint_doc(&self.node, cp).await?;
        }
        Ok(checkpoints.len())
    }

    /// Inspect all `RaftCheckpoint` documents for `group_id` in DefraDB using
    /// the Lean-verified `inspect_checkpoints` lineage analyzer.
    pub async fn inspect_recovery(&self, group_id: &str) -> Result<RecoveryInspection> {
        let checkpoints = list_checkpoints(&self.node, group_id).await?;
        let nodes: Vec<CheckpointNode> = checkpoints.iter().map(StoredCheckpoint::to_node).collect();
        let lineage = inspect_checkpoints(&nodes);
        Ok(RecoveryInspection {
            group_id: group_id.to_owned(),
            lineage,
            checkpoints,
        })
    }

    async fn stop_group_actor(&self, group_id: &str) {
        let handle = self.groups.write().await.remove(group_id);
        if let Some(h) = handle {
            let _ = h.tx.send(GroupReq::Shutdown);
            let _ = h.task.await;
        }
    }

    /// Explicitly force-recover a quorum-lost group into a new voter set from a
    /// chosen `RaftCheckpoint` (or the current local state), preserving the
    /// causal `parent_checkpoint_id` link in DefraDB's Merkle-DAG so any
    /// accidental dual force-recovery is immediately exposed as a fork.
    pub async fn force_recover_group(
        &self,
        group_id: impl Into<String>,
        voters: Vec<(String, String)>,
        from_checkpoint_id: Option<String>,
    ) -> Result<StoredCheckpoint> {
        let group_id = group_id.into();
        if voters.is_empty() {
            bail!("force recovery requires at least one voter");
        }
        let _guard = self.create_lock.lock().await;
        let checkpoints = list_checkpoints(&self.node, &group_id).await?;

        let (parent_id, base_term, base_index, mut state) = if let Some(ref cid) =
            from_checkpoint_id
        {
            let cp = checkpoints
                .iter()
                .find(|c| c.checkpoint_id == *cid)
                .ok_or_else(|| anyhow!("checkpoint {cid:?} not found for group {group_id:?}"))?;
            (
                Some(cp.checkpoint_id.clone()),
                cp.term,
                cp.last_index,
                cp.parse_state()?,
            )
        } else if let Ok(st) = self.status(&group_id).await {
            let cs = self.coord_state(&group_id, false).await?;
            let loaded_parent = self
                .store
                .load_group(&group_id)
                .await?
                .and_then(|l| l.meta.last_checkpoint_id);
            (loaded_parent, st.term, st.applied_index, cs)
        } else {
            bail!(
                "force recovery requires either an active local group or an explicit from_checkpoint_id"
            );
        };

        self.stop_group_actor(&group_id).await;

        let new_term = base_term.saturating_add(1);
        let snap_index = base_index.max(1);
        state.last_applied_index = snap_index;
        let voter_dids: Vec<String> = voters.iter().map(|(d, _)| d.clone()).collect();
        let peer_addrs: BTreeMap<String, String> = voters.into_iter().collect();
        let conf = ConfState::with_voters(voter_dids.clone());
        let state_json = serde_json::to_string(&state)?;
        let state_sha256 = sha256_hex(state_json.as_bytes());
        let parent_ids: Vec<String> = parent_id.into_iter().collect();
        let checkpoint_id = compute_checkpoint_id(
            &group_id,
            &parent_ids,
            new_term,
            snap_index,
            &voter_dids,
            &state_sha256,
        );
        let cp = StoredCheckpoint {
            checkpoint_id: checkpoint_id.clone(),
            parent_ids,
            group_id: group_id.clone(),
            term: new_term,
            last_index: snap_index,
            voters: voter_dids,
            state_sha256,
            state_json: state_json.clone(),
        };
        anchor_checkpoint_doc(&self.node, &cp).await?;

        let meta = GroupMeta {
            group_id: group_id.clone(),
            initial_conf: conf.clone(),
            peer_addrs,
            last_checkpoint_id: Some(checkpoint_id),
        };
        let hard_state = HardState {
            current_term: new_term,
            voted_for: None,
        };
        let snapshot = SnapshotData {
            meta: SnapshotMeta {
                index: snap_index,
                term: new_term,
                conf,
            },
            bytes: state_json.into_bytes(),
        };
        self.store
            .reset_group_for_recovery(meta.clone(), hard_state.clone(), snapshot.clone())
            .await?;
        let _ = project_coord_state(&self.node, &group_id, &state).await;
        self.spawn_group_actor(meta, hard_state, Some(snapshot), Vec::new())
            .await?;
        Ok(cp)
    }

    /// Reconcile two forked recovery branches discovered in DefraDB's
    /// `RaftCheckpoint` DAG using the Lean-verified `reconcile_forked_state`
    /// merge rule: strictly raises `max_fencing_token` above both branches,
    /// invalidates all pre-fork leases, requeues all pre-fork claimed tasks,
    /// preserves every task from both sides, surfaces explicit KV/task
    /// conflicts, and boots a fresh fenced Raft epoch at `term = max + 1`.
    pub async fn reconcile_forked_recovery(
        &self,
        group_id: impl Into<String>,
        voters: Vec<(String, String)>,
        head_a_id: Option<String>,
        head_b_id: Option<String>,
    ) -> Result<RecoveryReconcileReport> {
        let group_id = group_id.into();
        if voters.is_empty() {
            bail!("reconciled recovery requires at least one voter");
        }
        let _guard = self.create_lock.lock().await;
        let checkpoints = list_checkpoints(&self.node, &group_id).await?;
        let nodes: Vec<CheckpointNode> = checkpoints.iter().map(StoredCheckpoint::to_node).collect();
        let lineage = inspect_checkpoints(&nodes);

        let (ha_id, hb_id) = match (head_a_id, head_b_id) {
            (Some(a), Some(b)) => (a, b),
            _ => {
                if lineage.head_ids.len() < 2 {
                    bail!(
                        "expected at least 2 forked checkpoint heads for group {group_id:?}, found {:?}",
                        lineage.head_ids
                    );
                }
                (lineage.head_ids[0].clone(), lineage.head_ids[1].clone())
            }
        };

        let cp_a = checkpoints
            .iter()
            .find(|c| c.checkpoint_id == ha_id)
            .ok_or_else(|| anyhow!("head checkpoint {ha_id:?} not found"))?;
        let cp_b = checkpoints
            .iter()
            .find(|c| c.checkpoint_id == hb_id)
            .ok_or_else(|| anyhow!("head checkpoint {hb_id:?} not found"))?;
        let lca_id = find_lca(&nodes, &ha_id, &hb_id);
        let lca_state = match lca_id.as_ref() {
            Some(lid) => match checkpoints.iter().find(|c| c.checkpoint_id == *lid) {
                Some(cp_l) => Some(cp_l.parse_state()?),
                None => None,
            },
            None => None,
        };
        let state_a = cp_a.parse_state()?;
        let state_b = cp_b.parse_state()?;

        let reconcile = reconcile_forked_state(lca_state.as_ref(), &state_a, &state_b);
        let new_term = cp_a.term.max(cp_b.term).saturating_add(1);
        let snap_index = cp_a.last_index.max(cp_b.last_index).max(1);

        let mut boot_state = reconcile.merged.clone();
        boot_state.last_applied_index = snap_index;

        self.stop_group_actor(&group_id).await;

        let voter_dids: Vec<String> = voters.iter().map(|(d, _)| d.clone()).collect();
        let peer_addrs: BTreeMap<String, String> = voters.into_iter().collect();
        let conf = ConfState::with_voters(voter_dids.clone());
        let state_json = serde_json::to_string(&boot_state)?;
        let state_sha256 = sha256_hex(state_json.as_bytes());
        let merge_parents = vec![ha_id.clone(), hb_id.clone()];
        let checkpoint_id = compute_checkpoint_id(
            &group_id,
            &merge_parents,
            new_term,
            snap_index,
            &voter_dids,
            &state_sha256,
        );
        let checkpoint = StoredCheckpoint {
            checkpoint_id: checkpoint_id.clone(),
            parent_ids: merge_parents,
            group_id: group_id.clone(),
            term: new_term,
            last_index: snap_index,
            voters: voter_dids,
            state_sha256,
            state_json: state_json.clone(),
        };
        anchor_checkpoint_doc(&self.node, &checkpoint).await?;

        let meta = GroupMeta {
            group_id: group_id.clone(),
            initial_conf: conf.clone(),
            peer_addrs,
            last_checkpoint_id: Some(checkpoint_id),
        };
        let hard_state = HardState {
            current_term: new_term,
            voted_for: None,
        };
        let snapshot = SnapshotData {
            meta: SnapshotMeta {
                index: snap_index,
                term: new_term,
                conf,
            },
            bytes: state_json.into_bytes(),
        };
        self.store
            .reset_group_for_recovery(meta.clone(), hard_state.clone(), snapshot.clone())
            .await?;
        let _ = project_coord_state(&self.node, &group_id, &boot_state).await;
        self.spawn_group_actor(meta, hard_state, Some(snapshot), Vec::new())
            .await?;

        Ok(RecoveryReconcileReport {
            group_id,
            lineage,
            head_a_id: ha_id,
            head_b_id: hb_id,
            lca_id,
            new_term,
            checkpoint,
            reconcile,
        })
    }

    pub async fn coord_state(&self, group_id: &str, linearizable: bool) -> Result<CoordState> {
        if linearizable {
            self.read_index(group_id).await?;
        }
        let tx = self.group_tx(group_id).await?;
        let (reply_tx, rx) = oneshot::channel();
        tx.send(GroupReq::SnapshotCoord { reply: reply_tx })
            .map_err(|_| anyhow!("group actor stopped"))?;
        rx.await.map_err(|_| anyhow!("group actor dropped reply"))
    }

    pub async fn kv_get(&self, group_id: &str, key: &str, linearizable: bool) -> Result<Option<KvEntry>> {
        let state = self.coord_state(group_id, linearizable).await?;
        Ok(state.kv.into_iter().find(|e| e.key == key))
    }

    pub async fn lease_get(
        &self,
        group_id: &str,
        name: &str,
        linearizable: bool,
    ) -> Result<Option<LeaseEntry>> {
        let state = self.coord_state(group_id, linearizable).await?;
        Ok(state.leases.into_iter().find(|l| l.name == name))
    }

    pub async fn task_get(
        &self,
        group_id: &str,
        task_id: &str,
        linearizable: bool,
    ) -> Result<Option<TaskEntry>> {
        let state = self.coord_state(group_id, linearizable).await?;
        Ok(state.tasks.into_iter().find(|t| t.task_id == task_id))
    }

    pub async fn task_list(
        &self,
        group_id: &str,
        queue: Option<&str>,
        linearizable: bool,
    ) -> Result<Vec<TaskEntry>> {
        let state = self.coord_state(group_id, linearizable).await?;
        Ok(state
            .tasks
            .into_iter()
            .filter(|t| queue.is_none_or(|q| t.queue == q))
            .collect())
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

const PEER_SEND_QUEUE_CAP: usize = 8;

/// Bounded, single in-flight outbound sender per peer DID.
/// Guarantees at most 1 active `defra-pinc` stream per peer per group, prevents dead/slow
/// peers from spawning unbounded tasks, and coalesces stale heartbeats under backpressure.
struct PeerSender {
    queue: Arc<std::sync::Mutex<VecDeque<(String, RaftEnvelope)>>>,
    notify: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl PeerSender {
    fn spawn(node: Arc<defra_node::Node>) -> Self {
        let queue: Arc<std::sync::Mutex<VecDeque<(String, RaftEnvelope)>>> =
            Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(PEER_SEND_QUEUE_CAP)));
        let notify = Arc::new(tokio::sync::Notify::new());
        let q_clone = Arc::clone(&queue);
        let n_clone = Arc::clone(&notify);
        let task = tokio::spawn(async move {
            loop {
                let next = { q_clone.lock().unwrap().pop_front() };
                let Some((peer_addr, envelope)) = next else {
                    n_clone.notified().await;
                    continue;
                };
                if let Err(err) = send_envelope(&node, &peer_addr, &envelope).await {
                    debug!(to = %peer_addr, %err, "raft send failed (will retry on heartbeat)");
                }
            }
        });
        Self {
            queue,
            notify,
            task,
        }
    }

    fn enqueue(&self, peer_addr: String, envelope: RaftEnvelope) {
        let mut q = self.queue.lock().unwrap();
        // Coalesce queued InstallSnapshotReq chunks to at most one latest chunk per peer
        // so a crashed follower can never cause unbounded memory growth.
        if matches!(envelope.msg, RaftMessage::InstallSnapshotReq { .. }) {
            q.retain(|(_, env)| !matches!(env.msg, RaftMessage::InstallSnapshotReq { .. }));
        }
        if q.len() >= PEER_SEND_QUEUE_CAP {
            // Strictly enforce PEER_SEND_QUEUE_CAP for ALL message classes:
            // prefer evicting empty heartbeats, then older AppendEntriesReq, then oldest non-TimeoutNow.
            if let Some(pos) = q.iter().position(|(_, env)| {
                matches!(
                    env.msg,
                    RaftMessage::AppendEntriesReq { ref entries, .. } if entries.is_empty()
                )
            }) {
                q.remove(pos);
            } else if let Some(pos) = q
                .iter()
                .position(|(_, env)| matches!(env.msg, RaftMessage::AppendEntriesReq { .. }))
            {
                q.remove(pos);
            } else if matches!(envelope.msg, RaftMessage::AppendEntriesReq { .. }) {
                return;
            } else if let Some(pos) = q
                .iter()
                .position(|(_, env)| !matches!(env.msg, RaftMessage::TimeoutNow { .. }))
            {
                q.remove(pos);
            } else {
                q.pop_front();
            }
        }
        q.push_back((peer_addr, envelope));
        drop(q);
        self.notify.notify_one();
    }
}

impl Drop for PeerSender {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Asynchronous coalescing projector that writes `RaftGroupStatus` and `CoordState` views
/// to local non-`@branchable` DefraDB collections off the Raft tick/heartbeat hot path.
struct ViewProjector {
    status_tx: tokio::sync::watch::Sender<Option<GroupStatus>>,
    coord_tx: tokio::sync::watch::Sender<Option<CoordState>>,
    task: tokio::task::JoinHandle<()>,
}

impl ViewProjector {
    fn spawn(node: Arc<defra_node::Node>, group_id: String) -> Self {
        let (status_tx, mut status_rx) = tokio::sync::watch::channel::<Option<GroupStatus>>(None);
        let (coord_tx, mut coord_rx) = tokio::sync::watch::channel::<Option<CoordState>>(None);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    res = status_rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                        let st = status_rx.borrow_and_update().clone();
                        if let Some(status) = st {
                            let _ = project_group_status(&node, &status).await;
                        }
                    }
                    res = coord_rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                        let cs = coord_rx.borrow_and_update().clone();
                        if let Some(state) = cs {
                            let _ = project_coord_state(&node, &group_id, &state).await;
                        }
                    }
                }
            }
        });
        Self {
            status_tx,
            coord_tx,
            task,
        }
    }

    fn publish_status(&self, status: GroupStatus) {
        let _ = self.status_tx.send(Some(status));
    }

    fn publish_coord(&self, state: CoordState) {
        let _ = self.coord_tx.send(Some(state));
    }
}

impl Drop for ViewProjector {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct GroupActor {
    group_id: String,
    node: Arc<defra_node::Node>,
    store: RegolithRaftStore,
    timing: HostTiming,
    meta: GroupMeta,
    raft: RaftNode,
    sm: CoordinationStateMachine,
    rx: mpsc::UnboundedReceiver<GroupReq>,
    peer_senders: BTreeMap<String, PeerSender>,
    projector: ViewProjector,
    last_stamped_tick: u64,
    pending_proposals: BTreeMap<(u64, u64), oneshot::Sender<Result<(u64, CoordOutput), String>>>,
    pending_conf: BTreeMap<(u64, u64), oneshot::Sender<Result<u64, String>>>,
    pending_reads: BTreeMap<u64, oneshot::Sender<Result<u64, String>>>,
    next_read_req_id: u64,
    uncompacted_applied: u64,
}

impl GroupActor {
    fn is_authorized_rpc(&self, did: &str, msg: &RaftMessage) -> bool {
        let kind = self.raft.conf().member_kind(did);
        let election_or_transfer = matches!(
            msg,
            RaftMessage::PreVoteReq { .. }
                | RaftMessage::RequestVoteReq { .. }
                | RaftMessage::TimeoutNow { .. }
        );
        match kind {
            MemberKind::Voter => true,
            // Learners cannot start elections or trigger leadership transfers, but may
            // deliver AppendEntries/InstallSnapshot in case they were promoted on a majority
            // quorum that this lagging follower has not yet applied.
            MemberKind::Learner => !election_or_transfer,
            MemberKind::Absent => {
                // Only a blank joining node not yet in `conf` trusts its bootstrap `peer_addrs`.
                // Once this node is in `conf`, removed ex-members can NEVER inject Raft RPCs.
                self.raft.conf().member_kind(self.raft.self_did()) == MemberKind::Absent
                    && self.meta.peer_addrs.contains_key(did)
            }
        }
    }

    async fn run(mut self) {
        self.projector.publish_status(self.current_status());
        let mut ticker = tokio::time::interval(self.timing.tick_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let actions = self.raft.tick();
                    if !self.execute_actions(actions).await {
                        break;
                    }
                }
                maybe_req = self.rx.recv() => {
                    let Some(req) = maybe_req else { break; };
                    match req {
                        GroupReq::Shutdown => break,
                        GroupReq::Inbound(inbound) => {
                            if !self.is_authorized_rpc(&inbound.verified_did, &inbound.envelope.msg)
                            {
                                warn!(
                                    group = %self.group_id,
                                    did = %inbound.verified_did,
                                    "dropping raft RPC from unauthorized peer DID or role"
                                );
                                continue;
                            }
                            self.meta
                                .peer_addrs
                                .entry(inbound.verified_did.clone())
                                .or_insert(inbound.peer_id);
                            let actions =
                                self.raft
                                    .step_message_with_validator(inbound.envelope.msg, |snap| {
                                        serde_json::from_slice::<CoordState>(&snap.bytes)
                                            .is_ok_and(|c| c.last_applied_index == snap.meta.index)
                                    });
                            if !self.execute_actions(actions).await {
                                break;
                            }
                        }
                        GroupReq::Propose {
                            request_id,
                            principal_did,
                            cmd,
                            reply,
                        } => {
                            let stamped_tick = self.stamp_leader_tick(&cmd);
                            let envelope = ReplicatedCommand {
                                request_id,
                                leader_tick: stamped_tick,
                                principal_did,
                                cmd,
                            };
                            match serde_json::to_vec(&envelope) {
                                Ok(bytes) => {
                                    let term = self.raft.current_term();
                                    match self.raft.propose_command(bytes) {
                                        Ok((idx, actions)) => {
                                            self.pending_proposals.insert((term, idx), reply);
                                            if !self.execute_actions(actions).await {
                                                break;
                                            }
                                        }
                                        Err(err) => {
                                            let _ = reply.send(Err(err.to_string()));
                                        }
                                    }
                                }
                                Err(err) => {
                                    let _ = reply.send(Err(err.to_string()));
                                }
                            }
                        }
                        GroupReq::ProposeConf { action, target_did, target_addr, reply } => {
                            let term = self.raft.current_term();
                            match self.raft.propose_conf_change_with_addr(
                                action,
                                target_did.clone(),
                                target_addr.clone(),
                            ) {
                                Ok((idx, actions)) => {
                                    // Persist target_addr ONLY after leadership & conf-change validation succeed.
                                    if let Some(addr) = target_addr {
                                        self.meta.peer_addrs.insert(target_did, addr);
                                        if let Err(err) =
                                            self.store.save_group_meta(self.meta.clone()).await
                                        {
                                            warn!(group = %self.group_id, %err, "failed persisting peer_addr for accepted conf change");
                                        }
                                    }
                                    self.pending_conf.insert((term, idx), reply);
                                    if !self.execute_actions(actions).await {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    let _ = reply.send(Err(err.to_string()));
                                }
                            }
                        }
                        GroupReq::ReadIndex { reply } => {
                            let req_id = self.next_read_req_id;
                            self.next_read_req_id += 1;
                            match self.raft.request_read_index(req_id) {
                                Ok(actions) => {
                                    self.pending_reads.insert(req_id, reply);
                                    if !self.execute_actions(actions).await {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    let _ = reply.send(Err(err.to_string()));
                                }
                            }
                        }
                        GroupReq::TransferLeader { target_did, reply } => {
                            match self.raft.transfer_leader(&target_did) {
                                Ok(actions) => {
                                    let ok = self.execute_actions(actions).await;
                                    let _ = reply.send(Ok(()));
                                    if !ok {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    let _ = reply.send(Err(err.to_string()));
                                }
                            }
                        }
                        GroupReq::UpdatePeerAddr { did, addr, reply } => {
                            self.meta.peer_addrs.insert(did.clone(), addr);
                            // Drop any existing PeerSender stuck dialing the old address.
                            self.peer_senders.remove(&did);
                            let res = self
                                .store
                                .save_group_meta(self.meta.clone())
                                .await
                                .map_err(|e| e.to_string());
                            let _ = reply.send(res);
                        }
                        GroupReq::CompactNow { reply } => {
                            let res = self.perform_compaction(0).await;
                            let _ = reply.send(res);
                        }
                        GroupReq::AnchorCheckpoint { reply } => {
                            let res = self.anchor_current_checkpoint().await;
                            let _ = reply.send(res);
                        }
                        GroupReq::Status { reply } => {
                            let _ = reply.send(self.current_status());
                        }
                        GroupReq::SnapshotCoord { reply } => {
                            let _ = reply.send(self.sm.state().clone());
                        }
                    }
                }
            }
        }
        self.fail_all_pending("raft group actor halted");
    }

    fn current_status(&self) -> GroupStatus {
        GroupStatus {
            group_id: self.group_id.clone(),
            self_did: self.raft.self_did().to_owned(),
            role: self.raft.role(),
            term: self.raft.current_term(),
            leader_did: self.raft.leader_did().map(str::to_owned),
            commit_index: self.raft.commit_index(),
            committed_in_current_term: self.raft.term_at(self.raft.commit_index())
                == Some(self.raft.current_term()),
            applied_index: self.sm.last_applied(),
            snapshot_index: self.raft.snapshot_index(),
            voters: self.raft.conf().voters.clone(),
            learners: self.raft.conf().learners.clone(),
        }
    }

    fn fail_all_pending(&mut self, err: &str) {
        for (_, tx) in std::mem::take(&mut self.pending_proposals) {
            let _ = tx.send(Err(err.to_owned()));
        }
        for (_, tx) in std::mem::take(&mut self.pending_conf) {
            let _ = tx.send(Err(err.to_owned()));
        }
        for (_, tx) in std::mem::take(&mut self.pending_reads) {
            let _ = tx.send(Err(err.to_owned()));
        }
    }

    fn stamp_leader_tick(&mut self, cmd: &CoordCommand) -> Option<u64> {
        let explicit = match cmd {
            CoordCommand::LockAcquire { now_tick, .. }
            | CoordCommand::LockRenew { now_tick, .. }
            | CoordCommand::TaskClaim { now_tick, .. }
            | CoordCommand::TaskHeartbeat { now_tick, .. }
            | CoordCommand::TaskAck { now_tick, .. }
            | CoordCommand::TaskNack { now_tick, .. }
            | CoordCommand::TaskFail { now_tick, .. } => *now_tick,
            _ => return None,
        };
        let raw = if self.timing.allow_client_ticks && explicit > 0 {
            explicit
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_millis() as u64)
        };
        let floor = self.sm.state().clock_tick.max(self.last_stamped_tick);
        let stamped = advance_clock(floor, raw);
        self.last_stamped_tick = stamped;
        Some(stamped)
    }

    fn fail_pending_step_down(&mut self) {
        // Already-appended proposals may have replicated to a quorum before step-down,
        // so report OutcomeUnknown (prompting idempotent retry with the same request_id).
        for ((term, index), tx) in std::mem::take(&mut self.pending_proposals) {
            let err = ProposeError::OutcomeUnknown { index, term }.to_string();
            let _ = tx.send(Err(err));
        }
        let not_leader = ProposeError::NotLeader {
            leader: self.raft.leader_did().map(str::to_owned),
        }
        .to_string();
        for (_, tx) in std::mem::take(&mut self.pending_conf) {
            let _ = tx.send(Err(not_leader.clone()));
        }
        for (_, tx) in std::mem::take(&mut self.pending_reads) {
            let _ = tx.send(Err(not_leader.clone()));
        }
    }

    async fn perform_compaction(&mut self, keep_trailing: u64) -> Result<u64, String> {
        let applied = self.sm.last_applied().min(self.raft.commit_index());
        // Automatic compaction keeps a small trailing log window (`keep_trailing`) so slightly
        // lagging followers catch up via AppendEntries without needing a full snapshot.
        let snap_idx = if keep_trailing > 0 {
            if applied.saturating_sub(self.raft.snapshot_index()) <= keep_trailing {
                return Ok(self.raft.snapshot_index());
            }
            applied
        } else {
            applied
        };
        if snap_idx <= self.raft.snapshot_index() {
            return Ok(self.raft.snapshot_index());
        }
        let bytes = serde_json::to_vec(self.sm.state()).map_err(|e| e.to_string())?;
        // Persist snapshot BEFORE dropping in-memory log prefix.
        let Some(snap) = self.raft.prepare_snapshot(snap_idx, bytes) else {
            self.uncompacted_applied = 0;
            return Ok(self.raft.snapshot_index());
        };
        self.store
            .save_snapshot_and_compact(&self.group_id, snap.clone(), false)
            .await
            .map_err(|e| e.to_string())?;
        self.raft.commit_compaction(snap);
        self.uncompacted_applied = 0;
        let _ = self.anchor_current_checkpoint().await;
        Ok(snap_idx)
    }

    async fn anchor_current_checkpoint(&mut self) -> Result<StoredCheckpoint, String> {
        let state = self.sm.state().clone();
        let state_json = serde_json::to_string(&state).map_err(|e| e.to_string())?;
        let state_sha256 = sha256_hex(state_json.as_bytes());
        let term = self.raft.current_term();
        let last_index = self.sm.last_applied().min(self.raft.commit_index());
        let parent_ids: Vec<String> = self.meta.last_checkpoint_id.clone().into_iter().collect();
        let voters: Vec<String> = self.raft.conf().voters.iter().cloned().collect();
        let checkpoint_id = compute_checkpoint_id(
            &self.group_id,
            &parent_ids,
            term,
            last_index,
            &voters,
            &state_sha256,
        );
        let cp = StoredCheckpoint {
            checkpoint_id: checkpoint_id.clone(),
            parent_ids,
            group_id: self.group_id.clone(),
            term,
            last_index,
            voters,
            state_sha256,
            state_json,
        };
        anchor_checkpoint_doc(&self.node, &cp)
            .await
            .map_err(|e| e.to_string())?;
        if self.meta.last_checkpoint_id.as_deref() != Some(checkpoint_id.as_str()) {
            self.meta.last_checkpoint_id = Some(checkpoint_id);
            let _ = self.store.save_group_meta(self.meta.clone()).await;
        }
        Ok(cp)
    }

    /// Execute actions emitted by `RaftNode`. Returns `false` if durable persistence
    /// failed (fail-closed: the caller MUST halt the group actor immediately!).
    async fn execute_actions(&mut self, actions: Vec<RaftAction>) -> bool {
        // Phase 1: Durable persistence FIRST (fsync before any network Send!).
        let mut outbound: VecDeque<(String, defra_raft_core::RaftMessage)> = VecDeque::new();
        let mut commit_target: Option<u64> = None;
        let mut ready_reads: Vec<(u64, u64)> = Vec::new();
        let mut failed_reads: Vec<(u64, String)> = Vec::new();
        let mut status_dirty = false;

        for action in actions {
            match action {
                RaftAction::PersistHardState(hs) => {
                    if let Err(err) = self.store.save_hard_state(&self.group_id, hs).await {
                        warn!(group = %self.group_id, %err, "FATAL: failed to persist HardState; halting group fail-closed");
                        self.fail_all_pending("durable HardState persistence failed");
                        return false;
                    }
                    status_dirty = true;
                }
                RaftAction::PersistEntries {
                    truncate_from,
                    entries,
                } => {
                    if let Some(from_idx) = truncate_from {
                        // Fail any displaced proposal/conf waiters at or above truncation boundary.
                        let displaced_p: Vec<(u64, u64)> = self
                            .pending_proposals
                            .keys()
                            .copied()
                            .filter(|&(_, idx)| idx >= from_idx)
                            .collect();
                        for key in displaced_p {
                            if let Some(tx) = self.pending_proposals.remove(&key) {
                                let (term, index) = key;
                                let _ = tx.send(Err(
                                    ProposeError::OutcomeUnknown { index, term }.to_string()
                                ));
                            }
                        }
                        let displaced_c: Vec<(u64, u64)> = self
                            .pending_conf
                            .keys()
                            .copied()
                            .filter(|&(_, idx)| idx >= from_idx)
                            .collect();
                        for key in displaced_c {
                            if let Some(tx) = self.pending_conf.remove(&key) {
                                let _ = tx.send(Err("uncommitted conf change truncated by new leader".to_owned()));
                            }
                        }
                    }
                    if let Err(err) = self
                        .store
                        .persist_entries(&self.group_id, truncate_from, entries)
                        .await
                    {
                        warn!(group = %self.group_id, %err, "FATAL: failed to persist Raft entries; halting group fail-closed");
                        self.fail_all_pending("durable log persistence failed");
                        return false;
                    }
                }
                RaftAction::PersistSnapshot {
                    snapshot,
                    clear_all_entries,
                } => {
                    let coord_snap: CoordState = match serde_json::from_slice::<CoordState>(&snapshot.bytes) {
                        Ok(c) if c.last_applied_index == snapshot.meta.index => c,
                        Ok(c) => {
                            warn!(
                                group = %self.group_id,
                                applied = c.last_applied_index,
                                snap_idx = snapshot.meta.index,
                                "FATAL: snapshot applied_index != meta.index; halting group"
                            );
                            self.fail_all_pending("corrupt snapshot applied index");
                            return false;
                        }
                        Err(err) => {
                            warn!(group = %self.group_id, %err, "FATAL: invalid snapshot bytes during persist; halting group");
                            self.fail_all_pending("invalid snapshot bytes");
                            return false;
                        }
                    };
                    let snap_conf = snapshot.meta.conf.clone();
                    if let Err(err) = self
                        .store
                        .save_snapshot_and_compact(&self.group_id, snapshot, clear_all_entries)
                        .await
                    {
                        warn!(group = %self.group_id, %err, "FATAL: failed to persist snapshot; halting group fail-closed");
                        self.fail_all_pending("durable snapshot persistence failed");
                        return false;
                    }
                    // Once this node is itself a member of `snap_conf`, prune ex-members from
                    // `meta.peer_addrs` so removed nodes cannot linger in our address table.
                    if snap_conf.member_kind(self.raft.self_did()) != MemberKind::Absent {
                        let before = self.meta.peer_addrs.len();
                        self.meta
                            .peer_addrs
                            .retain(|did, _| snap_conf.member_kind(did) != MemberKind::Absent);
                        self.peer_senders
                            .retain(|did, _| snap_conf.member_kind(did) != MemberKind::Absent);
                        if self.meta.peer_addrs.len() != before {
                            let _ = self.store.save_group_meta(self.meta.clone()).await;
                        }
                    }
                    self.sm.restore(coord_snap);
                    self.projector.publish_coord(self.sm.state().clone());
                    status_dirty = true;
                }
                RaftAction::Send { to_did, msg } => {
                    outbound.push_back((to_did, msg));
                }
                RaftAction::CommitUpTo(idx) => {
                    commit_target = Some(commit_target.map_or(idx, |c| c.max(idx)));
                    status_dirty = true;
                }
                RaftAction::ReadIndexReady {
                    request_id,
                    read_index,
                } => {
                    ready_reads.push((request_id, read_index));
                }
                RaftAction::ReadIndexFailed { request_id, reason } => {
                    failed_reads.push((request_id, reason));
                }
                RaftAction::RedrawElectionTimeout | RaftAction::LeaderChanged(_) => {
                    status_dirty = true;
                    let next_timeout = rand::rng().random_range(
                        self.timing.election_timeout_min_ticks
                            ..=self.timing.election_timeout_max_ticks,
                    );
                    self.raft.set_election_timeout_ticks(next_timeout);
                }
            }
        }

        // Phase 2: Enqueue outbound RPCs onto per-peer bounded single in-flight senders.
        while let Some((to_did, msg)) = outbound.pop_front() {
            let Some(peer_addr) = self.meta.peer_addrs.get(&to_did).cloned() else {
                debug!(group = %self.group_id, to_did, "no peer address for DID yet");
                continue;
            };
            let envelope = RaftEnvelope {
                group_id: self.group_id.clone(),
                from_did: self.raft.self_did().to_owned(),
                to_did: to_did.clone(),
                msg,
            };
            let sender = self
                .peer_senders
                .entry(to_did)
                .or_insert_with(|| PeerSender::spawn(Arc::clone(&self.node)));
            sender.enqueue(peer_addr, envelope);
        }

        // Phase 3: Apply newly committed entries deterministically into CoordinationStateMachine.
        if let Some(target) = commit_target {
            let mut applied_any = false;
            let mut meta_dirty = false;
            let mut idx = self.sm.last_applied() + 1;
            while idx <= target {
                let Some(entry) = self.raft.entry_at(idx).cloned() else {
                    warn!(group = %self.group_id, idx, target, "FATAL: missing committed entry; halting group");
                    self.fail_all_pending("missing committed log entry");
                    return false;
                };
                match entry.payload {
                    EntryPayload::Noop => {
                        self.sm.advance_applied(entry.index);
                        applied_any = true;
                    }
                    EntryPayload::ConfChange {
                        action,
                        target_did,
                        target_addr,
                        ..
                    } => {
                        if let Some(addr) = target_addr {
                            self.meta.peer_addrs.insert(target_did.clone(), addr);
                            meta_dirty = true;
                        }
                        if action == ConfChangeAction::RemoveMember
                            && self.raft.conf().member_kind(&target_did) == MemberKind::Absent
                        {
                            self.meta.peer_addrs.remove(&target_did);
                            self.peer_senders.remove(&target_did);
                            meta_dirty = true;
                        }
                        self.sm.advance_applied(entry.index);
                        if let Some(reply) = self.pending_conf.remove(&(entry.term, entry.index)) {
                            let _ = reply.send(Ok(entry.index));
                        }
                        applied_any = true;
                        status_dirty = true;
                    }
                    EntryPayload::Command { data } => {
                        let (result_idx, out) = if let Ok(env) =
                            serde_json::from_slice::<ReplicatedCommand>(&data)
                        {
                            self.sm.apply_replicated(entry.index, entry.term, env)
                        } else {
                            let cmd: CoordCommand = match serde_json::from_slice(&data) {
                                Ok(c) => c,
                                Err(err) => {
                                    warn!(group = %self.group_id, idx = entry.index, %err, "FATAL: undecodable committed command; halting group");
                                    self.fail_all_pending("undecodable committed command");
                                    return false;
                                }
                            };
                            (entry.index, self.sm.apply(entry.index, entry.term, cmd))
                        };
                        if let Some(reply) =
                            self.pending_proposals.remove(&(entry.term, entry.index))
                        {
                            let _ = reply.send(Ok((result_idx, out)));
                        }
                        applied_any = true;
                        self.uncompacted_applied += 1;
                    }
                }
                idx += 1;
            }
            if meta_dirty {
                if let Err(err) = self.store.save_group_meta(self.meta.clone()).await {
                    warn!(group = %self.group_id, %err, "failed persisting replicated peer_addrs");
                }
            }
            if applied_any {
                self.projector.publish_coord(self.sm.state().clone());
            }
            if self.uncompacted_applied >= self.timing.snapshot_threshold_entries
                && !self.raft.has_inflight_snapshot_transfers()
            {
                if let Err(err) = self.perform_compaction(16).await {
                    warn!(group = %self.group_id, %err, "automatic log compaction failed");
                }
            }
        }

        // Fail any remaining proposal/conf/read waiters immediately if we stepped down.
        if self.raft.role() != Role::Leader
            && (!self.pending_proposals.is_empty()
                || !self.pending_conf.is_empty()
                || !self.pending_reads.is_empty())
        {
            self.fail_pending_step_down();
        }

        for (req_id, reason) in failed_reads {
            if let Some(reply) = self.pending_reads.remove(&req_id) {
                let _ = reply.send(Err(reason));
            }
        }
        for (req_id, read_index) in ready_reads {
            if let Some(reply) = self.pending_reads.remove(&req_id) {
                let _ = reply.send(Ok(read_index));
            }
        }

        if status_dirty {
            self.projector.publish_status(self.current_status());
        }
        true
    }
}
