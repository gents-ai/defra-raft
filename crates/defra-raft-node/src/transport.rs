use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use anyhow::{bail, Result};

use async_trait::async_trait;
use defra_node::defra_pinc::{InboundStream, Priority, StreamHandler, StreamProtocol};
use defra_p2p_adapter::TransportPeerId;
use defra_raft_core::RaftMessage;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, warn};

/// High-priority PINC stream protocol for Raft elections, heartbeats, and AppendEntries.
pub const RAFT_RPC_PROTOCOL: StreamProtocol = StreamProtocol {
    tag: b"/gents/raft-rpc/1",
    priority: Priority::Control,
    max_message: 64 * 1024,
    deadline: Duration::from_secs(30),
};

/// Bulk-priority PINC stream protocol for streaming Raft InstallSnapshot payloads.
pub const RAFT_SNAP_PROTOCOL: StreamProtocol = StreamProtocol {
    tag: b"/gents/raft-snap/1",
    priority: Priority::Bulk,
    max_message: 256 * 1024,
    deadline: Duration::from_secs(120),
};

/// Maximum single bulk stream frame (snapshot chunks are <=32 KiB raw / ~140 KiB JSON;
/// single max-size commands are <=256 KiB raw / ~1 MiB JSON). Full snapshots stream across
/// arbitrarily many chunks with SHA-256 verification.
const MAX_SNAP_BYTES: usize = 2 * 1024 * 1024;
const PEER_DID_CACHE_TTL: Duration = Duration::from_secs(300);
const PEER_DID_CACHE_MAX_ENTRIES: usize = 1024;

/// Bind the node's own DID onto `P2POperations` so `resolve_peer_identity` and
/// `listen_addresses` succeed on NAC-enabled Gents nodes as well as standalone nodes.
pub(crate) fn p2p_ops_as_node(
    node: &defra_node::Node,
) -> Option<Arc<dyn defra_p2p_adapter::P2POperations>> {
    let ctx = defra_core::RequestContext::default()
        .with_identity(node.node_identity_did().map(ToOwned::to_owned));
    node.p2p_arc().and_then(|p2p| p2p.bind_request(&ctx))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftEnvelope {
    pub group_id: String,
    pub from_did: String,
    pub to_did: String,
    pub msg: RaftMessage,
}

#[derive(Debug, Clone)]
pub struct VerifiedInbound {
    pub peer_id: String,
    pub verified_did: String,
    pub envelope: RaftEnvelope,
}

/// Shared late-binding mount registered on `NodeBuilder` BEFORE `build()`, then
/// attached via `attach(&node)` right after `build()`.
///
/// Enforces cryptographic `PeerId <-> DID` verification on every inbound stream
/// via PINC's `STREAM_IDENTITY` challenge (`resolve_peer_identity`).
pub struct RaftMount {
    node: OnceLock<Weak<defra_node::Node>>,
    self_did: OnceLock<String>,
    inbound_tx: OnceLock<mpsc::UnboundedSender<VerifiedInbound>>,
    /// TTL-bounded verified `PeerId -> (DID, cached_at)` cache.
    peer_did_cache: RwLock<BTreeMap<String, (String, Instant)>>,
}

impl RaftMount {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            node: OnceLock::new(),
            self_did: OnceLock::new(),
            inbound_tx: OnceLock::new(),
            peer_did_cache: RwLock::new(BTreeMap::new()),
        })
    }

    /// Register both Raft stream protocols on a `defra_node::NodeBuilder` in one call.
    pub fn register_on(
        self: &Arc<Self>,
        builder: defra_node::NodeBuilder,
    ) -> defra_node::NodeBuilder {
        builder
            .with_stream_protocol(
                RAFT_RPC_PROTOCOL,
                Arc::new(RpcStreamHandler {
                    mount: Arc::clone(self),
                }),
            )
            .with_stream_protocol(
                RAFT_SNAP_PROTOCOL,
                Arc::new(SnapStreamHandler {
                    mount: Arc::clone(self),
                }),
            )
    }

    pub(crate) fn attach(
        &self,
        node: &Arc<defra_node::Node>,
        self_did: String,
        inbound_tx: mpsc::UnboundedSender<VerifiedInbound>,
    ) -> Result<()> {
        if self.node.set(Arc::downgrade(node)).is_err() {
            bail!("RaftMount is already attached to a running MultiRaftHost");
        }
        let _ = self.self_did.set(self_did);
        if self.inbound_tx.set(inbound_tx).is_err() {
            bail!("RaftMount inbound channel is already attached");
        }
        Ok(())
    }

    async fn verify_peer_did(&self, peer_id: &str) -> Option<String> {
        if let Some((cached, at)) = self.peer_did_cache.read().await.get(peer_id).cloned() {
            if at.elapsed() < PEER_DID_CACHE_TTL {
                return Some(cached);
            }
        }
        let node = self.node.get()?.upgrade()?;
        let p2p = p2p_ops_as_node(&node)?;
        let transport_peer = TransportPeerId::new(peer_id).ok()?;
        match p2p.resolve_peer_identity(&transport_peer).await {
            Ok(Some(did)) => {
                let did_str = did.to_string();
                let mut cache = self.peer_did_cache.write().await;
                if cache.len() >= PEER_DID_CACHE_MAX_ENTRIES {
                    cache.retain(|_, (_, at)| at.elapsed() < PEER_DID_CACHE_TTL);
                    if cache.len() >= PEER_DID_CACHE_MAX_ENTRIES {
                        cache.clear();
                    }
                }
                cache.insert(peer_id.to_owned(), (did_str.clone(), Instant::now()));
                Some(did_str)
            }
            Ok(None) => {
                warn!(peer_id, "peer returned no DID on STREAM_IDENTITY challenge");
                None
            }
            Err(err) => {
                warn!(peer_id, %err, "failed to verify peer DID via STREAM_IDENTITY");
                None
            }
        }
    }

    async fn dispatch_verified(&self, peer_id: String, raw_bytes: Vec<u8>) {
        let Some(tx) = self.inbound_tx.get() else {
            return;
        };
        let Some(expected_self_did) = self.self_did.get() else {
            return;
        };
        let envelope: RaftEnvelope = match serde_json::from_slice(&raw_bytes) {
            Ok(env) => env,
            Err(err) => {
                warn!(peer_id, %err, "dropping malformed raft envelope");
                return;
            }
        };
        if &envelope.to_did != expected_self_did {
            warn!(
                peer_id,
                to_did = %envelope.to_did,
                self_did = %expected_self_did,
                "dropping misrouted raft envelope addressed to different DID"
            );
            return;
        }
        let Some(verified_did) = self.verify_peer_did(&peer_id).await else {
            warn!(peer_id, "dropping raft message from unverified peer");
            return;
        };
        if envelope.from_did != verified_did || envelope.msg.sender_did() != verified_did {
            warn!(
                peer_id,
                claimed_outer = %envelope.from_did,
                claimed_inner = %envelope.msg.sender_did(),
                verified = %verified_did,
                "dropping raft message with spoofed outer or inner DID"
            );
            return;
        }
        let _ = tx.send(VerifiedInbound {
            peer_id,
            verified_did,
            envelope,
        });
    }
}

struct RpcStreamHandler {
    mount: Arc<RaftMount>,
}

#[async_trait]
impl StreamHandler for RpcStreamHandler {
    async fn handle(&self, stream: &mut InboundStream) {
        let peer_id = stream.peer.to_string();
        let bytes = stream.request.release();
        let _ = stream.send.finish().await;
        self.mount.dispatch_verified(peer_id, bytes).await;
    }
}

struct SnapStreamHandler {
    mount: Arc<RaftMount>,
}

#[async_trait]
impl StreamHandler for SnapStreamHandler {
    async fn handle(&self, stream: &mut InboundStream) {
        let peer_id = stream.peer.to_string();
        let mut bytes = stream.request.release();
        match stream.recv.read_to_end(MAX_SNAP_BYTES).await {
            Ok(rest) => bytes.extend_from_slice(&rest),
            Err(err) => {
                warn!(peer_id, %err, "dropping truncated or oversized raft snapshot stream");
                return;
            }
        }
        let _ = stream.send.finish().await;
        self.mount.dispatch_verified(peer_id, bytes).await;
    }
}

/// Send one `RaftEnvelope` to a peer over `defra-pinc`.
/// Small messages go over `RAFT_RPC_PROTOCOL` (`Priority::Control`);
/// `InstallSnapshotReq` or large frames stream over `RAFT_SNAP_PROTOCOL` (`Priority::Bulk`).
pub async fn send_envelope(
    node: &defra_node::Node,
    peer_addr: &str,
    envelope: &RaftEnvelope,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(envelope)?;
    let use_bulk = matches!(envelope.msg, RaftMessage::InstallSnapshotReq { .. })
        || payload.len() > RAFT_RPC_PROTOCOL.max_message;

    if !use_bulk {
        let (mut send, _recv) = node
            .open_p2p_stream(peer_addr, &RAFT_RPC_PROTOCOL, payload)
            .await?;
        send.finish().await?;
        debug!(to = peer_addr, group = %envelope.group_id, "sent raft rpc");
    } else {
        let split = payload.len().min(RAFT_SNAP_PROTOCOL.max_message);
        let head = payload[..split].to_vec();
        let tail = &payload[split..];
        let (mut send, _recv) = node
            .open_p2p_stream(peer_addr, &RAFT_SNAP_PROTOCOL, head)
            .await?;
        if !tail.is_empty() {
            send.write_all(tail).await?;
        }
        send.finish().await?;
        debug!(to = peer_addr, group = %envelope.group_id, bytes = payload.len(), "sent raft bulk/snapshot");
    }
    Ok(())
}
