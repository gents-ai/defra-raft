use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use defra_raft_core::{
    advance_clock, ConfChangeAction, CoordCommand, CoordState, CoordinationStateMachine,
    EntryPayload, GroupTuning, MemberKind, ProposeError, RaftAction, RaftMessage, RaftNode,
    ReplicatedCommand, Role, StateMachine,
};
use rand::Rng;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use crate::docs::{
    anchor_checkpoint as anchor_checkpoint_doc, project_coord_state, project_group_status,
    StoredCheckpoint,
};
use crate::storage::{GroupMeta, RegolithRaftStore};
use crate::transport::{send_envelope, RaftEnvelope};

use super::{GroupReq, GroupStatus, ProposalReply};

const PEER_SEND_QUEUE_CAP: usize = 8;

/// Bounded, single in-flight outbound sender per peer DID.
struct PeerSender {
    queue: Arc<std::sync::Mutex<VecDeque<(String, RaftEnvelope)>>>,
    notify: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl PeerSender {
    fn spawn(node: Arc<defra_node::Node>) -> Self {
        let queue: Arc<std::sync::Mutex<VecDeque<(String, RaftEnvelope)>>> =
            Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(
                PEER_SEND_QUEUE_CAP,
            )));
        let notify = Arc::new(tokio::sync::Notify::new());
        let (q_clone, n_clone) = (Arc::clone(&queue), Arc::clone(&notify));
        let task = tokio::spawn(async move {
            loop {
                let Some((peer_addr, envelope)) = ({ q_clone.lock().unwrap().pop_front() }) else {
                    n_clone.notified().await;
                    continue;
                };
                if let Err(err) = send_envelope(&node, &peer_addr, &envelope).await {
                    debug!(to = %peer_addr, %err, "raft send failed (will retry on heartbeat)");
                }
            }
        });
        Self { queue, notify, task }
    }

    fn evict_priority(msg: &RaftMessage) -> u8 {
        match msg {
            RaftMessage::AppendEntriesReq(r) if r.entries.is_empty() => 0,
            RaftMessage::AppendEntriesReq(_) => 1,
            RaftMessage::TimeoutNow { .. } => 3,
            _ => 2,
        }
    }

    fn enqueue(&self, peer_addr: String, envelope: RaftEnvelope) {
        let mut q = self.queue.lock().unwrap();
        if matches!(envelope.msg, RaftMessage::InstallSnapshotReq(_)) {
            q.retain(|(_, env)| !matches!(env.msg, RaftMessage::InstallSnapshotReq(_)));
        }
        if q.len() >= PEER_SEND_QUEUE_CAP {
            let best = q
                .iter()
                .enumerate()
                .min_by_key(|(_, (_, env))| Self::evict_priority(&env.msg))
                .map(|(i, (_, env))| (i, Self::evict_priority(&env.msg)));
            if let Some((pos, prio)) = best {
                if prio >= 2 && matches!(envelope.msg, RaftMessage::AppendEntriesReq(_)) {
                    return;
                }
                q.remove(pos);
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

/// Asynchronous coalescing projector writing `RaftGroupStatus` & `CoordState` views off the tick path.
pub(crate) struct ViewProjector {
    status_tx: tokio::sync::watch::Sender<Option<GroupStatus>>,
    coord_tx: tokio::sync::watch::Sender<Option<CoordState>>,
    task: tokio::task::JoinHandle<()>,
}

impl ViewProjector {
    pub(crate) fn spawn(node: Arc<defra_node::Node>, group_id: String) -> Self {
        let (status_tx, mut status_rx) = tokio::sync::watch::channel::<Option<GroupStatus>>(None);
        let (coord_tx, mut coord_rx) = tokio::sync::watch::channel::<Option<CoordState>>(None);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    res = status_rx.changed() => {
                        if res.is_err() { break; }
                        let st = status_rx.borrow_and_update().clone();
                        if let Some(status) = st {
                            let _ = project_group_status(&node, &status).await;
                        }
                    }
                    res = coord_rx.changed() => {
                        if res.is_err() { break; }
                        let cs = coord_rx.borrow_and_update().clone();
                        if let Some(state) = cs {
                            let _ = project_coord_state(&node, &group_id, &state).await;
                        }
                    }
                }
            }
        });
        Self { status_tx, coord_tx, task }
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

pub(crate) struct GroupActor {
    group_id: String,
    node: Arc<defra_node::Node>,
    store: RegolithRaftStore,
    allow_client_ticks: bool,
    active_tuning: GroupTuning,
    meta: GroupMeta,
    raft: RaftNode,
    sm: CoordinationStateMachine,
    rx: mpsc::UnboundedReceiver<GroupReq>,
    peer_senders: BTreeMap<String, PeerSender>,
    projector: ViewProjector,
    last_stamped_tick: u64,
    pending_proposals: BTreeMap<(u64, u64), ProposalReply>,
    pending_conf: BTreeMap<(u64, u64), oneshot::Sender<Result<u64, String>>>,
    pending_reads: BTreeMap<u64, oneshot::Sender<Result<u64, String>>>,
    next_read_req_id: u64,
    uncompacted_applied: u64,
}

impl GroupActor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        group_id: String,
        node: Arc<defra_node::Node>,
        store: RegolithRaftStore,
        allow_client_ticks: bool,
        active_tuning: GroupTuning,
        meta: GroupMeta,
        raft: RaftNode,
        sm: CoordinationStateMachine,
        rx: mpsc::UnboundedReceiver<GroupReq>,
        projector: ViewProjector,
        last_stamped_tick: u64,
    ) -> Self {
        Self {
            group_id,
            node,
            store,
            allow_client_ticks,
            active_tuning,
            meta,
            raft,
            sm,
            rx,
            peer_senders: BTreeMap::new(),
            projector,
            last_stamped_tick,
            pending_proposals: BTreeMap::new(),
            pending_conf: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_read_req_id: 1,
            uncompacted_applied: 0,
        }
    }

    fn is_authorized_rpc(&self, did: &str, msg: &RaftMessage) -> bool {
        let election_or_transfer = matches!(
            msg,
            RaftMessage::PreVoteReq(_)
                | RaftMessage::RequestVoteReq(_)
                | RaftMessage::TimeoutNow { .. }
        );
        match self.raft.conf().member_kind(did) {
            MemberKind::Voter => true,
            MemberKind::Learner => !election_or_transfer,
            MemberKind::Absent => {
                self.raft.conf().member_kind(self.raft.self_did()) == MemberKind::Absent
                    && self.meta.peer_addrs.contains_key(did)
            }
        }
    }

    fn make_ticker(tick_ms: u64) -> tokio::time::Interval {
        let mut ticker = tokio::time::interval(Duration::from_millis(tick_ms.max(10)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker
    }

    fn sync_live_tuning(&mut self, ticker: &mut tokio::time::Interval) {
        let next = self.sm.state().tuning.clone();
        if next == self.active_tuning {
            return;
        }
        let tick_changed = next.tick_ms != self.active_tuning.tick_ms;
        self.raft.apply_tuning(&next);
        if tick_changed {
            *ticker = Self::make_ticker(next.tick_ms);
        }
        info!(
            group = %self.group_id,
            tick_ms = next.tick_ms,
            hb = next.heartbeat_interval_ticks,
            elec_min = next.election_timeout_min_ticks,
            elec_max = next.election_timeout_max_ticks,
            snap_thresh = next.snapshot_threshold_entries,
            snap_chunk = next.snapshot_chunk_bytes,
            "hot-applied replicated GroupTuning"
        );
        self.active_tuning = next;
    }

    pub(crate) async fn run(mut self) {
        self.projector.publish_status(self.current_status());
        self.projector.publish_coord(self.sm.state().clone());
        let mut ticker = Self::make_ticker(self.active_tuning.tick_ms);

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let actions = self.raft.tick();
                    if !self.execute_actions(actions, &mut ticker).await {
                        break;
                    }
                }
                maybe_req = self.rx.recv() => {
                    let Some(req) = maybe_req else { break; };
                    if !self.handle_req(req, &mut ticker).await {
                        break;
                    }
                }
            }
        }
        self.fail_all_pending("raft group actor halted");
    }

    async fn handle_req(&mut self, req: GroupReq, ticker: &mut tokio::time::Interval) -> bool {
        match req {
            GroupReq::Shutdown => return false,
            GroupReq::Inbound(inbound) => {
                if !self.is_authorized_rpc(&inbound.verified_did, &inbound.envelope.msg) {
                    warn!(
                        group = %self.group_id,
                        did = %inbound.verified_did,
                        "dropping raft RPC from unauthorized peer DID or role"
                    );
                    return true;
                }
                self.meta
                    .peer_addrs
                    .entry(inbound.verified_did)
                    .or_insert(inbound.peer_id);
                let actions = self
                    .raft
                    .step_message_with_validator(inbound.envelope.msg, |snap| {
                        serde_json::from_slice::<CoordState>(&snap.bytes)
                            .is_ok_and(|c| c.last_applied_index == snap.meta.index)
                    });
                return self.execute_actions(actions, ticker).await;
            }
            GroupReq::Propose { request_id, principal_did, cmd, reply } => {
                let envelope = ReplicatedCommand {
                    request_id,
                    leader_tick: self.stamp_leader_tick(&cmd),
                    principal_did,
                    cmd,
                };
                match serde_json::to_vec(&envelope) {
                    Ok(bytes) => {
                        let term = self.raft.current_term();
                        match self.raft.propose_command(bytes) {
                            Ok((idx, actions)) => {
                                self.pending_proposals.insert((term, idx), reply);
                                return self.execute_actions(actions, ticker).await;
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
                        if let Some(addr) = target_addr {
                            self.meta.peer_addrs.insert(target_did, addr);
                            if let Err(err) = self.store.save_group_meta(self.meta.clone()).await {
                                warn!(group = %self.group_id, %err, "failed persisting peer_addr");
                            }
                        }
                        self.pending_conf.insert((term, idx), reply);
                        return self.execute_actions(actions, ticker).await;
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
                        return self.execute_actions(actions, ticker).await;
                    }
                    Err(err) => {
                        let _ = reply.send(Err(err.to_string()));
                    }
                }
            }
            GroupReq::TransferLeader { target_did, reply } => {
                match self.raft.transfer_leader(&target_did) {
                    Ok(actions) => {
                        let ok = self.execute_actions(actions, ticker).await;
                        let _ = reply.send(Ok(()));
                        return ok;
                    }
                    Err(err) => {
                        let _ = reply.send(Err(err.to_string()));
                    }
                }
            }
            GroupReq::UpdatePeerAddr { did, addr, reply } => {
                self.meta.peer_addrs.insert(did.clone(), addr);
                self.peer_senders.remove(&did);
                let res = self
                    .store
                    .save_group_meta(self.meta.clone())
                    .await
                    .map_err(|e| e.to_string());
                let _ = reply.send(res);
            }
            GroupReq::CompactNow { reply } => {
                let _ = reply.send(self.perform_compaction(0).await);
            }
            GroupReq::AnchorCheckpoint { reply } => {
                let _ = reply.send(self.anchor_current_checkpoint().await);
            }
            GroupReq::Status { reply } => {
                let _ = reply.send(self.current_status());
            }
            GroupReq::SnapshotCoord { reply } => {
                let _ = reply.send(self.sm.state().clone());
            }
        }
        true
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

    fn halt(&mut self, msg: &str) -> bool {
        warn!(group = %self.group_id, "FATAL: {msg}; halting group fail-closed");
        self.fail_all_pending(msg);
        false
    }

    fn stamp_leader_tick(&mut self, cmd: &CoordCommand) -> Option<u64> {
        let explicit = cmd.now_tick()?;
        let raw = if self.allow_client_ticks && explicit > 0 {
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
        for ((term, index), tx) in std::mem::take(&mut self.pending_proposals) {
            let _ = tx.send(Err(ProposeError::OutcomeUnknown { index, term }.to_string()));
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
        if applied <= self.raft.snapshot_index()
            || (keep_trailing > 0
                && applied.saturating_sub(self.raft.snapshot_index()) <= keep_trailing)
        {
            return Ok(self.raft.snapshot_index());
        }
        let bytes = serde_json::to_vec(self.sm.state()).map_err(|e| e.to_string())?;
        let Some(snap) = self.raft.prepare_snapshot(applied, bytes) else {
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
        Ok(applied)
    }

    async fn anchor_current_checkpoint(&mut self) -> Result<StoredCheckpoint, String> {
        let cp = StoredCheckpoint::build(
            self.group_id.clone(),
            self.meta.last_checkpoint_id.clone().into_iter().collect(),
            self.raft.current_term(),
            self.sm.last_applied().min(self.raft.commit_index()),
            self.raft.conf().voters.clone(),
            self.sm.state(),
        )
        .map_err(|e| e.to_string())?;
        anchor_checkpoint_doc(&self.node, &cp)
            .await
            .map_err(|e| e.to_string())?;
        if self.meta.last_checkpoint_id.as_deref() != Some(cp.checkpoint_id.as_str()) {
            self.meta.last_checkpoint_id = Some(cp.checkpoint_id.clone());
            let _ = self.store.save_group_meta(self.meta.clone()).await;
        }
        Ok(cp)
    }

    async fn execute_actions(
        &mut self,
        actions: Vec<RaftAction>,
        ticker: &mut tokio::time::Interval,
    ) -> bool {
        let mut outbound = VecDeque::new();
        let mut commit_target: Option<u64> = None;
        let mut ready_reads = Vec::new();
        let mut failed_reads = Vec::new();
        let mut status_dirty = false;

        // Phase 1: Durable persistence FIRST (fsync before any network Send!).
        for action in actions {
            match action {
                RaftAction::PersistHardState(hs) => {
                    if let Err(err) = self.store.save_hard_state(&self.group_id, hs).await {
                        return self.halt(&format!("durable HardState persistence failed: {err}"));
                    }
                    status_dirty = true;
                }
                RaftAction::PersistEntries { truncate_from, entries } => {
                    if let Some(from_idx) = truncate_from {
                        let displaced_p: Vec<_> = self
                            .pending_proposals
                            .keys()
                            .copied()
                            .filter(|&(_, idx)| idx >= from_idx)
                            .collect();
                        for key @ (term, index) in displaced_p {
                            if let Some(tx) = self.pending_proposals.remove(&key) {
                                let _ = tx.send(Err(
                                    ProposeError::OutcomeUnknown { index, term }.to_string(),
                                ));
                            }
                        }
                        let displaced_c: Vec<_> = self
                            .pending_conf
                            .keys()
                            .copied()
                            .filter(|&(_, idx)| idx >= from_idx)
                            .collect();
                        for key in displaced_c {
                            if let Some(tx) = self.pending_conf.remove(&key) {
                                let _ = tx.send(Err(
                                    "uncommitted conf change truncated by new leader".into(),
                                ));
                            }
                        }
                    }
                    if let Err(err) = self
                        .store
                        .persist_entries(&self.group_id, truncate_from, entries)
                        .await
                    {
                        return self.halt(&format!("durable log persistence failed: {err}"));
                    }
                }
                RaftAction::PersistSnapshot { snapshot, clear_all_entries } => {
                    let coord_snap = match serde_json::from_slice::<CoordState>(&snapshot.bytes) {
                        Ok(c) if c.last_applied_index == snapshot.meta.index => c,
                        Ok(_) => return self.halt("corrupt snapshot applied index"),
                        Err(err) => return self.halt(&format!("invalid snapshot bytes: {err}")),
                    };
                    let snap_conf = snapshot.meta.conf.clone();
                    if let Err(err) = self
                        .store
                        .save_snapshot_and_compact(&self.group_id, snapshot, clear_all_entries)
                        .await
                    {
                        return self.halt(&format!("durable snapshot persistence failed: {err}"));
                    }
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
                    self.sync_live_tuning(ticker);
                    self.projector.publish_coord(self.sm.state().clone());
                    status_dirty = true;
                }
                RaftAction::Send { to_did, msg } => outbound.push_back((to_did, msg)),
                RaftAction::CommitUpTo(idx) => {
                    commit_target = Some(commit_target.map_or(idx, |c| c.max(idx)));
                    status_dirty = true;
                }
                RaftAction::ReadIndexReady { request_id, read_index } => {
                    ready_reads.push((request_id, read_index));
                }
                RaftAction::ReadIndexFailed { request_id, reason } => {
                    failed_reads.push((request_id, reason));
                }
                RaftAction::RedrawElectionTimeout | RaftAction::LeaderChanged(_) => {
                    status_dirty = true;
                    let next_timeout = rand::rng().random_range(
                        self.active_tuning.election_timeout_min_ticks
                            ..=self.active_tuning.election_timeout_max_ticks,
                    );
                    self.raft.set_election_timeout_ticks(next_timeout);
                }
            }
        }

        // Phase 2: Outbound RPCs on per-peer bounded single in-flight senders.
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
            self.peer_senders
                .entry(to_did)
                .or_insert_with(|| PeerSender::spawn(Arc::clone(&self.node)))
                .enqueue(peer_addr, envelope);
        }

        // Phase 3: Apply newly committed entries deterministically.
        if let Some(target) = commit_target {
            let mut applied_any = false;
            let mut meta_dirty = false;
            for idx in (self.sm.last_applied() + 1)..=target {
                let Some(entry) = self.raft.entry_at(idx).cloned() else {
                    return self.halt(&format!("missing committed log entry at index {idx}"));
                };
                match entry.payload {
                    EntryPayload::Noop => {
                        self.sm.advance_applied(entry.index);
                        applied_any = true;
                    }
                    EntryPayload::ConfChange { action, target_did, target_addr, .. } => {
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
                        let Ok(env) = serde_json::from_slice::<ReplicatedCommand>(&data) else {
                            return self.halt("undecodable committed command");
                        };
                        let (result_idx, out) = self.sm.apply_replicated(entry.index, entry.term, env);
                        if let Some(reply) = self.pending_proposals.remove(&(entry.term, entry.index)) {
                            let _ = reply.send(Ok((result_idx, out)));
                        }
                        applied_any = true;
                        self.uncompacted_applied += 1;
                    }
                }
            }
            if meta_dirty {
                if let Err(err) = self.store.save_group_meta(self.meta.clone()).await {
                    warn!(group = %self.group_id, %err, "failed persisting replicated peer_addrs");
                }
            }
            if applied_any {
                self.sync_live_tuning(ticker);
                self.projector.publish_coord(self.sm.state().clone());
            }
            if self.uncompacted_applied >= self.active_tuning.snapshot_threshold_entries
                && !self.raft.has_inflight_snapshot_transfers()
            {
                if let Err(err) = self.perform_compaction(16).await {
                    warn!(group = %self.group_id, %err, "automatic log compaction failed");
                }
            }
        }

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
