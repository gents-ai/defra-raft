//! Raft log replication (`AppendEntries`), chunked SHA-256 `InstallSnapshot`,
//! linearizable `ReadIndex`, commit advancement, and log compaction.

use std::collections::BTreeSet;

use crate::decisions::{
    append_decision, may_advance_commit, may_serve_read_index, term_action, AppendVerdict,
    MemberKind, Role, TermAction,
};
use crate::log::{cmp_nat, is_quorum};

use super::{
    sha256_hex, AppendReq, AppendResp, EntryPayload, IncomingSnapshot, InstallSnapReq,
    InstallSnapResp, PendingRead, ProposeError, RaftAction, RaftMessage, RaftNode, SnapTransfer,
    SnapshotData, SnapshotMeta, MAX_SNAPSHOT_CHUNK_BYTES, MAX_SNAPSHOT_REASSEMBLY_BYTES,
};

impl RaftNode {
    /// Initiate a linearizable `ReadIndex` confirmation round (Ongaro §6.4).
    pub fn request_read_index(&mut self, request_id: u64) -> Result<Vec<RaftAction>, ProposeError> {
        self.require_leader()?;
        let committed_in_term = self.term_at(self.commit_index) == Some(self.hard_state.current_term);
        if !committed_in_term {
            return Err(ProposeError::LeaderNotReady);
        }
        let mut actions = Vec::new();
        let self_is_sole_voter = self.conf.is_sole_voter(&self.cfg.self_did);
        if may_serve_read_index(self.role, committed_in_term, self_is_sole_voter) {
            actions.push(RaftAction::ReadIndexReady { request_id, read_index: self.commit_index });
            return Ok(actions);
        }

        let ctx = self.next_read_ctx;
        self.next_read_ctx = self.next_read_ctx.saturating_add(1);
        let voters_snapshot: BTreeSet<String> = self.conf.voters.iter().cloned().collect();
        let mut acks = BTreeSet::new();
        if voters_snapshot.contains(&self.cfg.self_did) {
            acks.insert(self.cfg.self_did.clone());
        }
        self.pending_reads.push(PendingRead {
            request_id,
            ctx,
            read_index: self.commit_index,
            voters_snapshot,
            acks,
        });
        self.broadcast_append_entries(Some(ctx), false, &mut actions);
        Ok(actions)
    }

    /// Build a snapshot at `snapshot_index` WITHOUT dropping in-memory log entries yet.
    /// Call [`Self::commit_compaction`] only after durable storage persistence succeeds.
    pub fn prepare_snapshot(
        &self,
        snapshot_index: u64,
        snapshot_bytes: Vec<u8>,
    ) -> Option<SnapshotData> {
        if snapshot_index <= self.snapshot_meta.index
            || snapshot_index > self.commit_index
            || snapshot_bytes.len() as u64 > MAX_SNAPSHOT_REASSEMBLY_BYTES
        {
            return None;
        }
        let snap_term = self.term_at(snapshot_index)?;
        let mut snap_conf = self.snapshot_meta.conf.clone();
        for entry in &self.entries {
            if entry.index > snapshot_index {
                break;
            }
            if let EntryPayload::ConfChange { resulting_conf, .. } = &entry.payload {
                snap_conf = resulting_conf.clone();
            }
        }
        Some(SnapshotData {
            meta: SnapshotMeta { index: snapshot_index, term: snap_term, conf: snap_conf },
            bytes: snapshot_bytes,
        })
    }

    /// Commit an already-persisted snapshot to in-memory state and drop compacted log entries.
    pub fn commit_compaction(&mut self, snap: SnapshotData) {
        if snap.meta.index <= self.snapshot_meta.index {
            return;
        }
        self.snapshot_meta = snap.meta.clone();
        self.entries.retain(|e| e.index > snap.meta.index);
        self.latest_snapshot_sha256 = Some(sha256_hex(&snap.bytes));
        self.latest_snapshot = Some(snap);
    }

    /// Convenience helper (for pure simulations): prepare and immediately commit compaction.
    pub fn compact_log(
        &mut self,
        snapshot_index: u64,
        snapshot_bytes: Vec<u8>,
    ) -> Option<SnapshotData> {
        let snap = self.prepare_snapshot(snapshot_index, snapshot_bytes)?;
        self.commit_compaction(snap.clone());
        Some(snap)
    }

    fn accept_leader_term(
        &mut self,
        term: u64,
        leader_did: &str,
        force_step_down: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        if term > self.hard_state.current_term {
            self.step_down(term, None, Some(leader_did.to_owned()), actions);
        } else if force_step_down {
            let vf = self.hard_state.voted_for.clone();
            self.step_down(self.hard_state.current_term, vf, Some(leader_did.to_owned()), actions);
        } else {
            self.election_elapsed = 0;
            self.set_leader(Some(leader_did.to_owned()), actions);
        }
        self.leader_fresh = true;
    }

    #[allow(clippy::too_many_arguments)]
    fn send_append_resp(
        &self,
        to_did: String,
        success: bool,
        match_index: u64,
        conflict_index: Option<u64>,
        conflict_term: Option<u64>,
        read_ctx: Option<u64>,
        actions: &mut Vec<RaftAction>,
    ) {
        self.send(
            to_did,
            RaftMessage::AppendEntriesResp(AppendResp {
                term: self.hard_state.current_term,
                from_did: self.cfg.self_did.clone(),
                success,
                match_index,
                conflict_index,
                conflict_term,
                read_ctx,
            }),
            actions,
        );
    }

    fn send_snap_resp(
        &self,
        to_did: String,
        snap_index: u64,
        next_offset: u64,
        done: bool,
        rejected: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        self.send(
            to_did,
            RaftMessage::InstallSnapshotResp(InstallSnapResp {
                term: self.hard_state.current_term,
                from_did: self.cfg.self_did.clone(),
                snap_index,
                next_offset,
                done,
                rejected,
            }),
            actions,
        );
    }

    fn on_peer_matched(
        &mut self,
        from_did: &str,
        reported_index: u64,
        always_followup_if_behind: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        let prev_match = self.match_index.get(from_did).copied().unwrap_or(0);
        let new_match = reported_index.min(self.last_index()).max(prev_match);
        self.match_index.insert(from_did.to_owned(), new_match);
        // Peer confirmed log match -> promote to pipelined Replicate state and drain acked inflights.
        self.replicate_peers.insert(from_did.to_owned());
        if let Some(q) = self.inflights.get_mut(from_did) {
            while q.front().is_some_and(|&last_sent| last_sent <= new_match) {
                q.pop_front();
            }
        }
        let cur_next = self.next_index.get(from_did).copied().unwrap_or(1);
        let next_idx = cur_next.max(new_match.saturating_add(1));
        self.next_index.insert(from_did.to_owned(), next_idx);
        self.maybe_advance_commit(actions);
        if self.role != Role::Leader {
            return;
        }
        if self.lead_transferee.as_deref() == Some(from_did) && new_match >= self.last_index() {
            self.send_timeout_now(from_did.to_owned(), actions);
        } else if next_idx <= self.last_index()
            && (always_followup_if_behind || new_match > prev_match)
        {
            self.send_append_or_snapshot(from_did, self.max_read_ctx(), false, actions);
        }
    }

    pub(super) fn handle_append_entries_req(
        &mut self,
        req: AppendReq,
        actions: &mut Vec<RaftAction>,
    ) {
        let malformed_entries = req.entries.iter().enumerate().any(|(i, e)| {
            let expected_idx = req
                .prev_log_index
                .checked_add(1)
                .and_then(|base| base.checked_add(i as u64));
            let empty_conf = matches!(
                &e.payload,
                EntryPayload::ConfChange { resulting_conf, .. } if resulting_conf.voters.is_empty()
            );
            expected_idx != Some(e.index) || empty_conf
        });
        if malformed_entries {
            self.send_append_resp(req.leader_did, false, 0, None, None, req.read_ctx, actions);
            return;
        }
        let t_cmp = cmp_nat(req.term, self.hard_state.current_term);
        let prev_matches = self.prev_log_matches(req.prev_log_index, req.prev_log_term);
        let verdict = append_decision(t_cmp, self.role, prev_matches);

        match verdict {
            AppendVerdict::RejectStale => {
                self.send_append_resp(req.leader_did, false, 0, None, None, req.read_ctx, actions);
            }
            AppendVerdict::Accept | AppendVerdict::AcceptAndStepDown => {
                self.accept_leader_term(
                    req.term,
                    &req.leader_did,
                    verdict == AppendVerdict::AcceptAndStepDown,
                    actions,
                );
                let mut truncate_from = None;
                let mut to_persist = Vec::new();
                for (pos, inc) in req.entries.iter().enumerate() {
                    if inc.index <= self.snapshot_meta.index {
                        continue;
                    }
                    if let Some(existing) = self.entry_at(inc.index) {
                        if existing.term == inc.term {
                            continue;
                        }
                        if inc.index <= self.commit_index {
                            self.send_append_resp(
                                req.leader_did,
                                false,
                                0,
                                Some(self.commit_index.saturating_add(1)),
                                None,
                                req.read_ctx,
                                actions,
                            );
                            return;
                        }
                        truncate_from = Some(inc.index);
                    }
                    let base = self.snapshot_meta.index.saturating_add(1);
                    let cut = inc.index.saturating_sub(base) as usize;
                    if cut <= self.entries.len()
                        && self.entries.get(cut).is_none_or(|e| e.index == inc.index)
                    {
                        self.entries.truncate(cut);
                    } else {
                        self.entries.retain(|e| e.index < inc.index);
                    }
                    let tail = req.entries[pos..].to_vec();
                    self.entries.extend(tail.clone());
                    to_persist = tail;
                    break;
                }
                if truncate_from.is_some() || !to_persist.is_empty() {
                    self.recompute_conf();
                    actions.push(RaftAction::PersistEntries { truncate_from, entries: to_persist });
                }

                let match_idx = req
                    .entries
                    .last()
                    .map_or(req.prev_log_index, |e| e.index)
                    .max(self.snapshot_meta.index);
                let new_commit = req.leader_commit.min(match_idx);
                if new_commit > self.commit_index {
                    self.commit_index = new_commit;
                    actions.push(RaftAction::CommitUpTo(new_commit));
                }
                self.send_append_resp(
                    req.leader_did,
                    true,
                    match_idx,
                    None,
                    None,
                    req.read_ctx,
                    actions,
                );
            }
            AppendVerdict::Conflict | AppendVerdict::ConflictAndStepDown => {
                self.accept_leader_term(
                    req.term,
                    &req.leader_did,
                    verdict == AppendVerdict::ConflictAndStepDown,
                    actions,
                );
                let (conflict_index, conflict_term) = if req.prev_log_index > self.last_index() {
                    (Some(self.last_index().saturating_add(1)), None)
                } else if let Some(ct) = self.term_at(req.prev_log_index) {
                    let first = self
                        .entries
                        .iter()
                        .find(|e| e.term == ct)
                        .map_or(self.snapshot_meta.index.saturating_add(1), |e| e.index);
                    (Some(first), Some(ct))
                } else {
                    (Some(self.snapshot_meta.index.saturating_add(1)), None)
                };
                self.send_append_resp(
                    req.leader_did,
                    false,
                    0,
                    conflict_index,
                    conflict_term,
                    req.read_ctx,
                    actions,
                );
            }
        }
    }

    pub(super) fn handle_append_entries_resp(
        &mut self,
        resp: AppendResp,
        actions: &mut Vec<RaftAction>,
    ) {
        match term_action(cmp_nat(resp.term, self.hard_state.current_term), self.role) {
            TermAction::StepDown => {
                self.step_down(resp.term, None, None, actions);
                self.leader_fresh = false;
                return;
            }
            TermAction::RejectStale => return,
            TermAction::KeepRole => {}
        }
        if self.role != Role::Leader {
            return;
        }
        if self.conf.member_kind(&resp.from_did) == MemberKind::Voter {
            self.quorum_acked.insert(resp.from_did.clone());
        }

        if resp.success {
            self.on_peer_matched(&resp.from_did, resp.match_index, false, actions);
            if self.role != Role::Leader {
                return;
            }
        } else {
            // Conflict or dropped pipelined packet: drop peer back to Probe mode and rewind next_index.
            self.replicate_peers.remove(&resp.from_did);
            self.inflights.remove(&resp.from_did);
            let prev_match = self.match_index.get(&resp.from_did).copied().unwrap_or(0);
            let current_next = self.next_index.get(&resp.from_did).copied().unwrap_or(1);
            // Zero-clone fast-backup matching Lean `RaftCore.computeNextIndexOnConflict`.
            let raw_next = match (resp.conflict_term, resp.conflict_index) {
                (Some(ct), Some(ci)) => self
                    .entries
                    .iter()
                    .rev()
                    .find(|e| e.term == ct)
                    .map(|e| e.index.saturating_add(1))
                    .unwrap_or_else(|| {
                        if self.snapshot_meta.index > 0 && self.snapshot_meta.term == ct {
                            self.snapshot_meta.index.saturating_add(1)
                        } else {
                            ci.max(1)
                        }
                    }),
                (_, Some(ci)) => ci.max(1),
                (_, None) => current_next.saturating_sub(1).max(1),
            };
            let next_idx = raw_next.max(prev_match.saturating_add(1));
            self.next_index.insert(resp.from_did.clone(), next_idx);
            self.send_append_or_snapshot(&resp.from_did, self.max_read_ctx(), false, actions);
        }

        if let Some(resp_ctx) = resp.read_ctx {
            let committed_in_term =
                self.term_at(self.commit_index) == Some(self.hard_state.current_term);
            let mut still_pending = Vec::new();
            for mut pending in std::mem::take(&mut self.pending_reads) {
                if resp_ctx >= pending.ctx && pending.voters_snapshot.contains(&resp.from_did) {
                    pending.acks.insert(resp.from_did.clone());
                }
                let has_quorum = is_quorum(pending.acks.len(), pending.voters_snapshot.len());
                if may_serve_read_index(self.role, committed_in_term, has_quorum) {
                    actions.push(RaftAction::ReadIndexReady {
                        request_id: pending.request_id,
                        read_index: pending.read_index,
                    });
                } else {
                    still_pending.push(pending);
                }
            }
            self.pending_reads = still_pending;
        }
    }

    pub(super) fn handle_install_snapshot_req<F>(
        &mut self,
        req: InstallSnapReq,
        validate_snapshot: F,
        actions: &mut Vec<RaftAction>,
    ) where
        F: FnOnce(&SnapshotData) -> bool,
    {
        if req.term < self.hard_state.current_term {
            self.send_snap_resp(req.leader_did, self.snapshot_meta.index, 0, false, true, actions);
            return;
        }
        self.accept_leader_term(req.term, &req.leader_did, self.role != Role::Follower, actions);

        if req.meta.index <= self.commit_index || req.meta.index <= self.snapshot_meta.index {
            self.incoming_snap = None;
            let at = self.snapshot_meta.index.max(self.commit_index);
            self.send_snap_resp(req.leader_did, at, req.total_bytes, true, false, actions);
            return;
        }

        if req.total_bytes > MAX_SNAPSHOT_REASSEMBLY_BYTES
            || req.meta.index == u64::MAX
            || req.meta.conf.voters.is_empty()
            || req
                .offset
                .checked_add(req.data.len() as u64)
                .is_none_or(|end| end > req.total_bytes)
        {
            self.incoming_snap = None;
            self.send_snap_resp(req.leader_did, req.meta.index, 0, false, true, actions);
            return;
        }

        if req.offset == 0
            && !self
                .incoming_snap
                .as_ref()
                .is_some_and(|inc| inc.matches(&req.meta, req.total_bytes, &req.sha256))
        {
            self.incoming_snap = Some(IncomingSnapshot {
                meta: req.meta.clone(),
                total_bytes: req.total_bytes,
                sha256: req.sha256.clone(),
                buf: Vec::with_capacity((req.total_bytes as usize).min(256 * 1024)),
            });
        }

        let Some(inc) = self.incoming_snap.as_mut() else {
            self.send_snap_resp(req.leader_did, req.meta.index, 0, false, true, actions);
            return;
        };
        if !inc.matches(&req.meta, req.total_bytes, &req.sha256) {
            self.incoming_snap = None;
            self.send_snap_resp(req.leader_did, req.meta.index, 0, false, true, actions);
            return;
        }

        let current_len = inc.buf.len() as u64;
        if req.offset < current_len {
            self.send_snap_resp(req.leader_did, req.meta.index, current_len, false, false, actions);
            return;
        }
        if req.offset > current_len {
            self.send_snap_resp(req.leader_did, req.meta.index, current_len, false, true, actions);
            return;
        }

        inc.buf.extend_from_slice(&req.data);
        let next_offset = inc.buf.len() as u64;
        if !req.done {
            self.send_snap_resp(req.leader_did, req.meta.index, next_offset, false, false, actions);
            return;
        }

        let finished = self.incoming_snap.take().expect("incoming_snap just updated");
        if finished.buf.len() as u64 != finished.total_bytes
            || sha256_hex(&finished.buf) != finished.sha256
        {
            self.send_snap_resp(req.leader_did, finished.meta.index, 0, false, true, actions);
            return;
        }

        let snapshot = SnapshotData { meta: finished.meta, bytes: finished.buf };
        if !validate_snapshot(&snapshot) {
            self.send_snap_resp(req.leader_did, snapshot.meta.index, 0, false, true, actions);
            return;
        }
        let installed = self
            .log_state_view()
            .install_snapshot(snapshot.meta.index, snapshot.meta.term);
        let keep_from: BTreeSet<u64> = installed.entries.iter().map(|e| e.index).collect();
        let clear_all_entries = keep_from.is_empty();
        self.entries.retain(|e| keep_from.contains(&e.index));
        self.snapshot_meta = snapshot.meta.clone();
        self.latest_snapshot_sha256 = Some(finished.sha256);
        self.latest_snapshot = Some(snapshot.clone());
        self.recompute_conf();
        actions.push(RaftAction::PersistSnapshot { snapshot, clear_all_entries });
        self.commit_index = self.snapshot_meta.index;
        actions.push(RaftAction::CommitUpTo(self.commit_index));
        self.send_snap_resp(req.leader_did, self.commit_index, finished.total_bytes, true, false, actions);
    }

    pub(super) fn handle_install_snapshot_resp(
        &mut self,
        resp: InstallSnapResp,
        actions: &mut Vec<RaftAction>,
    ) {
        if resp.term > self.hard_state.current_term {
            self.step_down(resp.term, None, None, actions);
            self.leader_fresh = false;
            return;
        }
        if self.role != Role::Leader || resp.term < self.hard_state.current_term {
            return;
        }
        if self.conf.member_kind(&resp.from_did) == MemberKind::Voter {
            self.quorum_acked.insert(resp.from_did.clone());
        }

        if resp.done && !resp.rejected {
            self.snap_progress.remove(&resp.from_did);
            self.on_peer_matched(&resp.from_did, resp.snap_index, true, actions);
            return;
        }

        let peer_next = self.next_index.get(&resp.from_did).copied().unwrap_or(0);
        if peer_next > self.snapshot_meta.index
            || self.conf.member_kind(&resp.from_did) == MemberKind::Absent
        {
            self.snap_progress.remove(&resp.from_did);
            return;
        }

        if let Some(snap) = &self.latest_snapshot {
            if snap.meta.index == resp.snap_index {
                self.snap_progress.insert(
                    resp.from_did.clone(),
                    SnapTransfer {
                        snap_index: resp.snap_index,
                        next_offset: resp.next_offset.min(snap.bytes.len() as u64),
                        wait_ticks: if resp.rejected { 4 } else { 0 },
                        idle_ticks: 0,
                    },
                );
            } else {
                self.snap_progress.remove(&resp.from_did);
            }
            if !resp.rejected {
                self.send_append_or_snapshot(&resp.from_did, self.max_read_ctx(), false, actions);
            }
        }
    }

    pub(super) fn maybe_advance_commit(&mut self, actions: &mut Vec<RaftAction>) {
        if self.role != Role::Leader {
            return;
        }
        let total = self.conf.voters.len();
        if total == 0 {
            return;
        }
        let current_term = self.hard_state.current_term;
        // Zero-clone reverse scan: the highest current-term index with voter quorum is optimal.
        let mut new_commit = self.commit_index;
        for entry in self.entries.iter().rev() {
            if entry.index <= self.commit_index || entry.term < current_term {
                break;
            }
            if entry.term != current_term {
                continue;
            }
            let count = self
                .conf
                .voters
                .iter()
                .filter(|v| self.match_index.get(*v).copied().unwrap_or(0) >= entry.index)
                .count();
            if may_advance_commit(true, is_quorum(count, total), entry.index > new_commit) {
                new_commit = entry.index;
                break;
            }
        }
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            actions.push(RaftAction::CommitUpTo(new_commit));
            if self.commit_index >= self.last_conf_index
                && self.conf.member_kind(&self.cfg.self_did) != MemberKind::Voter
            {
                self.step_down_current(actions);
            }
        }
    }

    pub(super) fn broadcast_append_entries(
        &mut self,
        read_ctx: Option<u64>,
        is_heartbeat: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        let peers: Vec<String> = self
            .conf
            .all_peers()
            .filter(|p| *p != self.cfg.self_did)
            .map(str::to_owned)
            .collect();
        for peer in peers {
            self.send_append_or_snapshot(&peer, read_ctx, is_heartbeat, actions);
        }
    }

    pub(super) fn send_append_or_snapshot(
        &mut self,
        peer: &str,
        read_ctx: Option<u64>,
        is_heartbeat: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        let next_idx = self
            .next_index
            .get(peer)
            .copied()
            .unwrap_or_else(|| self.last_index().saturating_add(1));
        if next_idx <= self.snapshot_meta.index {
            self.replicate_peers.remove(peer);
            self.inflights.remove(peer);
            if let Some(snapshot) = self.latest_snapshot.as_ref() {
                let total_bytes = snapshot.bytes.len() as u64;
                if self
                    .snap_progress
                    .get(peer)
                    .is_some_and(|st| st.snap_index == snapshot.meta.index && st.wait_ticks > 0)
                {
                    return;
                }
                let offset = self
                    .snap_progress
                    .get(peer)
                    .filter(|st| st.snap_index == snapshot.meta.index && st.next_offset <= total_bytes)
                    .map_or(0, |st| st.next_offset);
                let chunk_len = self.cfg.snapshot_chunk_bytes.clamp(1, MAX_SNAPSHOT_CHUNK_BYTES);
                let start = offset as usize;
                let end = (start + chunk_len).min(snapshot.bytes.len());
                let sha256 = self
                    .latest_snapshot_sha256
                    .clone()
                    .unwrap_or_else(|| sha256_hex(&snapshot.bytes));
                let meta = snapshot.meta.clone();
                let data = snapshot.bytes[start..end].to_vec();
                let done = end == snapshot.bytes.len();
                let prev_idle = self
                    .snap_progress
                    .get(peer)
                    .filter(|st| st.snap_index == meta.index)
                    .map_or(0, |st| st.idle_ticks);
                self.snap_progress.insert(
                    peer.to_owned(),
                    SnapTransfer {
                        snap_index: meta.index,
                        next_offset: offset,
                        wait_ticks: self.cfg.heartbeat_interval_ticks.max(2),
                        idle_ticks: prev_idle,
                    },
                );
                self.send(
                    peer.to_owned(),
                    RaftMessage::InstallSnapshotReq(InstallSnapReq {
                        term: self.hard_state.current_term,
                        leader_did: self.cfg.self_did.clone(),
                        meta,
                        offset,
                        total_bytes,
                        sha256,
                        data,
                        done,
                    }),
                    actions,
                );
                return;
            }
        }
        let is_replicate = self.replicate_peers.contains(peer);
        let max_inflight = self.cfg.max_inflight_msgs.max(1);
        let inflight_full =
            is_replicate && self.inflights.get(peer).is_some_and(|q| q.len() >= max_inflight);
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);

        if inflight_full {
            if !is_heartbeat && read_ctx.is_none() {
                return;
            }
            // Empty probe serves ReadIndex / CheckQuorum and triggers fast Conflict recovery on drops.
            self.send(
                peer.to_owned(),
                RaftMessage::AppendEntriesReq(AppendReq {
                    term: self.hard_state.current_term,
                    leader_did: self.cfg.self_did.clone(),
                    prev_log_index,
                    prev_log_term,
                    entries: Vec::new(),
                    leader_commit: self.commit_index,
                    read_ctx,
                }),
                actions,
            );
            return;
        }

        let max_entries = self.cfg.max_entries_per_append.max(1);
        let max_bytes = self.cfg.max_append_bytes.max(1);
        let mut entries = Vec::new();
        let mut approx_bytes = 0usize;
        let base = self.snapshot_meta.index.saturating_add(1);
        let start_pos = next_idx.saturating_sub(base) as usize;
        let slice = if start_pos < self.entries.len() && self.entries[start_pos].index == next_idx {
            &self.entries[start_pos..]
        } else {
            let pos = self.entries.partition_point(|e| e.index < next_idx);
            &self.entries[pos..]
        };
        for e in slice {
            let entry_bytes = match &e.payload {
                EntryPayload::Noop => 32,
                EntryPayload::Command { data } => data.len() + 64,
                EntryPayload::ConfChange { .. } => 256,
            };
            if !entries.is_empty()
                && (entries.len() >= max_entries || approx_bytes + entry_bytes > max_bytes)
            {
                break;
            }
            approx_bytes += entry_bytes;
            entries.push(e.clone());
        }
        if is_replicate {
            if let Some(last_sent) = entries.last().map(|e| e.index) {
                self.next_index
                    .insert(peer.to_owned(), last_sent.saturating_add(1));
                self.inflights
                    .entry(peer.to_owned())
                    .or_default()
                    .push_back(last_sent);
            }
        }
        self.send(
            peer.to_owned(),
            RaftMessage::AppendEntriesReq(AppendReq {
                term: self.hard_state.current_term,
                leader_did: self.cfg.self_did.clone(),
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                read_ctx,
            }),
            actions,
        );
    }
}
