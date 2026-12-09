use std::collections::BTreeMap;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use defra_raft_core::{
    advance_clock, sha256_hex, ConfChangeAction, ConfState, CoordCommand, CoordState,
    CoordinationStateMachine, EntryPayload, GroupTuning, HardState, MemberKind, ProposeError,
    RaftAction, RaftConfig, RaftMessage, RaftNode, ReplicatedCommand, Role, StateMachine,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::host::{HostClient, KvWriteOp};
use crate::store::{
    anchor_checkpoint, announce_self_peer, cbor_decode, cbor_encode, load_all_groups,
    load_known_peers, persist_entries_ops, persist_snapshot_ops, project_coord_state,
    project_dirty_views, project_group_config, project_group_status, prune_old_checkpoints,
    put_hard_state_op, put_meta_op, DirtyViews, GroupMeta, GroupStatusSnapshot, LoadedGroup,
    ViewDocCache,
};

pub const RAFT_RPC_PROTOCOL: &str = "raft/rpc/1";
const BULK_THRESHOLD_BYTES: usize = 48 * 1024;
const MAX_RETAINED_CHECKPOINTS: usize = 8;
const CHECKPOINT_EVERY_COMPACTIONS: u64 = 16;
const STATUS_HEARTBEAT_MS: u64 = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct StatusHeader {
    role: Role,
    term: u64,
    leader_did: Option<String>,
    voters: Vec<String>,
    learners: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftEnvelope {
    pub group_id: String,
    pub from_did: String,
    pub to_did: String,
    pub msg: RaftMessage,
}

struct Rng64(u64);

impl Rng64 {
    fn from_seed_str(seed: &str) -> Self {
        let hex = sha256_hex(seed.as_bytes());
        let v = u64::from_str_radix(&hex[..16], 16).unwrap_or(0x9e37_79b9_7f4a_7c15);
        Self(v.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range_inclusive(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            return lo;
        }
        let span = hi - lo + 1;
        lo + (self.next_u64() % span)
    }
}

#[derive(Debug, Clone)]
struct PendingCallMeta {
    call_id: String,
    request_id: Option<String>,
}

struct PendingCoordItem {
    call: PendingCallMeta,
    principal_did: Option<String>,
    cmd: CoordCommand,
}

struct GroupRuntime {
    meta: GroupMeta,
    raft: RaftNode,
    sm: CoordinationStateMachine,
    active_tuning: GroupTuning,
    last_stamped_tick: u64,
    uncompacted_applied: u64,
    compactions_since_checkpoint: u64,
    last_status_header: Option<StatusHeader>,
    last_status_ms: u64,
    status_dirty: bool,
    pending_cmd_calls: BTreeMap<(u64, u64), PendingCallMeta>,
    pending_conf_calls: BTreeMap<(u64, u64), PendingCallMeta>,
    view_cache: ViewDocCache,
    halted: bool,
}

impl GroupRuntime {
    fn status_header(&self) -> StatusHeader {
        StatusHeader {
            role: self.raft.role(),
            term: self.raft.current_term(),
            leader_did: self.raft.leader_did().map(str::to_owned),
            voters: self.raft.conf().voters.clone(),
            learners: self.raft.conf().learners.clone(),
        }
    }

    fn maybe_project_status<H>(&mut self, host: &mut H, now_ms: u64, force: bool)
    where
        H: HostClient,
    {
        let header = self.status_header();
        let structural_change = self.last_status_header.as_ref() != Some(&header);
        let heartbeat_due = now_ms.saturating_sub(self.last_status_ms) >= STATUS_HEARTBEAT_MS;
        if force || structural_change || heartbeat_due {
            let status = self.status_snapshot();
            project_group_status(host, &status, &mut self.view_cache);
            self.last_status_header = Some(header);
            self.last_status_ms = now_ms;
            self.status_dirty = false;
        } else {
            self.status_dirty = true;
        }
    }

    fn status_snapshot(&self) -> GroupStatusSnapshot {
        GroupStatusSnapshot {
            group_id: self.meta.group_id.clone(),
            self_did: self.raft.self_did().to_owned(),
            role: self.raft.role(),
            term: self.raft.current_term(),
            leader_did: self.raft.leader_did().map(str::to_owned),
            commit_index: self.raft.commit_index(),
            applied_index: self.sm.last_applied(),
            voters: self.raft.conf().voters.clone(),
            learners: self.raft.conf().learners.clone(),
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

    fn stamp_leader_tick(&mut self, cmd: &CoordCommand, now_ms: u64) -> Option<u64> {
        let explicit = cmd.now_tick()?;
        let raw = if explicit > 0 { explicit } else { now_ms.max(1) };
        let floor = self.sm.state().clock_tick.max(self.last_stamped_tick);
        let stamped = advance_clock(floor, raw);
        self.last_stamped_tick = stamped;
        Some(stamped)
    }

    fn from_loaded(self_did: &str, loaded: LoadedGroup, rng: &mut Rng64) -> Self {
        let mut sm = CoordinationStateMachine::new();
        if let Some(snap) = &loaded.snapshot {
            if let Ok(coord) = cbor_decode::<CoordState>(&snap.bytes) {
                if coord.last_applied_index == snap.meta.index {
                    sm.restore(coord);
                }
            }
        }
        let tuning = sm.state().tuning.clone();
        let mut cfg = RaftConfig::new(self_did);
        cfg.election_timeout_ticks =
            rng.range_inclusive(tuning.election_timeout_min_ticks, tuning.election_timeout_max_ticks);
        cfg.heartbeat_interval_ticks = tuning.heartbeat_interval_ticks;
        cfg.max_entries_per_append = tuning.max_entries_per_append as usize;
        cfg.max_append_bytes = tuning.max_append_bytes as usize;
        cfg.snapshot_chunk_bytes = tuning.snapshot_chunk_bytes as usize;
        let raft = RaftNode::new(
            cfg,
            loaded.hard_state,
            loaded.snapshot,
            loaded.entries,
            loaded.meta.initial_conf.clone(),
        );
        let last_stamped_tick = sm.state().clock_tick;
        Self {
            meta: loaded.meta,
            raft,
            sm,
            active_tuning: tuning,
            last_stamped_tick,
            uncompacted_applied: 0,
            compactions_since_checkpoint: 0,
            last_status_header: None,
            last_status_ms: 0,
            status_dirty: false,
            pending_cmd_calls: BTreeMap::new(),
            pending_conf_calls: BTreeMap::new(),
            view_cache: ViewDocCache::default(),
            halted: false,
        }
    }
}

pub struct MultiRaftActor {
    self_did: String,
    known_peers: BTreeMap<String, String>,
    groups: BTreeMap<String, GroupRuntime>,
    rng: Rng64,
    last_now_ms: u64,
}

impl MultiRaftActor {
    pub fn boot<H>(host: &mut H) -> Result<Self, String>
    where
        H: HostClient,
    {
        let info = host.node_info()?;
        let self_did = info.self_did;
        let p2p_addr = info.listen_addrs.first().cloned().unwrap_or_default();
        announce_self_peer(host, &self_did, &p2p_addr);

        let mut known_peers = load_known_peers(host);
        if !self_did.is_empty() && !p2p_addr.is_empty() {
            known_peers.insert(self_did.clone(), p2p_addr);
        }

        let mut rng = Rng64::from_seed_str(&self_did);
        let mut groups = BTreeMap::new();
        for loaded in load_all_groups(host)? {
            let gid = loaded.meta.group_id.clone();
            let mut rt = GroupRuntime::from_loaded(&self_did, loaded, &mut rng);
            for (did, addr) in &known_peers {
                rt.meta
                    .peer_addrs
                    .entry(did.clone())
                    .or_insert_with(|| addr.clone());
            }
            rt.maybe_project_status(host, 1, true);
            if rt.sm.last_applied() > 0 {
                // Upsert snapshot views without pruning post-snapshot rows that WAL replay will cover.
                project_coord_state(host, &gid, rt.sm.state(), &mut rt.view_cache, false);
            } else {
                project_group_config(host, &gid, &rt.sm.state().tuning, &mut rt.view_cache);
            }
            groups.insert(gid, rt);
        }

        Ok(Self {
            self_did,
            known_peers,
            groups,
            rng,
            last_now_ms: 1,
        })
    }

    pub fn min_tick_ms(&self) -> u64 {
        self.groups
            .values()
            .filter(|g| !g.halted)
            .map(|g| g.active_tuning.tick_ms)
            .min()
            .unwrap_or(50)
            .clamp(10, 5_000)
    }

    pub fn on_tick<H>(&mut self, host: &mut H, now_ms: u64)
    where
        H: HostClient,
    {
        self.last_now_ms = self.last_now_ms.max(now_ms);
        let group_ids: Vec<String> = self.groups.keys().cloned().collect();
        for gid in group_ids {
            let actions = match self.groups.get_mut(&gid) {
                Some(g) if !g.halted => g.raft.tick(),
                _ => continue,
            };
            self.execute_actions(host, &gid, actions);
            if let Some(g) = self.groups.get_mut(&gid) {
                if g.status_dirty {
                    g.maybe_project_status(host, self.last_now_ms, false);
                }
            }
        }
    }

    fn reply_call_ok<H>(host: &mut H, call_id: &str, value: &Value)
    where
        H: HostClient,
    {
        match serde_json::to_vec(value) {
            Ok(bytes) => {
                let _ = host.call_reply(call_id, true, Some(&bytes), None);
            }
            Err(err) => {
                let msg = format!("encode reply: {err}");
                let _ = host.call_reply(call_id, false, None, Some(&msg));
            }
        }
    }

    fn reply_call_err<H>(host: &mut H, call_id: &str, error: &str)
    where
        H: HostClient,
    {
        let _ = host.call_reply(call_id, false, None, Some(error));
    }

    pub fn on_collection_changed<H>(&mut self, host: &mut H, collection: &str)
    where
        H: HostClient,
    {
        if collection == "RaftPeer" {
            self.refresh_peers(host);
        }
    }

    pub fn on_call<H>(
        &mut self,
        host: &mut H,
        call_id: &str,
        caller_did: &str,
        payload_b64: &str,
    ) where
        H: HostClient,
    {
        self.on_calls(
            host,
            vec![(
                call_id.to_owned(),
                caller_did.to_owned(),
                payload_b64.to_owned(),
            )],
        );
    }

    pub fn on_calls<H>(&mut self, host: &mut H, calls: Vec<(String, String, String)>)
    where
        H: HostClient,
    {
        let mut batched_coords: BTreeMap<String, Vec<PendingCoordItem>> = BTreeMap::new();
        for (call_id, caller_did, payload_b64) in calls {
            let raw = match B64.decode(&payload_b64) {
                Ok(bytes) => bytes,
                Err(err) => {
                    Self::reply_call_err(host, &call_id, &format!("invalid payload_b64: {err}"));
                    continue;
                }
            };
            let envelope: Value = match serde_json::from_slice(&raw) {
                Ok(v) => v,
                Err(err) => {
                    Self::reply_call_err(host, &call_id, &format!("invalid call JSON: {err}"));
                    continue;
                }
            };
            let group_id = envelope
                .get("group_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();
            if group_id.is_empty() {
                Self::reply_call_err(host, &call_id, "missing required non-empty `group_id`");
                continue;
            }
            let request_id = envelope
                .get("request_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let Some(command) = envelope.get("command").cloned() else {
                Self::reply_call_err(host, &call_id, "missing required `command` object");
                continue;
            };
            let meta = PendingCallMeta {
                call_id,
                request_id: request_id.clone(),
            };
            if let Some(cmd) =
                self.parse_or_handle_admin_call(host, &meta, &group_id, &caller_did, command)
            {
                batched_coords
                    .entry(group_id)
                    .or_default()
                    .push(PendingCoordItem {
                        call: meta,
                        principal_did: (!caller_did.is_empty()).then_some(caller_did),
                        cmd,
                    });
            }
        }
        for (group_id, items) in batched_coords {
            self.propose_coord_batch(host, &group_id, items);
        }
    }

    pub fn on_p2p<H>(
        &mut self,
        host: &mut H,
        protocol: &str,
        peer_id: &str,
        verified_from_did: &str,
        payload_b64: &str,
    ) where
        H: HostClient,
    {
        if protocol != RAFT_RPC_PROTOCOL {
            return;
        }
        let Ok(raw) = B64.decode(payload_b64) else {
            return;
        };
        let Ok(env) = cbor_decode::<RaftEnvelope>(&raw) else {
            return;
        };
        // Anti-spoofing: both envelope.from_did and inner RaftMessage::sender_did
        // must match the cryptographically verified P2P sender DID.
        if env.from_did != verified_from_did || env.msg.sender_did() != verified_from_did {
            return;
        }
        if !self.self_did.is_empty() && env.to_did != self.self_did {
            return;
        }

        let actions = {
            let Some(g) = self.groups.get_mut(&env.group_id) else {
                return;
            };
            if g.halted || !g.is_authorized_rpc(verified_from_did, &env.msg) {
                return;
            }
            if !peer_id.is_empty() {
                g.meta
                    .peer_addrs
                    .entry(verified_from_did.to_owned())
                    .or_insert_with(|| peer_id.to_owned());
            }
            g.raft.step_message_with_validator(env.msg, |snap| {
                cbor_decode::<CoordState>(&snap.bytes)
                    .is_ok_and(|c| c.last_applied_index == snap.meta.index)
            })
        };
        self.execute_actions(host, &env.group_id, actions);
    }

    fn refresh_peers<H>(&mut self, host: &mut H)
    where
        H: HostClient,
    {
        let fresh = load_known_peers(host);
        for (did, addr) in fresh {
            self.known_peers.insert(did.clone(), addr.clone());
            for g in self.groups.values_mut() {
                if g.meta.peer_addrs.get(&did).map(String::as_str) != Some(addr.as_str()) {
                    g.meta.peer_addrs.insert(did.clone(), addr.clone());
                    if let Ok(op) = put_meta_op(&g.meta) {
                        let _ = host.kv_batch(vec![op]);
                    }
                }
            }
        }
    }

    fn parse_or_handle_admin_call<H>(
        &mut self,
        host: &mut H,
        meta: &PendingCallMeta,
        group_id: &str,
        principal: &str,
        parsed: Value,
    ) -> Option<CoordCommand>
    where
        H: HostClient,
    {
        match parsed.get("op").and_then(Value::as_str) {
            Some("cluster_create") => {
                match self.handle_cluster_create(host, group_id, &parsed) {
                    Ok(mut res) => {
                        if let Some(obj) = res.as_object_mut() {
                            obj.insert("status".into(), json!("committed"));
                            obj.insert("request_id".into(), json!(meta.request_id));
                        }
                        Self::reply_call_ok(host, &meta.call_id, &res);
                    }
                    Err(err) => Self::reply_call_err(host, &meta.call_id, &err),
                }
                None
            }
            Some("recovery_checkpoint") => {
                match self.anchor_group_checkpoint(host, group_id) {
                    Ok(mut res) => {
                        if let Some(obj) = res.as_object_mut() {
                            obj.insert("status".into(), json!("committed"));
                            obj.insert("group_id".into(), json!(group_id));
                            obj.insert("request_id".into(), json!(meta.request_id));
                        }
                        Self::reply_call_ok(host, &meta.call_id, &res);
                    }
                    Err(err) => Self::reply_call_err(host, &meta.call_id, &err),
                }
                None
            }
            Some("conf_change") => {
                self.handle_conf_change_call(host, meta.clone(), group_id, &parsed);
                None
            }
            Some("transfer_leader") => {
                let target = parsed
                    .get("target_did")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let res = self
                    .groups
                    .get_mut(group_id)
                    .ok_or_else(|| format!("unknown raft group `{group_id}`"))
                    .and_then(|g| g.raft.transfer_leader(target).map_err(|e| e.to_string()));
                match res {
                    Ok(actions) => {
                        self.execute_actions(host, group_id, actions);
                        Self::reply_call_ok(
                            host,
                            &meta.call_id,
                            &json!({
                                "status": "committed",
                                "group_id": group_id,
                                "request_id": meta.request_id,
                                "transferred_to": target,
                            }),
                        );
                    }
                    Err(err) => Self::reply_call_err(host, &meta.call_id, &err),
                }
                None
            }
            Some("group_tune") => {
                let Some(g) = self.groups.get(group_id) else {
                    Self::reply_call_err(
                        host,
                        &meta.call_id,
                        &format!("unknown raft group `{group_id}`"),
                    );
                    return None;
                };
                let mut tuning = g.sm.state().tuning.clone();
                let src = parsed.get("tuning").unwrap_or(&parsed);
                if let Some(v) = src.get("tick_ms").and_then(Value::as_u64) { tuning.tick_ms = v; }
                if let Some(v) = src.get("election_timeout_min_ticks").and_then(Value::as_u64) { tuning.election_timeout_min_ticks = v; }
                if let Some(v) = src.get("election_timeout_max_ticks").and_then(Value::as_u64) { tuning.election_timeout_max_ticks = v; }
                if let Some(v) = src.get("heartbeat_interval_ticks").and_then(Value::as_u64) { tuning.heartbeat_interval_ticks = v; }
                if let Some(v) = src.get("snapshot_threshold_entries").and_then(Value::as_u64) { tuning.snapshot_threshold_entries = v; }
                if let Some(v) = src.get("max_entries_per_append").and_then(Value::as_u64) { tuning.max_entries_per_append = v; }
                if let Some(v) = src.get("max_append_bytes").and_then(Value::as_u64) { tuning.max_append_bytes = v; }
                if let Some(v) = src.get("snapshot_chunk_bytes").and_then(Value::as_u64) { tuning.snapshot_chunk_bytes = v; }
                Some(CoordCommand::GroupTune { tuning })
            }
            _ => {
                let mut cmd: CoordCommand = match serde_json::from_value(parsed) {
                    Ok(c) => c,
                    Err(e) => {
                        Self::reply_call_err(
                            host,
                            &meta.call_id,
                            &format!("invalid command payload: {e}"),
                        );
                        return None;
                    }
                };
                if !principal.is_empty() {
                    if let Some(actor) = cmd.actor_did_mut().filter(|a| a.is_empty()) {
                        *actor = principal.to_owned();
                    }
                }
                Some(cmd)
            }
        }
    }

    fn handle_cluster_create<H>(
        &mut self,
        host: &mut H,
        group_id: &str,
        parsed: &Value,
    ) -> Result<Value, String>
    where
        H: HostClient,
    {
        if group_id.is_empty() {
            return Err("group_id must be non-empty".into());
        }
        if self.groups.contains_key(group_id) {
            let st = self.groups[group_id].status_snapshot();
            return Ok(json!({ "group_id": group_id, "voters": st.voters, "already_exists": true }));
        }
        self.refresh_peers(host);
        let mut voters: Vec<String> = parsed
            .get("voters")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        if voters.is_empty() {
            voters = self.known_peers.keys().cloned().collect();
        }
        if voters.is_empty() && !self.self_did.is_empty() {
            voters.push(self.self_did.clone());
        }
        voters.sort();
        voters.dedup();

        let mut peer_addrs = self.known_peers.clone();
        if let Some(map) = parsed.get("peer_addrs").and_then(Value::as_object) {
            for (k, v) in map {
                if let Some(addr) = v.as_str() {
                    peer_addrs.insert(k.clone(), addr.to_owned());
                }
            }
        }
        let conf = ConfState::with_voters(voters.clone());
        let meta = GroupMeta {
            group_id: group_id.to_owned(),
            initial_conf: conf,
            peer_addrs,
            last_checkpoint_id: None,
        };
        let op = put_meta_op(&meta)?;
        host.kv_batch(vec![op])?;

        let loaded = LoadedGroup {
            meta,
            hard_state: HardState::default(),
            snapshot: None,
            entries: Vec::new(),
        };
        let mut rt = GroupRuntime::from_loaded(&self.self_did, loaded, &mut self.rng);
        rt.maybe_project_status(host, self.last_now_ms, true);
        project_coord_state(host, group_id, rt.sm.state(), &mut rt.view_cache, true);
        self.groups.insert(group_id.to_owned(), rt);
        Ok(json!({ "group_id": group_id, "voters": voters }))
    }

    fn handle_conf_change_call<H>(
        &mut self,
        host: &mut H,
        meta: PendingCallMeta,
        group_id: &str,
        parsed: &Value,
    ) where
        H: HostClient,
    {
        let action: ConfChangeAction = match parsed
            .get("action")
            .cloned()
            .and_then(|v| serde_json::from_value(v).ok())
        {
            Some(a) => a,
            None => {
                Self::reply_call_err(host, &meta.call_id, "invalid conf_change action");
                return;
            }
        };
        let target_did = parsed
            .get("target_did")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let target_addr = parsed
            .get("target_addr")
            .and_then(Value::as_str)
            .map(str::to_owned);

        let result = {
            let Some(g) = self.groups.get_mut(group_id) else {
                Self::reply_call_err(
                    host,
                    &meta.call_id,
                    &format!("unknown raft group `{group_id}`"),
                );
                return;
            };
            let term = g.raft.current_term();
            match g
                .raft
                .propose_conf_change_with_addr(action, target_did.clone(), target_addr.clone())
            {
                Ok((idx, actions)) => {
                    if let Some(addr) = target_addr {
                        g.meta.peer_addrs.insert(target_did, addr);
                        if let Ok(op) = put_meta_op(&g.meta) {
                            let _ = host.kv_batch(vec![op]);
                        }
                    }
                    g.pending_conf_calls.insert((term, idx), meta.clone());
                    Ok(actions)
                }
                Err(err) => Err(err.to_string()),
            }
        };
        match result {
            Ok(actions) => self.execute_actions(host, group_id, actions),
            Err(err) => Self::reply_call_err(host, &meta.call_id, &err),
        }
    }

    fn propose_coord_batch<H>(
        &mut self,
        host: &mut H,
        group_id: &str,
        items: Vec<PendingCoordItem>,
    ) where
        H: HostClient,
    {
        if items.is_empty() {
            return;
        }
        let now_ms = self.last_now_ms;
        let mut encode_errors: Vec<(String, String)> = Vec::new();
        let result = {
            let Some(g) = self.groups.get_mut(group_id) else {
                let err = format!("unknown raft group `{group_id}`");
                for item in items {
                    Self::reply_call_err(host, &item.call.call_id, &err);
                }
                return;
            };
            let mut valid_calls = Vec::with_capacity(items.len());
            let mut batch_bytes = Vec::with_capacity(items.len());
            for item in items {
                let envelope = ReplicatedCommand {
                    request_id: item.call.request_id.clone(),
                    leader_tick: g.stamp_leader_tick(&item.cmd, now_ms),
                    principal_did: item.principal_did,
                    cmd: item.cmd,
                };
                match cbor_encode(&envelope) {
                    Ok(bytes) => {
                        valid_calls.push(item.call);
                        batch_bytes.push(bytes);
                    }
                    Err(err) => encode_errors.push((item.call.call_id, err)),
                }
            }
            if batch_bytes.is_empty() {
                Ok(Vec::new())
            } else {
                let term = g.raft.current_term();
                match g.raft.propose_commands_batch(batch_bytes) {
                    Ok((indices, actions)) => {
                        for (meta, idx) in valid_calls.into_iter().zip(indices) {
                            g.pending_cmd_calls.insert((term, idx), meta);
                        }
                        Ok(actions)
                    }
                    Err(err) => Err((valid_calls, err.to_string())),
                }
            }
        };
        for (call_id, err) in encode_errors {
            Self::reply_call_err(host, &call_id, &err);
        }
        match result {
            Ok(actions) if !actions.is_empty() => self.execute_actions(host, group_id, actions),
            Ok(_) => {}
            Err((calls, err)) => {
                for meta in calls {
                    Self::reply_call_err(host, &meta.call_id, &err);
                }
            }
        }
    }

    fn anchor_group_checkpoint<H>(&mut self, host: &mut H, group_id: &str) -> Result<Value, String>
    where
        H: HostClient,
    {
        let Some(g) = self.groups.get_mut(group_id) else {
            return Err(format!("unknown raft group `{group_id}`"));
        };
        let parent_ids: Vec<String> = g.meta.last_checkpoint_id.clone().into_iter().collect();
        let term = g.raft.current_term();
        let last_index = g.sm.last_applied().min(g.raft.commit_index());
        let voters = g.raft.conf().voters.clone();
        let (checkpoint_id, state_sha256) = anchor_checkpoint(
            host,
            group_id,
            &parent_ids,
            term,
            last_index,
            &voters,
            g.sm.state(),
        )?;
        if g.meta.last_checkpoint_id.as_deref() != Some(checkpoint_id.as_str()) {
            g.meta.last_checkpoint_id = Some(checkpoint_id.clone());
            if let Ok(op) = put_meta_op(&g.meta) {
                let _ = host.kv_batch(vec![op]);
            }
        }
        prune_old_checkpoints(host, group_id, MAX_RETAINED_CHECKPOINTS);
        Ok(json!({
            "checkpoint_id": checkpoint_id,
            "parent_ids": parent_ids,
            "term": term,
            "last_index": last_index,
            "state_sha256": state_sha256,
        }))
    }

    fn execute_actions<H>(&mut self, host: &mut H, group_id: &str, actions: Vec<RaftAction>)
    where
        H: HostClient,
    {
        let mut kv_ops: Vec<KvWriteOp> = Vec::new();
        let mut outbound: Vec<(String, RaftMessage)> = Vec::new();
        let mut commit_target: Option<u64> = None;
        let mut status_dirty = false;
        let mut restored_snap: Option<(CoordState, ConfState)> = None;
        let mut displaced_errors: Vec<(String, String)> = Vec::new();

        {
            let Some(g) = self.groups.get_mut(group_id) else {
                return;
            };
            for action in actions {
                match action {
                    RaftAction::PersistHardState(hs) => {
                        match put_hard_state_op(group_id, &hs) {
                            Ok(op) => kv_ops.push(op),
                            Err(err) => {
                                Self::halt_group(host, g, &err);
                                return;
                            }
                        }
                        status_dirty = true;
                    }
                    RaftAction::PersistEntries {
                        truncate_from,
                        entries,
                    } => {
                        if let Some(from_idx) = truncate_from {
                            let disp_p: Vec<_> = g
                                .pending_cmd_calls
                                .keys()
                                .copied()
                                .filter(|&(_, idx)| idx >= from_idx)
                                .collect();
                            for key @ (term, index) in disp_p {
                                if let Some(meta) = g.pending_cmd_calls.remove(&key) {
                                    displaced_errors.push((
                                        meta.call_id,
                                        ProposeError::OutcomeUnknown { index, term }.to_string(),
                                    ));
                                }
                            }
                            let disp_c: Vec<_> = g
                                .pending_conf_calls
                                .keys()
                                .copied()
                                .filter(|&(_, idx)| idx >= from_idx)
                                .collect();
                            for key in disp_c {
                                if let Some(meta) = g.pending_conf_calls.remove(&key) {
                                    displaced_errors.push((
                                        meta.call_id,
                                        "uncommitted conf change truncated by new leader".into(),
                                    ));
                                }
                            }
                        }
                        match persist_entries_ops(group_id, truncate_from, &entries) {
                            Ok(ops) => kv_ops.extend(ops),
                            Err(err) => {
                                Self::halt_group(host, g, &err);
                                return;
                            }
                        }
                    }
                    RaftAction::PersistSnapshot {
                        snapshot,
                        clear_all_entries,
                    } => {
                        let coord = match cbor_decode::<CoordState>(&snapshot.bytes) {
                            Ok(c) if c.last_applied_index == snapshot.meta.index => c,
                            _ => {
                                Self::halt_group(host, g, "corrupt snapshot payload");
                                return;
                            }
                        };
                        let snap_conf = snapshot.meta.conf.clone();
                        match persist_snapshot_ops(group_id, &snapshot, clear_all_entries) {
                            Ok(ops) => kv_ops.extend(ops),
                            Err(err) => {
                                Self::halt_group(host, g, &err);
                                return;
                            }
                        }
                        restored_snap = Some((coord, snap_conf));
                        status_dirty = true;
                    }
                    RaftAction::Send { to_did, msg } => outbound.push((to_did, msg)),
                    RaftAction::CommitUpTo(idx) => {
                        commit_target = Some(commit_target.map_or(idx, |c| c.max(idx)));
                        status_dirty = true;
                    }
                    RaftAction::RedrawElectionTimeout | RaftAction::LeaderChanged(_) => {
                        status_dirty = true;
                        let next_timeout = self.rng.range_inclusive(
                            g.active_tuning.election_timeout_min_ticks,
                            g.active_tuning.election_timeout_max_ticks,
                        );
                        g.raft.set_election_timeout_ticks(next_timeout);
                    }
                    RaftAction::ReadIndexReady { .. } | RaftAction::ReadIndexFailed { .. } => {}
                }
            }
        }

        // Phase 1: Single atomic crash-durable KV commit BEFORE any network Send!
        if !kv_ops.is_empty() {
            if let Err(err) = host.kv_batch(kv_ops) {
                if let Some(g) = self.groups.get_mut(group_id) {
                    Self::halt_group(host, g, &format!("durable kv_batch failed: {err}"));
                }
                return;
            }
        }

        for (call_id, err) in displaced_errors {
            Self::reply_call_err(host, &call_id, &err);
        }

        if let Some((coord, snap_conf)) = restored_snap {
            if let Some(g) = self.groups.get_mut(group_id) {
                if snap_conf.member_kind(g.raft.self_did()) != MemberKind::Absent {
                    let before = g.meta.peer_addrs.len();
                    g.meta
                        .peer_addrs
                        .retain(|did, _| snap_conf.member_kind(did) != MemberKind::Absent);
                    if g.meta.peer_addrs.len() != before {
                        if let Ok(op) = put_meta_op(&g.meta) {
                            let _ = host.kv_batch(vec![op]);
                        }
                    }
                }
                g.sm.restore(coord);
                Self::sync_tuning(g);
                project_coord_state(host, group_id, g.sm.state(), &mut g.view_cache, true);
            }
        }

        // Phase 2: Send compact CBOR outbound RPCs over DID-verified /gents/pack-stream/1.
        for (to_did, msg) in outbound {
            let peer_addr = self
                .groups
                .get(group_id)
                .and_then(|g| g.meta.peer_addrs.get(&to_did).cloned())
                .or_else(|| self.known_peers.get(&to_did).cloned());
            let Some(peer_addr) = peer_addr else {
                continue;
            };
            let is_snap = matches!(msg, RaftMessage::InstallSnapshotReq(_));
            let env = RaftEnvelope {
                group_id: group_id.to_owned(),
                from_did: self.self_did.clone(),
                to_did,
                msg,
            };
            if let Ok(bytes) = cbor_encode(&env) {
                let bulk = is_snap || bytes.len() > BULK_THRESHOLD_BYTES;
                let _ = host.p2p_send(&peer_addr, RAFT_RPC_PROTOCOL, &bytes, bulk);
            }
        }

        // Phase 3: Apply newly committed entries deterministically and project ONLY dirty views.
        let mut dirty_views = DirtyViews::default();
        let mut should_compact = false;
        if let Some(target) = commit_target {
            let mut completed_calls: Vec<(String, Value)> = Vec::new();
            let mut meta_to_save: Option<GroupMeta> = None;

            if let Some(g) = self.groups.get_mut(group_id) {
                let mut applied_any = false;
                for idx in (g.sm.last_applied() + 1)..=target {
                    let Some(entry) = g.raft.entry_at(idx).cloned() else {
                        Self::halt_group(host, g, &format!("missing committed entry at {idx}"));
                        return;
                    };
                    match entry.payload {
                        EntryPayload::Noop => {
                            g.sm.advance_applied(entry.index);
                            applied_any = true;
                        }
                        EntryPayload::ConfChange {
                            action,
                            target_did,
                            target_addr,
                            ..
                        } => {
                            if let Some(addr) = target_addr {
                                g.meta.peer_addrs.insert(target_did.clone(), addr);
                                meta_to_save = Some(g.meta.clone());
                            }
                            if action == ConfChangeAction::RemoveMember
                                && g.raft.conf().member_kind(&target_did) == MemberKind::Absent
                            {
                                g.meta.peer_addrs.remove(&target_did);
                                meta_to_save = Some(g.meta.clone());
                            }
                            g.sm.advance_applied(entry.index);
                            if let Some(meta) = g.pending_conf_calls.remove(&(entry.term, entry.index)) {
                                completed_calls.push((
                                    meta.call_id,
                                    json!({
                                        "status": "committed",
                                        "group_id": group_id,
                                        "request_id": meta.request_id,
                                        "index": entry.index,
                                    }),
                                ));
                            }
                            applied_any = true;
                            status_dirty = true;
                        }
                        EntryPayload::Command { data } => {
                            let Ok(env) = cbor_decode::<ReplicatedCommand>(&data) else {
                                Self::halt_group(host, g, "undecodable committed command");
                                return;
                            };
                            let cmd_for_dirty = env.cmd.clone();
                            let (result_idx, out) = g.sm.apply_replicated(entry.index, entry.term, env);
                            dirty_views.record(&cmd_for_dirty, &out);
                            let pruned = g.sm.drain_pruned_views();
                            dirty_views.task_ids.extend(pruned.task_ids);
                            dirty_views.lease_names.extend(pruned.lease_names);
                            if let Some(meta) = g.pending_cmd_calls.remove(&(entry.term, entry.index)) {
                                completed_calls.push((
                                    meta.call_id,
                                    json!({
                                        "status": "committed",
                                        "group_id": group_id,
                                        "request_id": meta.request_id,
                                        "index": result_idx,
                                        "output": out,
                                    }),
                                ));
                            }
                            applied_any = true;
                            g.uncompacted_applied += 1;
                        }
                    }
                }
                if applied_any {
                    Self::sync_tuning(g);
                }
                if g.uncompacted_applied >= g.active_tuning.snapshot_threshold_entries
                    && !g.raft.has_inflight_snapshot_transfers()
                {
                    should_compact = true;
                }
            }

            if let Some(meta) = meta_to_save {
                if let Ok(op) = put_meta_op(&meta) {
                    let _ = host.kv_batch(vec![op]);
                }
            }
            if !dirty_views.is_empty() {
                if let Some(g) = self.groups.get_mut(group_id) {
                    project_dirty_views(host, group_id, g.sm.state(), &dirty_views, &mut g.view_cache);
                }
            }
            for (call_id, val) in completed_calls {
                Self::reply_call_ok(host, &call_id, &val);
            }
            if should_compact {
                self.compact_group(host, group_id, 16);
            }
        }

        // Fail pending sibling calls if this node stepped down from Leader.
        let mut stepdown_errors = Vec::new();
        if let Some(g) = self.groups.get_mut(group_id) {
            if g.raft.role() != Role::Leader {
                for ((term, index), meta) in std::mem::take(&mut g.pending_cmd_calls) {
                    stepdown_errors.push((
                        meta.call_id,
                        ProposeError::OutcomeUnknown { index, term }.to_string(),
                    ));
                }
                let not_leader = ProposeError::NotLeader {
                    leader: g.raft.leader_did().map(str::to_owned),
                }
                .to_string();
                for (_, meta) in std::mem::take(&mut g.pending_conf_calls) {
                    stepdown_errors.push((meta.call_id, not_leader.clone()));
                }
            }
        }
        for (call_id, err) in stepdown_errors {
            Self::reply_call_err(host, &call_id, &err);
        }

        if status_dirty {
            let now_ms = self.last_now_ms;
            if let Some(g) = self.groups.get_mut(group_id) {
                g.maybe_project_status(host, now_ms, false);
            }
        }
    }

    fn compact_group<H>(&mut self, host: &mut H, group_id: &str, keep_trailing: u64)
    where
        H: HostClient,
    {
        let snap = {
            let Some(g) = self.groups.get_mut(group_id) else {
                return;
            };
            let applied = g.sm.last_applied().min(g.raft.commit_index());
            if applied <= g.raft.snapshot_index()
                || (keep_trailing > 0
                    && applied.saturating_sub(g.raft.snapshot_index()) <= keep_trailing)
            {
                return;
            }
            let Ok(bytes) = cbor_encode(g.sm.state()) else {
                return;
            };
            let Some(snap) = g.raft.prepare_snapshot(applied, bytes) else {
                g.uncompacted_applied = 0;
                return;
            };
            snap
        };
        if let Ok(ops) = persist_snapshot_ops(group_id, &snap, false) {
            if host.kv_batch(ops).is_ok() {
                let mut should_anchor = false;
                if let Some(g) = self.groups.get_mut(group_id) {
                    g.raft.commit_compaction(snap);
                    g.uncompacted_applied = 0;
                    g.compactions_since_checkpoint += 1;
                    if g.compactions_since_checkpoint >= CHECKPOINT_EVERY_COMPACTIONS {
                        g.compactions_since_checkpoint = 0;
                        should_anchor = true;
                    }
                }
                if should_anchor {
                    let _ = self.anchor_group_checkpoint(host, group_id);
                }
            }
        }
    }

    fn sync_tuning(g: &mut GroupRuntime) {
        let next = g.sm.state().tuning.clone();
        if next != g.active_tuning {
            g.raft.apply_tuning(&next);
            g.active_tuning = next;
        }
    }

    fn halt_group<H>(host: &mut H, g: &mut GroupRuntime, reason: &str)
    where
        H: HostClient,
    {
        g.halted = true;
        for (_, meta) in std::mem::take(&mut g.pending_cmd_calls) {
            Self::reply_call_err(host, &meta.call_id, reason);
        }
        for (_, meta) in std::mem::take(&mut g.pending_conf_calls) {
            Self::reply_call_err(host, &meta.call_id, reason);
        }
    }
}
