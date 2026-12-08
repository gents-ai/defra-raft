use std::collections::{BTreeMap, BTreeSet};

use defra_raft_core::{
    sha256_hex, ConfState, CoordCommand, CoordOutput, CoordState, GroupTuning, HardState,
    KvEntry, LeaseEntry, RaftEntry, Role, SnapshotData, TaskEntry, TaskStatus,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::host::{HostClient, KvWriteOp};

pub fn cbor_encode<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    ciborium::into_writer(value, &mut buf).map_err(|e| format!("cbor encode: {e}"))?;
    Ok(buf)
}

pub fn cbor_decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    ciborium::from_reader(bytes).map_err(|e| format!("cbor decode: {e}"))
}

#[derive(Debug, Default)]
pub struct ViewDocCache {
    pub status_doc_id: Option<String>,
    pub config_doc_id: Option<String>,
    pub kv_doc_ids: BTreeMap<String, String>,
    pub lease_doc_ids: BTreeMap<String, String>,
    pub task_doc_ids: BTreeMap<String, String>,
}

#[derive(Debug, Default)]
pub struct DirtyViews {
    pub tuning: bool,
    pub kv_keys: BTreeSet<String>,
    pub lease_names: BTreeSet<String>,
    pub task_ids: BTreeSet<String>,
}

impl DirtyViews {
    pub fn record(&mut self, cmd: &CoordCommand, out: &CoordOutput) {
        match cmd {
            CoordCommand::KvPut { key, .. }
            | CoordCommand::KvCas { key, .. }
            | CoordCommand::KvDelete { key, .. } => {
                self.kv_keys.insert(key.clone());
            }
            CoordCommand::LockAcquire { name, .. }
            | CoordCommand::LockRenew { name, .. }
            | CoordCommand::LockRelease { name, .. } => {
                self.lease_names.insert(name.clone());
            }
            CoordCommand::TaskEnqueue { task_id, .. }
            | CoordCommand::TaskHeartbeat { task_id, .. }
            | CoordCommand::TaskAck { task_id, .. }
            | CoordCommand::TaskNack { task_id, .. }
            | CoordCommand::TaskFail { task_id, .. } => {
                self.task_ids.insert(task_id.clone());
            }
            CoordCommand::TaskClaim { .. } => {
                if let CoordOutput::TaskClaim {
                    task_id: Some(tid), ..
                } = out
                {
                    self.task_ids.insert(tid.clone());
                }
            }
            CoordCommand::GroupTune { .. } => {
                self.tuning = true;
            }
            CoordCommand::BarrierArrive { .. }
            | CoordCommand::VotePropose { .. }
            | CoordCommand::VoteCast { .. } => {}
        }
    }

    pub fn is_empty(&self) -> bool {
        !self.tuning
            && self.kv_keys.is_empty()
            && self.lease_names.is_empty()
            && self.task_ids.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMeta {
    pub group_id: String,
    pub initial_conf: ConfState,
    pub peer_addrs: BTreeMap<String, String>,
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

pub struct GroupStatusSnapshot {
    pub group_id: String,
    pub self_did: String,
    pub role: Role,
    pub term: u64,
    pub leader_did: Option<String>,
    pub commit_index: u64,
    pub applied_index: u64,
    pub voters: Vec<String>,
    pub learners: Vec<String>,
}

fn encoded_group_id(group_id: &str) -> String {
    format!("{:08x}:{group_id}", group_id.len())
}

pub fn meta_key(group_id: &str) -> Vec<u8> {
    [b"g/0_meta/".as_slice(), encoded_group_id(group_id).as_bytes()].concat()
}

pub fn hard_state_key(group_id: &str) -> Vec<u8> {
    [b"g/1_hs/".as_slice(), encoded_group_id(group_id).as_bytes()].concat()
}

pub fn snap_key(group_id: &str) -> Vec<u8> {
    [b"g/2_snap/".as_slice(), encoded_group_id(group_id).as_bytes()].concat()
}

pub fn log_prefix(group_id: &str) -> Vec<u8> {
    [b"g/3_log/".as_slice(), encoded_group_id(group_id).as_bytes(), b"/"].concat()
}

pub fn log_key(group_id: &str, index: u64) -> Vec<u8> {
    let mut key = log_prefix(group_id);
    key.extend_from_slice(format!("{index:020}").as_bytes());
    key
}

pub fn put_meta_op(meta: &GroupMeta) -> Result<KvWriteOp, String> {
    let val = cbor_encode(meta)?;
    Ok(KvWriteOp::put(&meta_key(&meta.group_id), &val))
}

pub fn put_hard_state_op(group_id: &str, hs: &HardState) -> Result<KvWriteOp, String> {
    let val = cbor_encode(hs)?;
    Ok(KvWriteOp::put(&hard_state_key(group_id), &val))
}

pub fn persist_entries_ops(
    group_id: &str,
    truncate_from: Option<u64>,
    entries: &[RaftEntry],
) -> Result<Vec<KvWriteOp>, String> {
    let mut ops = Vec::with_capacity(entries.len() + usize::from(truncate_from.is_some()));
    if let Some(from_idx) = truncate_from {
        ops.push(KvWriteOp::delete_range(
            &log_prefix(group_id),
            Some(&log_key(group_id, from_idx)),
            None,
        ));
    }
    for entry in entries {
        let val = cbor_encode(entry)?;
        ops.push(KvWriteOp::put(&log_key(group_id, entry.index), &val));
    }
    Ok(ops)
}

pub fn persist_snapshot_ops(
    group_id: &str,
    snapshot: &SnapshotData,
    clear_all_entries: bool,
) -> Result<Vec<KvWriteOp>, String> {
    let val = cbor_encode(snapshot)?;
    let mut ops = vec![KvWriteOp::put(&snap_key(group_id), &val)];
    if clear_all_entries {
        ops.push(KvWriteOp::delete_prefix(&log_prefix(group_id)));
    } else if snapshot.meta.index > 0 {
        let end_key = log_key(group_id, snapshot.meta.index.saturating_add(1));
        ops.push(KvWriteOp::delete_range(
            &log_prefix(group_id),
            None,
            Some(&end_key),
        ));
    }
    Ok(ops)
}

fn decode_group_prefix(rest: &[u8]) -> Option<(&str, &[u8])> {
    let colon = rest.iter().position(|&b| b == b':')?;
    let len_str = std::str::from_utf8(&rest[..colon]).ok()?;
    let len = usize::from_str_radix(len_str, 16).ok()?;
    let after = &rest[colon + 1..];
    if after.len() < len {
        return None;
    }
    let gid = std::str::from_utf8(&after[..len]).ok()?;
    Some((gid, &after[len..]))
}

pub fn load_all_groups<H>(host: &mut H) -> Result<Vec<LoadedGroup>, String>
where
    H: HostClient,
{
    // Keep metadata (`g/0_meta/`), hard state (`g/1_hs/`), and snapshots (`g/2_snap/`)
    // on prefixes disjoint from WAL entries (`g/3_log/`) so a large uncompacted log can
    // never push meta/snap past the host's scan limit.
    let mut metas: BTreeMap<String, GroupMeta> = BTreeMap::new();
    for (key, val) in host.kv_scan(b"g/0_meta/", None)? {
        if let Some((gid, b"")) = key.strip_prefix(b"g/0_meta/").and_then(decode_group_prefix) {
            let meta: GroupMeta =
                cbor_decode(&val).map_err(|e| format!("decode meta for {gid}: {e}"))?;
            metas.insert(gid.to_owned(), meta);
        }
    }

    let mut hard_states: BTreeMap<String, HardState> = BTreeMap::new();
    for (key, val) in host.kv_scan(b"g/1_hs/", None)? {
        if let Some((gid, b"")) = key.strip_prefix(b"g/1_hs/").and_then(decode_group_prefix) {
            let hs: HardState =
                cbor_decode(&val).map_err(|e| format!("decode hs for {gid}: {e}"))?;
            hard_states.insert(gid.to_owned(), hs);
        }
    }

    let mut snapshots: BTreeMap<String, SnapshotData> = BTreeMap::new();
    for (key, val) in host.kv_scan(b"g/2_snap/", None)? {
        if let Some((gid, b"")) = key.strip_prefix(b"g/2_snap/").and_then(decode_group_prefix) {
            let snap: SnapshotData =
                cbor_decode(&val).map_err(|e| format!("decode snap for {gid}: {e}"))?;
            snapshots.insert(gid.to_owned(), snap);
        }
    }

    let mut groups = Vec::with_capacity(metas.len());
    for (gid, meta) in metas {
        let lp = log_prefix(&gid);
        let mut entries = Vec::new();
        for (_, val) in host.kv_scan(&lp, None)? {
            let entry: RaftEntry =
                cbor_decode(&val).map_err(|e| format!("decode log entry for {gid}: {e}"))?;
            entries.push(entry);
        }
        entries.sort_by_key(|e| e.index);
        groups.push(LoadedGroup {
            meta,
            hard_state: hard_states.remove(&gid).unwrap_or_default(),
            snapshot: snapshots.remove(&gid),
            entries,
        });
    }
    Ok(groups)
}

fn gql_i64(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn role_str(role: Role) -> &'static str {
    match role {
        Role::Follower => "follower",
        Role::PreCandidate => "pre_candidate",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    }
}

fn task_status_str(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "pending",
        TaskStatus::Claimed => "claimed",
        TaskStatus::Completed => "completed",
        TaskStatus::Failed => "failed",
    }
}

pub fn announce_self_peer<H>(host: &mut H, self_did: &str, p2p_addr: &str)
where
    H: HostClient,
{
    if self_did.is_empty() || p2p_addr.is_empty() {
        return;
    }
    let rows = match host.doc_query(
        "RaftPeer",
        &["_docID", "p2p_addr", "status"],
        Some(json!({ "peer_did": { "_eq": self_did } })),
        Some(4),
    ) {
        Ok(rows) => rows,
        Err(_) => return,
    };
    let mut fields = Map::new();
    fields.insert("name".into(), json!(self_did));
    fields.insert("peer_did".into(), json!(self_did));
    fields.insert("p2p_addr".into(), json!(p2p_addr));
    fields.insert("status".into(), json!("ready"));
    if let Some(doc_id) = rows.first().and_then(|r| r.get("_docID")).and_then(Value::as_str) {
        let _ = host.doc_update("RaftPeer", doc_id, fields);
    } else {
        let _ = host.doc_create("RaftPeer", fields);
    }
}

pub fn load_known_peers<H>(host: &mut H) -> BTreeMap<String, String>
where
    H: HostClient,
{
    let mut out = BTreeMap::new();
    let Ok(rows) = host.doc_query("RaftPeer", &["peer_did", "p2p_addr"], None, Some(256)) else {
        return out;
    };
    for row in rows {
        if let (Some(did), Some(addr)) = (
            row.get("peer_did").and_then(Value::as_str),
            row.get("p2p_addr").and_then(Value::as_str),
        ) {
            if !did.is_empty() && !addr.is_empty() {
                out.insert(did.to_owned(), addr.to_owned());
            }
        }
    }
    out
}

fn upsert_group_singleton<H>(
    host: &mut H,
    collection: &str,
    group_id: &str,
    mut fields: Map<String, Value>,
    cached_id: &mut Option<String>,
) where
    H: HostClient,
{
    if let Some(doc_id) = cached_id.as_deref() {
        if host.doc_update(collection, doc_id, fields.clone()).is_ok() {
            return;
        }
        *cached_id = None;
    }
    let Ok(rows) = host.doc_query(
        collection,
        &["_docID"],
        Some(json!({ "group_id": { "_eq": group_id } })),
        Some(4),
    ) else {
        return;
    };
    if let Some(doc_id) = rows.first().and_then(|r| r.get("_docID")).and_then(Value::as_str) {
        let _ = host.doc_update(collection, doc_id, fields);
        *cached_id = Some(doc_id.to_owned());
    } else {
        fields.insert("group_id".into(), json!(group_id));
        if let Ok(Some(doc_id)) = host.doc_create(collection, fields) {
            *cached_id = Some(doc_id);
        }
    }
}

pub fn project_group_status<H>(host: &mut H, st: &GroupStatusSnapshot, cache: &mut ViewDocCache)
where
    H: HostClient,
{
    let mut fields = Map::new();
    fields.insert("self_did".into(), json!(st.self_did));
    fields.insert("role".into(), json!(role_str(st.role)));
    fields.insert("term".into(), json!(gql_i64(st.term)));
    fields.insert("leader_did".into(), json!(st.leader_did.as_deref().unwrap_or("")));
    fields.insert("commit_index".into(), json!(gql_i64(st.commit_index)));
    fields.insert("applied_index".into(), json!(gql_i64(st.applied_index)));
    fields.insert(
        "voters_json".into(),
        json!(serde_json::to_string(&st.voters).unwrap_or_else(|_| "[]".into())),
    );
    fields.insert(
        "learners_json".into(),
        json!(serde_json::to_string(&st.learners).unwrap_or_else(|_| "[]".into())),
    );
    upsert_group_singleton(
        host,
        "RaftGroupStatus",
        &st.group_id,
        fields,
        &mut cache.status_doc_id,
    );
}

pub fn project_group_config<H>(
    host: &mut H,
    group_id: &str,
    t: &GroupTuning,
    cache: &mut ViewDocCache,
) where
    H: HostClient,
{
    let mut fields = Map::new();
    fields.insert("tick_ms".into(), json!(gql_i64(t.tick_ms)));
    fields.insert("election_timeout_min_ticks".into(), json!(gql_i64(t.election_timeout_min_ticks)));
    fields.insert("election_timeout_max_ticks".into(), json!(gql_i64(t.election_timeout_max_ticks)));
    fields.insert("heartbeat_interval_ticks".into(), json!(gql_i64(t.heartbeat_interval_ticks)));
    fields.insert("snapshot_threshold_entries".into(), json!(gql_i64(t.snapshot_threshold_entries)));
    fields.insert("max_entries_per_append".into(), json!(gql_i64(t.max_entries_per_append)));
    fields.insert("max_append_bytes".into(), json!(gql_i64(t.max_append_bytes)));
    fields.insert("snapshot_chunk_bytes".into(), json!(gql_i64(t.snapshot_chunk_bytes)));
    upsert_group_singleton(
        host,
        "RaftGroupConfig",
        group_id,
        fields,
        &mut cache.config_doc_id,
    );
}

fn kv_fields(e: &KvEntry) -> Map<String, Value> {
    let mut f = Map::new();
    f.insert("value".into(), json!(e.value));
    f.insert("version".into(), json!(gql_i64(e.version)));
    f
}

fn lease_fields(l: &LeaseEntry) -> Map<String, Value> {
    let mut f = Map::new();
    f.insert("holder_did".into(), json!(l.holder_did));
    f.insert("fencing_token".into(), json!(gql_i64(l.fencing_token)));
    f.insert("expires_at_tick".into(), json!(gql_i64(l.expires_at_tick)));
    f
}

fn task_fields(t: &TaskEntry, is_create: bool) -> Map<String, Value> {
    let mut f = Map::new();
    if is_create {
        f.insert("queue".into(), json!(t.queue));
        f.insert("payload".into(), json!(t.payload));
    }
    f.insert("status".into(), json!(task_status_str(t.status)));
    f.insert("holder_did".into(), json!(t.holder_did.as_deref().unwrap_or("")));
    f.insert("fencing_token".into(), json!(gql_i64(t.fencing_token)));
    f.insert("lease_expires_at_tick".into(), json!(gql_i64(t.lease_expires_at_tick)));
    f.insert("attempts".into(), json!(gql_i64(t.attempts)));
    f.insert("result".into(), json!(t.result));
    f
}

#[allow(clippy::too_many_arguments)]
fn reconcile_view<H, T, FK, FF>(
    host: &mut H,
    collection: &str,
    key_field: &str,
    group_id: &str,
    applied_index: u64,
    prune_stale: bool,
    items: &[T],
    key_of: FK,
    fields_of: FF,
    doc_cache: &mut BTreeMap<String, String>,
) where
    H: HostClient,
    FK: Fn(&T) -> &str,
    FF: Fn(&T, bool) -> Map<String, Value>,
{
    doc_cache.clear();
    let Ok(rows) = host.doc_query(
        collection,
        &["_docID", key_field],
        Some(json!({ "group_id": { "_eq": group_id } })),
        Some(256),
    ) else {
        return;
    };
    let truncated = rows.len() >= 256;
    let mut existing: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        if let (Some(id), Some(k)) = (
            row.get("_docID").and_then(Value::as_str),
            row.get(key_field).and_then(Value::as_str),
        ) {
            existing.entry(k.to_owned()).or_default().push(id.to_owned());
        }
    }
    for item in items {
        let key = key_of(item);
        let mut ids = existing.remove(key).unwrap_or_default();
        if ids.is_empty() && truncated {
            if let Ok(found) = host.doc_query(
                collection,
                &["_docID"],
                Some(json!({
                    "group_id": { "_eq": group_id },
                    key_field: { "_eq": key }
                })),
                Some(4),
            ) {
                for row in found {
                    if let Some(id) = row.get("_docID").and_then(Value::as_str) {
                        ids.push(id.to_owned());
                    }
                }
            }
        }
        if let Some(id) = ids.first() {
            let mut fields = fields_of(item, false);
            fields.insert("updated_at_index".into(), json!(gql_i64(applied_index)));
            let _ = host.doc_update(collection, id, fields);
            doc_cache.insert(key.to_owned(), id.clone());
            for dup in ids.iter().skip(1) {
                let _ = host.doc_delete(collection, dup);
            }
        } else {
            let mut fields = fields_of(item, true);
            fields.insert("group_id".into(), json!(group_id));
            fields.insert(key_field.into(), json!(key));
            // Stamp Raft log index on create so recreating a previously deleted key
            // mints a distinct content-addressed DefraDB _docID and never collides
            // with the tombstoned docID.
            fields.insert("updated_at_index".into(), json!(gql_i64(applied_index)));
            if let Ok(Some(id)) = host.doc_create(collection, fields) {
                doc_cache.insert(key.to_owned(), id);
            }
        }
    }
    if prune_stale {
        for stale in existing.into_values().flatten() {
            let _ = host.doc_delete(collection, &stale);
        }
    }
}

struct ViewTarget<'a> {
    collection: &'a str,
    key_field: &'a str,
    group_id: &'a str,
    key: &'a str,
    applied_index: u64,
}

fn upsert_single_view<H, T, FF>(
    host: &mut H,
    target: ViewTarget<'_>,
    item: Option<&T>,
    fields_of: FF,
    doc_cache: &mut BTreeMap<String, String>,
) where
    H: HostClient,
    FF: Fn(&T, bool) -> Map<String, Value>,
{
    let ViewTarget { collection, key_field, group_id, key, applied_index } = target;
    match item {
        Some(val) => {
            if let Some(doc_id) = doc_cache.get(key).cloned() {
                let mut fields = fields_of(val, false);
                fields.insert("updated_at_index".into(), json!(gql_i64(applied_index)));
                if host.doc_update(collection, &doc_id, fields).is_ok() {
                    return;
                }
                doc_cache.remove(key);
            }
            if let Ok(rows) = host.doc_query(
                collection,
                &["_docID"],
                Some(json!({
                    "group_id": { "_eq": group_id },
                    key_field: { "_eq": key }
                })),
                Some(1),
            ) {
                if let Some(doc_id) = rows.first().and_then(|r| r.get("_docID")).and_then(Value::as_str) {
                    let mut fields = fields_of(val, false);
                    fields.insert("updated_at_index".into(), json!(gql_i64(applied_index)));
                    let _ = host.doc_update(collection, doc_id, fields);
                    doc_cache.insert(key.to_owned(), doc_id.to_owned());
                    return;
                }
            }
            let mut fields = fields_of(val, true);
            fields.insert("group_id".into(), json!(group_id));
            fields.insert(key_field.into(), json!(key));
            fields.insert("updated_at_index".into(), json!(gql_i64(applied_index)));
            if let Ok(Some(id)) = host.doc_create(collection, fields) {
                doc_cache.insert(key.to_owned(), id);
            }
        }
        None => {
            if let Some(doc_id) = doc_cache.remove(key) {
                let _ = host.doc_delete(collection, &doc_id);
                return;
            }
            if let Ok(rows) = host.doc_query(
                collection,
                &["_docID"],
                Some(json!({
                    "group_id": { "_eq": group_id },
                    key_field: { "_eq": key }
                })),
                Some(4),
            ) {
                for row in rows {
                    if let Some(doc_id) = row.get("_docID").and_then(Value::as_str) {
                        let _ = host.doc_delete(collection, doc_id);
                    }
                }
            }
        }
    }
}

/// Full view reconciliation used on group creation, snapshot install (`prune_stale = true`),
/// and snapshot-backed boot recovery (`prune_stale = false` so post-snapshot WAL views stay live).
pub fn project_coord_state<H>(
    host: &mut H,
    group_id: &str,
    state: &CoordState,
    cache: &mut ViewDocCache,
    prune_stale: bool,
) where
    H: HostClient,
{
    let idx = state.last_applied_index;
    project_group_config(host, group_id, &state.tuning, cache);
    reconcile_view(
        host,
        "RaftKvView",
        "key",
        group_id,
        idx,
        prune_stale,
        &state.kv,
        |e| &e.key,
        |e, _| kv_fields(e),
        &mut cache.kv_doc_ids,
    );
    reconcile_view(
        host,
        "RaftLeaseView",
        "name",
        group_id,
        idx,
        prune_stale,
        &state.leases,
        |l| &l.name,
        |l, _| lease_fields(l),
        &mut cache.lease_doc_ids,
    );
    reconcile_view(
        host,
        "RaftTaskView",
        "task_id",
        group_id,
        idx,
        prune_stale,
        &state.tasks,
        |t| &t.task_id,
        task_fields,
        &mut cache.task_doc_ids,
    );
}

/// O(1)-per-key incremental view projection for newly committed commands.
pub fn project_dirty_views<H>(
    host: &mut H,
    group_id: &str,
    state: &CoordState,
    dirty: &DirtyViews,
    cache: &mut ViewDocCache,
) where
    H: HostClient,
{
    let applied_index = state.last_applied_index;
    if dirty.tuning {
        project_group_config(host, group_id, &state.tuning, cache);
    }
    for key in &dirty.kv_keys {
        let item = state.kv.iter().find(|e| e.key == *key);
        upsert_single_view(
            host,
            ViewTarget { collection: "RaftKvView", key_field: "key", group_id, key, applied_index },
            item,
            |e, _| kv_fields(e),
            &mut cache.kv_doc_ids,
        );
    }
    for name in &dirty.lease_names {
        let item = state.leases.iter().find(|l| l.name == *name);
        upsert_single_view(
            host,
            ViewTarget { collection: "RaftLeaseView", key_field: "name", group_id, key: name, applied_index },
            item,
            |l, _| lease_fields(l),
            &mut cache.lease_doc_ids,
        );
    }
    for tid in &dirty.task_ids {
        let item = state.tasks.iter().find(|t| t.task_id == *tid);
        upsert_single_view(
            host,
            ViewTarget { collection: "RaftTaskView", key_field: "task_id", group_id, key: tid, applied_index },
            item,
            task_fields,
            &mut cache.task_doc_ids,
        );
    }
}

pub fn anchor_checkpoint<H>(
    host: &mut H,
    group_id: &str,
    parent_ids: &[String],
    term: u64,
    last_index: u64,
    voters: &[String],
    state: &CoordState,
) -> Result<(String, String), String>
where
    H: HostClient,
{
    let state_json = serde_json::to_string(state).map_err(|e| format!("encode state: {e}"))?;
    let state_sha256 = sha256_hex(state_json.as_bytes());
    let mut sorted_parents = parent_ids.to_vec();
    sorted_parents.sort();
    let mut sorted_voters = voters.to_vec();
    sorted_voters.sort();
    let preimage = format!(
        "{group_id}|{}|{term}|{last_index}|{}|{state_sha256}",
        sorted_parents.join(","),
        sorted_voters.join(","),
    );
    let checkpoint_id = format!("cp-{}", &sha256_hex(preimage.as_bytes())[..16]);

    let existing = host.doc_query(
        "RaftCheckpoint",
        &["_docID"],
        Some(json!({
            "group_id": { "_eq": group_id },
            "checkpoint_id": { "_eq": checkpoint_id }
        })),
        Some(1),
    )?;
    if existing.is_empty() {
        let mut fields = Map::new();
        fields.insert("group_id".into(), json!(group_id));
        fields.insert("checkpoint_id".into(), json!(checkpoint_id));
        fields.insert("parent_checkpoint_id".into(), json!(sorted_parents.join(",")));
        fields.insert("term".into(), json!(gql_i64(term)));
        fields.insert("last_index".into(), json!(gql_i64(last_index)));
        fields.insert(
            "voters_json".into(),
            json!(serde_json::to_string(&sorted_voters).unwrap_or_else(|_| "[]".into())),
        );
        fields.insert("state_sha256".into(), json!(state_sha256));
        fields.insert("state_json".into(), json!(state_json));
        host.doc_create("RaftCheckpoint", fields)?;
    }
    Ok((checkpoint_id, state_sha256))
}

/// Retains at most `max_keep` newest `RaftCheckpoint` docs for `group_id` (by `last_index`).
pub fn prune_old_checkpoints<H>(host: &mut H, group_id: &str, max_keep: usize)
where
    H: HostClient,
{
    let Ok(rows) = host.doc_query(
        "RaftCheckpoint",
        &["_docID", "last_index"],
        Some(json!({ "group_id": { "_eq": group_id } })),
        Some(256),
    ) else {
        return;
    };
    if rows.len() <= max_keep {
        return;
    }
    let mut ranked: Vec<(i64, String)> = rows
        .into_iter()
        .filter_map(|r| {
            let id = r.get("_docID").and_then(Value::as_str)?.to_owned();
            let idx = r.get("last_index").and_then(Value::as_i64).unwrap_or(0);
            Some((idx, id))
        })
        .collect();
    ranked.sort();
    let excess = ranked.len().saturating_sub(max_keep);
    for (_, doc_id) in ranked.into_iter().take(excess) {
        let _ = host.doc_delete("RaftCheckpoint", &doc_id);
    }
}

/// Prunes leftover terminal (`committed` / `error`) `RaftCommand` rows beyond `max_keep` on boot
/// and returns the retained terminal doc IDs so the actor's FIFO queue tracks them across restarts.
pub fn prune_terminal_commands<H>(host: &mut H, max_keep: usize) -> Vec<String>
where
    H: HostClient,
{
    let mut terminal_ids: Vec<String> = Vec::new();
    for status in ["committed", "error"] {
        if let Ok(rows) = host.doc_query(
            "RaftCommand",
            &["_docID"],
            Some(json!({ "status": { "_eq": status } })),
            Some(256),
        ) {
            for r in rows {
                if let Some(id) = r.get("_docID").and_then(Value::as_str) {
                    terminal_ids.push(id.to_owned());
                }
            }
        }
    }
    if terminal_ids.len() <= max_keep {
        return terminal_ids;
    }
    let excess = terminal_ids.len() - max_keep;
    for doc_id in terminal_ids.drain(0..excess) {
        let _ = host.doc_delete("RaftCommand", &doc_id);
    }
    terminal_ids
}

pub fn update_command_doc<H>(host: &mut H, doc_id: &str, status: &str, result: &Value)
where
    H: HostClient,
{
    let mut fields = Map::new();
    fields.insert("status".into(), json!(status));
    fields.insert("result_json".into(), json!(result.to_string()));
    let _ = host.doc_update("RaftCommand", doc_id, fields);
}
