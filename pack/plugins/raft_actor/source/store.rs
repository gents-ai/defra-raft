use std::collections::BTreeMap;

use defra_raft_core::{
    sha256_hex, ConfState, CoordState, GroupTuning, HardState, RaftEntry, Role, SnapshotData,
    TaskStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::host::{HostClient, KvWriteOp};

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

pub fn group_key(group_id: &str, suffix: &[u8]) -> Vec<u8> {
    let enc = format!("{:08x}:{group_id}", group_id.len());
    [b"g/".as_slice(), enc.as_bytes(), suffix].concat()
}

pub fn log_prefix(group_id: &str) -> Vec<u8> {
    group_key(group_id, b"/log/")
}

pub fn log_key(group_id: &str, index: u64) -> Vec<u8> {
    let mut key = log_prefix(group_id);
    key.extend_from_slice(format!("{index:020}").as_bytes());
    key
}

pub fn put_meta_op(meta: &GroupMeta) -> Result<KvWriteOp, String> {
    let val = serde_json::to_vec(meta).map_err(|e| format!("encode meta: {e}"))?;
    Ok(KvWriteOp::put(&group_key(&meta.group_id, b"/meta"), &val))
}

pub fn put_hard_state_op(group_id: &str, hs: &HardState) -> Result<KvWriteOp, String> {
    let val = serde_json::to_vec(hs).map_err(|e| format!("encode hard_state: {e}"))?;
    Ok(KvWriteOp::put(&group_key(group_id, b"/hs"), &val))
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
        let val = serde_json::to_vec(entry).map_err(|e| format!("encode entry: {e}"))?;
        ops.push(KvWriteOp::put(&log_key(group_id, entry.index), &val));
    }
    Ok(ops)
}

pub fn persist_snapshot_ops(
    group_id: &str,
    snapshot: &SnapshotData,
    clear_all_entries: bool,
) -> Result<Vec<KvWriteOp>, String> {
    let val = serde_json::to_vec(snapshot).map_err(|e| format!("encode snapshot: {e}"))?;
    let mut ops = vec![KvWriteOp::put(&group_key(group_id, b"/snap"), &val)];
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
    let pairs = host.kv_scan(b"g/", None)?;
    let mut metas: BTreeMap<String, GroupMeta> = BTreeMap::new();
    let mut hard_states: BTreeMap<String, HardState> = BTreeMap::new();
    let mut snapshots: BTreeMap<String, SnapshotData> = BTreeMap::new();
    let mut logs: BTreeMap<String, Vec<RaftEntry>> = BTreeMap::new();

    for (key, val) in pairs {
        let Some(rest) = key.strip_prefix(b"g/") else {
            continue;
        };
        let Some((gid, suffix)) = decode_group_prefix(rest) else {
            continue;
        };
        if suffix == b"/meta" {
            let meta: GroupMeta =
                serde_json::from_slice(&val).map_err(|e| format!("decode meta for {gid}: {e}"))?;
            metas.insert(gid.to_owned(), meta);
        } else if suffix == b"/hs" {
            let hs: HardState =
                serde_json::from_slice(&val).map_err(|e| format!("decode hs for {gid}: {e}"))?;
            hard_states.insert(gid.to_owned(), hs);
        } else if suffix == b"/snap" {
            let snap: SnapshotData =
                serde_json::from_slice(&val).map_err(|e| format!("decode snap for {gid}: {e}"))?;
            snapshots.insert(gid.to_owned(), snap);
        } else if suffix.starts_with(b"/log/") {
            let entry: RaftEntry = serde_json::from_slice(&val)
                .map_err(|e| format!("decode log entry for {gid}: {e}"))?;
            logs.entry(gid.to_owned()).or_default().push(entry);
        }
    }

    let mut groups = Vec::with_capacity(metas.len());
    for (gid, meta) in metas {
        let mut entries = logs.remove(&gid).unwrap_or_default();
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
) where
    H: HostClient,
{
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
    } else {
        fields.insert("group_id".into(), json!(group_id));
        let _ = host.doc_create(collection, fields);
    }
}

pub fn project_group_status<H>(host: &mut H, st: &GroupStatusSnapshot)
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
    upsert_group_singleton(host, "RaftGroupStatus", &st.group_id, fields);
}

pub fn project_group_config<H>(host: &mut H, group_id: &str, t: &GroupTuning)
where
    H: HostClient,
{
    let mut fields = Map::new();
    fields.insert("tick_ms".into(), json!(gql_i64(t.tick_ms)));
    fields.insert("election_timeout_min_ticks".into(), json!(gql_i64(t.election_timeout_min_ticks)));
    fields.insert("election_timeout_max_ticks".into(), json!(gql_i64(t.election_timeout_max_ticks)));
    fields.insert("heartbeat_interval_ticks".into(), json!(gql_i64(t.heartbeat_interval_ticks)));
    fields.insert("snapshot_threshold_entries".into(), json!(gql_i64(t.snapshot_threshold_entries)));
    fields.insert("max_entries_per_append".into(), json!(gql_i64(t.max_entries_per_append as u64)));
    fields.insert("max_append_bytes".into(), json!(gql_i64(t.max_append_bytes as u64)));
    fields.insert("snapshot_chunk_bytes".into(), json!(gql_i64(t.snapshot_chunk_bytes as u64)));
    upsert_group_singleton(host, "RaftGroupConfig", group_id, fields);
}

fn reconcile_view<H, T, FK, FF>(
    host: &mut H,
    collection: &str,
    key_field: &str,
    group_id: &str,
    items: &[T],
    key_of: FK,
    fields_of: FF,
) where
    H: HostClient,
    FK: Fn(&T) -> &str,
    FF: Fn(&T, bool) -> Map<String, Value>,
{
    let Ok(rows) = host.doc_query(
        collection,
        &["_docID", key_field],
        Some(json!({ "group_id": { "_eq": group_id } })),
        Some(256),
    ) else {
        return;
    };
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
        let ids = existing.remove(key).unwrap_or_default();
        if let Some(id) = ids.first() {
            let _ = host.doc_update(collection, id, fields_of(item, false));
            for dup in ids.iter().skip(1) {
                let _ = host.doc_delete(collection, dup);
            }
        } else {
            let mut fields = fields_of(item, true);
            fields.insert("group_id".into(), json!(group_id));
            fields.insert(key_field.into(), json!(key));
            let _ = host.doc_create(collection, fields);
        }
    }
    for stale in existing.into_values().flatten() {
        let _ = host.doc_delete(collection, &stale);
    }
}

pub fn project_coord_state<H>(host: &mut H, group_id: &str, state: &CoordState)
where
    H: HostClient,
{
    project_group_config(host, group_id, &state.tuning);

    reconcile_view(host, "RaftKvView", "key", group_id, &state.kv, |e| &e.key, |e, _| {
        let mut f = Map::new();
        f.insert("value".into(), json!(e.value));
        f.insert("version".into(), json!(gql_i64(e.version)));
        f
    });

    reconcile_view(
        host,
        "RaftLeaseView",
        "name",
        group_id,
        &state.leases,
        |l| &l.name,
        |l, _| {
            let mut f = Map::new();
            f.insert("holder_did".into(), json!(l.holder_did));
            f.insert("fencing_token".into(), json!(gql_i64(l.fencing_token)));
            f.insert("expires_at_tick".into(), json!(gql_i64(l.expires_at_tick)));
            f
        },
    );

    reconcile_view(
        host,
        "RaftTaskView",
        "task_id",
        group_id,
        &state.tasks,
        |t| &t.task_id,
        |t, is_create| {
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
        },
    );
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

pub fn update_command_doc<H>(host: &mut H, doc_id: &str, status: &str, result: &Value)
where
    H: HostClient,
{
    let mut fields = Map::new();
    fields.insert("status".into(), json!(status));
    fields.insert("result_json".into(), json!(result.to_string()));
    let _ = host.doc_update("RaftCommand", doc_id, fields);
}
