//! Local, non-`@branchable` DefraDB schemas projecting Raft cluster status,
//! replicated per-group tuning config, committed KV/Lease/Task views,
//! checkpoints, and document-driven command intake.
//!
//! Single-sourced directly from `pack/schemas/raft.graphql`. Zero `@branchable`
//! collections are used: Raft owns replication and log compaction.

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use defra_raft_core::{sha256_hex, CheckpointNode, CoordState, GroupTuning, Role, TaskStatus};
use serde::{Deserialize, Serialize};

use crate::engine::GroupStatus;

const PACK_SCHEMA_SDL: &str = include_str!("../../../pack/schemas/raft.graphql");

pub fn escape_gql(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(&mut out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

/// Split `pack/schemas/raft.graphql` into individual `(CollectionName, sdl)` blocks.
fn schema_blocks() -> Vec<(&'static str, String)> {
    let mut blocks = Vec::new();
    let mut cur_name: Option<&'static str> = None;
    let mut cur_sdl = String::new();
    for line in PACK_SCHEMA_SDL.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("type ") {
            if let Some(name) = cur_name.take() {
                blocks.push((name, std::mem::take(&mut cur_sdl)));
            }
            cur_name = rest.split_whitespace().next();
        }
        if cur_name.is_some() {
            cur_sdl.push_str(line);
            cur_sdl.push('\n');
        }
    }
    if let Some(name) = cur_name {
        blocks.push((name, cur_sdl));
    }
    blocks
}

pub async fn ensure_raft_schemas(node: &defra_node::Node) -> Result<()> {
    for (name, sdl) in schema_blocks() {
        if node.get_collection(name)?.is_none() {
            node.add_collection(&sdl).await?;
        }
    }
    Ok(())
}

fn task_status_str(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "pending",
        TaskStatus::Claimed => "claimed",
        TaskStatus::Completed => "completed",
        TaskStatus::Failed => "failed",
    }
}

fn role_str(role: Role) -> &'static str {
    match role {
        Role::Follower => "follower",
        Role::PreCandidate => "pre_candidate",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    }
}

async fn upsert_group_singleton(
    node: &defra_node::Node,
    collection: &str,
    group_id: &str,
    fields_body: &str,
) -> Result<()> {
    let gid = escape_gql(group_id);
    let q = format!(
        r#"query {{ {collection}(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID }} }}"#
    );
    let resp = node.execute(&q).await;
    if resp.has_errors() {
        bail!("query {collection} failed: {:?}", resp.errors);
    }
    let existing_id = resp
        .data
        .as_ref()
        .and_then(|d| d.get(collection))
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|row| row.get("_docID"))
        .and_then(|v| v.as_str());
    let mutation = match existing_id {
        Some(doc_id) => format!(
            r#"mutation {{ update_{collection}(docID: "{doc_id}", input: {{ {fields_body} }}) {{ _docID }} }}"#
        ),
        None => format!(
            r#"mutation {{ create_{collection}(input: {{ group_id: "{gid}", {fields_body} }}) {{ _docID }} }}"#
        ),
    };
    let res = node.execute(&mutation).await;
    if res.has_errors() {
        bail!("project {collection} failed: {:?}", res.errors);
    }
    Ok(())
}

/// Generic reconciler for per-group keyed view collections (`RaftKvView`, `RaftLeaseView`, `RaftTaskView`).
/// Upserts every desired item, deletes duplicate rows for the same key, and removes stale keys.
async fn reconcile_view_rows<T>(
    node: &defra_node::Node,
    (collection, key_field): (&str, &str),
    group_id: &str,
    items: &[T],
    key_of: impl Fn(&T) -> &str,
    update_fields: impl Fn(&T) -> String,
    create_fields: impl Fn(&T) -> String,
) {
    let gid = escape_gql(group_id);
    let q = format!(
        r#"query {{ {collection}(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID {key_field} }} }}"#
    );
    let resp = node.execute(&q).await;
    if resp.has_errors() {
        return;
    }
    let mut existing: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if let Some(rows) = resp
        .data
        .as_ref()
        .and_then(|d| d.get(collection))
        .and_then(|x| x.as_array())
    {
        for row in rows {
            if let (Some(id), Some(k)) = (
                row.get("_docID").and_then(|v| v.as_str()),
                row.get(key_field).and_then(|v| v.as_str()),
            ) {
                existing.entry(k.to_owned()).or_default().push(id.to_owned());
            }
        }
    }
    for item in items {
        let ids = existing.remove(key_of(item)).unwrap_or_default();
        let mutation = match ids.first() {
            Some(id) => format!(
                r#"mutation {{ update_{collection}(docID: "{id}", input: {{ {} }}) {{ _docID }} }}"#,
                update_fields(item)
            ),
            None => format!(
                r#"mutation {{ create_{collection}(input: {{ group_id: "{gid}", {} }}) {{ _docID }} }}"#,
                create_fields(item)
            ),
        };
        let _ = node.execute(&mutation).await;
        for dup_id in ids.into_iter().skip(1) {
            let m = format!(r#"mutation {{ delete_{collection}(docID: "{dup_id}") {{ _docID }} }}"#);
            let _ = node.execute(&m).await;
        }
    }
    for stale_ids in existing.into_values() {
        for stale_id in stale_ids {
            let m = format!(r#"mutation {{ delete_{collection}(docID: "{stale_id}") {{ _docID }} }}"#);
            let _ = node.execute(&m).await;
        }
    }
}

/// Upsert local non-`@branchable` `RaftGroupStatus` document in DefraDB so
/// agents, packs, and GraphQL clients observe live Raft status natively.
pub async fn project_group_status(node: &defra_node::Node, status: &GroupStatus) -> Result<()> {
    let body = format!(
        r#"self_did: "{}", role: "{}", term: {}, leader_did: "{}", commit_index: {}, applied_index: {}, voters_json: "{}", learners_json: "{}""#,
        escape_gql(&status.self_did),
        role_str(status.role),
        status.term,
        escape_gql(status.leader_did.as_deref().unwrap_or("")),
        status.commit_index,
        status.applied_index,
        escape_gql(&serde_json::to_string(&status.voters)?),
        escape_gql(&serde_json::to_string(&status.learners)?),
    );
    upsert_group_singleton(node, "RaftGroupStatus", &status.group_id, &body).await
}

/// Upsert local non-`@branchable` `RaftGroupConfig` document reflecting the group's
/// replicated `GroupTuning`.
pub async fn project_group_config(
    node: &defra_node::Node,
    group_id: &str,
    tuning: &GroupTuning,
) -> Result<()> {
    let body = format!(
        "tick_ms: {}, election_timeout_min_ticks: {}, election_timeout_max_ticks: {}, heartbeat_interval_ticks: {}, snapshot_threshold_entries: {}, max_entries_per_append: {}, max_append_bytes: {}, snapshot_chunk_bytes: {}",
        tuning.tick_ms.min(i64::MAX as u64),
        tuning.election_timeout_min_ticks.min(i64::MAX as u64),
        tuning.election_timeout_max_ticks.min(i64::MAX as u64),
        tuning.heartbeat_interval_ticks.min(i64::MAX as u64),
        tuning.snapshot_threshold_entries.min(i64::MAX as u64),
        tuning.max_entries_per_append.min(i64::MAX as u64),
        tuning.max_append_bytes.min(i64::MAX as u64),
        tuning.snapshot_chunk_bytes.min(i64::MAX as u64),
    );
    upsert_group_singleton(node, "RaftGroupConfig", group_id, &body).await
}

/// Reconcile committed tuning, KV, Lease, and Task state into local non-`@branchable`
/// DefraDB views, deleting removed keys/leases/tasks so stale rows never linger.
pub async fn project_coord_state(
    node: &defra_node::Node,
    group_id: &str,
    state: &CoordState,
) -> Result<()> {
    let _ = project_group_config(node, group_id, &state.tuning).await;

    reconcile_view_rows(
        node,
        ("RaftKvView", "key"),
        group_id,
        &state.kv,
        |e| &e.key,
        |e| {
            format!(
                r#"value: "{}", version: {}"#,
                escape_gql(&e.value),
                e.version.min(i64::MAX as u64)
            )
        },
        |e| {
            format!(
                r#"key: "{}", value: "{}", version: {}"#,
                escape_gql(&e.key),
                escape_gql(&e.value),
                e.version.min(i64::MAX as u64)
            )
        },
    )
    .await;

    reconcile_view_rows(
        node,
        ("RaftLeaseView", "name"),
        group_id,
        &state.leases,
        |l| &l.name,
        |l| {
            format!(
                r#"holder_did: "{}", fencing_token: {}, expires_at_tick: {}"#,
                escape_gql(&l.holder_did),
                l.fencing_token.min(i64::MAX as u64),
                l.expires_at_tick.min(i64::MAX as u64),
            )
        },
        |l| {
            format!(
                r#"name: "{}", holder_did: "{}", fencing_token: {}, expires_at_tick: {}"#,
                escape_gql(&l.name),
                escape_gql(&l.holder_did),
                l.fencing_token.min(i64::MAX as u64),
                l.expires_at_tick.min(i64::MAX as u64),
            )
        },
    )
    .await;

    reconcile_view_rows(
        node,
        ("RaftTaskView", "task_id"),
        group_id,
        &state.tasks,
        |t| &t.task_id,
        |t| {
            format!(
                r#"status: "{}", holder_did: "{}", fencing_token: {}, lease_expires_at_tick: {}, attempts: {}, result: "{}""#,
                task_status_str(t.status),
                escape_gql(t.holder_did.as_deref().unwrap_or("")),
                t.fencing_token.min(i64::MAX as u64),
                t.lease_expires_at_tick.min(i64::MAX as u64),
                t.attempts.min(i64::MAX as u64),
                escape_gql(&t.result),
            )
        },
        |t| {
            format!(
                r#"task_id: "{}", queue: "{}", payload: "{}", status: "{}", holder_did: "{}", fencing_token: {}, lease_expires_at_tick: {}, attempts: {}, result: "{}""#,
                escape_gql(&t.task_id),
                escape_gql(&t.queue),
                escape_gql(&t.payload),
                task_status_str(t.status),
                escape_gql(t.holder_did.as_deref().unwrap_or("")),
                t.fencing_token.min(i64::MAX as u64),
                t.lease_expires_at_tick.min(i64::MAX as u64),
                t.attempts.min(i64::MAX as u64),
                escape_gql(&t.result),
            )
        },
    )
    .await;

    Ok(())
}

/// Content-addressed Raft checkpoint anchored in DefraDB's Merkle-DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCheckpoint {
    pub checkpoint_id: String,
    pub parent_ids: Vec<String>,
    pub group_id: String,
    pub term: u64,
    pub last_index: u64,
    pub voters: Vec<String>,
    pub state_sha256: String,
    pub state_json: String,
}

impl StoredCheckpoint {
    pub fn build(
        group_id: String,
        parent_ids: Vec<String>,
        term: u64,
        last_index: u64,
        voters: Vec<String>,
        state: &CoordState,
    ) -> Result<Self> {
        let state_json = serde_json::to_string(state)?;
        let state_sha256 = sha256_hex(state_json.as_bytes());
        let checkpoint_id = compute_checkpoint_id(
            &group_id,
            &parent_ids,
            term,
            last_index,
            &voters,
            &state_sha256,
        );
        Ok(Self {
            checkpoint_id,
            parent_ids,
            group_id,
            term,
            last_index,
            voters,
            state_sha256,
            state_json,
        })
    }

    pub fn to_node(&self) -> CheckpointNode {
        CheckpointNode {
            checkpoint_id: self.checkpoint_id.clone(),
            parent_ids: self.parent_ids.clone(),
            term: self.term,
            last_index: self.last_index,
            state_sha256: self.state_sha256.clone(),
        }
    }

    pub fn parse_state(&self) -> Result<CoordState> {
        let actual = sha256_hex(self.state_json.as_bytes());
        if actual != self.state_sha256 {
            bail!(
                "checkpoint {} sha256 mismatch: expected {}, got {}",
                self.checkpoint_id,
                self.state_sha256,
                actual
            );
        }
        serde_json::from_str(&self.state_json)
            .with_context(|| format!("decode state_json for checkpoint {}", self.checkpoint_id))
    }
}

pub fn compute_checkpoint_id(
    group_id: &str,
    parent_ids: &[String],
    term: u64,
    last_index: u64,
    voters: &[String],
    state_sha256: &str,
) -> String {
    let mut sorted_parents = parent_ids.to_vec();
    sorted_parents.sort();
    let mut sorted_voters = voters.to_vec();
    sorted_voters.sort();
    let preimage = format!(
        "{}|{}|{}|{}|{}|{}",
        group_id,
        sorted_parents.join(","),
        term,
        last_index,
        sorted_voters.join(","),
        state_sha256
    );
    let digest = sha256_hex(preimage.as_bytes());
    format!("cp-{}", &digest[..16])
}

/// Idempotently anchor an immutable `RaftCheckpoint` document into DefraDB.
pub async fn anchor_checkpoint(node: &defra_node::Node, cp: &StoredCheckpoint) -> Result<()> {
    let gid = escape_gql(&cp.group_id);
    let cid = escape_gql(&cp.checkpoint_id);
    let q = format!(
        r#"query {{ RaftCheckpoint(filter: {{ group_id: {{ _eq: "{gid}" }}, checkpoint_id: {{ _eq: "{cid}" }} }}) {{ _docID }} }}"#
    );
    let existing = node.execute(&q).await;
    if !existing.has_errors()
        && existing
            .data
            .as_ref()
            .and_then(|d| d.get("RaftCheckpoint"))
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty())
    {
        return Ok(());
    }
    let m = format!(
        r#"mutation {{ create_RaftCheckpoint(input: {{ group_id: "{gid}", checkpoint_id: "{cid}", parent_checkpoint_id: "{}", term: {}, last_index: {}, voters_json: "{}", state_sha256: "{}", state_json: "{}" }}) {{ _docID }} }}"#,
        escape_gql(&cp.parent_ids.join(",")),
        cp.term.min(i64::MAX as u64),
        cp.last_index.min(i64::MAX as u64),
        escape_gql(&serde_json::to_string(&cp.voters)?),
        escape_gql(&cp.state_sha256),
        escape_gql(&cp.state_json),
    );
    let res = node.execute(&m).await;
    if res.has_errors() {
        bail!("anchor RaftCheckpoint failed: {:?}", res.errors);
    }
    Ok(())
}

/// Read all `RaftCheckpoint` documents for `group_id` from DefraDB (deduped by
/// `checkpoint_id` and sorted deterministically).
pub async fn list_checkpoints(
    node: &defra_node::Node,
    group_id: &str,
) -> Result<Vec<StoredCheckpoint>> {
    let gid = escape_gql(group_id);
    let q = format!(
        r#"query {{ RaftCheckpoint(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ checkpoint_id parent_checkpoint_id term last_index voters_json state_sha256 state_json }} }}"#
    );
    let res = node.execute(&q).await;
    if res.has_errors() {
        bail!("query RaftCheckpoint failed: {:?}", res.errors);
    }
    let mut by_id: BTreeMap<String, StoredCheckpoint> = BTreeMap::new();
    if let Some(rows) = res
        .data
        .as_ref()
        .and_then(|d| d.get("RaftCheckpoint"))
        .and_then(|v| v.as_array())
    {
        for row in rows {
            let Some(cid) = row.get("checkpoint_id").and_then(|v| v.as_str()) else {
                continue;
            };
            let parent_ids = row
                .get("parent_checkpoint_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let voters = row
                .get("voters_json")
                .and_then(|v| v.as_str())
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            by_id.entry(cid.to_owned()).or_insert(StoredCheckpoint {
                checkpoint_id: cid.to_owned(),
                parent_ids,
                group_id: group_id.to_owned(),
                term: row.get("term").and_then(|v| v.as_u64()).unwrap_or(0),
                last_index: row.get("last_index").and_then(|v| v.as_u64()).unwrap_or(0),
                voters,
                state_sha256: row
                    .get("state_sha256")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_owned(),
                state_json: row
                    .get("state_json")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_owned(),
            });
        }
    }
    Ok(by_id.into_values().collect())
}
