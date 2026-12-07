//! Local, non-`@branchable` DefraDB schemas projecting Raft cluster status,
//! committed KV/Lease views, and document-driven command intake.
//!
//! Zero `@branchable` collections are used: Raft owns replication and log compaction.

use anyhow::{bail, Context, Result};
use defra_raft_core::{sha256_hex, CheckpointNode, CoordState, Role, TaskStatus};
use serde::{Deserialize, Serialize};

use crate::engine::GroupStatus;

pub const RAFT_SCHEMA_SDL: &str = r#"
type RaftGroupStatus {
  group_id: String
  self_did: String
  role: String
  term: Int
  leader_did: String
  commit_index: Int
  applied_index: Int
  voters_json: String
  learners_json: String
}

type RaftKvView {
  group_id: String
  key: String
  value: String
  version: Int
}

type RaftLeaseView {
  group_id: String
  name: String
  holder_did: String
  fencing_token: Int
  expires_at_tick: Int
}

type RaftTaskView {
  group_id: String
  task_id: String
  queue: String
  payload: String
  status: String
  holder_did: String
  fencing_token: Int
  lease_expires_at_tick: Int
  attempts: Int
  result: String
}

type RaftCommand {
  group_id: String
  request_id: String
  principal_did: String
  command_json: String
  status: String
  result_json: String
}

type RaftCheckpoint {
  group_id: String
  checkpoint_id: String
  parent_checkpoint_id: String
  term: Int
  last_index: Int
  voters_json: String
  state_sha256: String
  state_json: String
}
"#;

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

const SCHEMA_PARTS: &[(&str, &str)] = &[
    (
        "RaftGroupStatus",
        r#"
type RaftGroupStatus {
  group_id: String
  self_did: String
  role: String
  term: Int
  leader_did: String
  commit_index: Int
  applied_index: Int
  voters_json: String
  learners_json: String
}
"#,
    ),
    (
        "RaftKvView",
        r#"
type RaftKvView {
  group_id: String
  key: String
  value: String
  version: Int
}
"#,
    ),
    (
        "RaftLeaseView",
        r#"
type RaftLeaseView {
  group_id: String
  name: String
  holder_did: String
  fencing_token: Int
  expires_at_tick: Int
}
"#,
    ),
    (
        "RaftTaskView",
        r#"
type RaftTaskView {
  group_id: String
  task_id: String
  queue: String
  payload: String
  status: String
  holder_did: String
  fencing_token: Int
  lease_expires_at_tick: Int
  attempts: Int
  result: String
}
"#,
    ),
    (
        "RaftCommand",
        r#"
type RaftCommand {
  group_id: String
  request_id: String
  principal_did: String
  command_json: String
  status: String
  result_json: String
}
"#,
    ),
    (
        "RaftCheckpoint",
        r#"
type RaftCheckpoint {
  group_id: String
  checkpoint_id: String
  parent_checkpoint_id: String
  term: Int
  last_index: Int
  voters_json: String
  state_sha256: String
  state_json: String
}
"#,
    ),
];

pub async fn ensure_raft_schemas(node: &defra_node::Node) -> Result<()> {
    for &(name, sdl) in SCHEMA_PARTS {
        if node.get_collection(name)?.is_none() {
            node.add_collection(sdl).await?;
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

/// Upsert local non-`@branchable` `RaftGroupStatus` document in DefraDB so
/// agents, packs, and GraphQL clients observe live Raft status natively.
pub async fn project_group_status(node: &defra_node::Node, status: &GroupStatus) -> Result<()> {
    let gid = escape_gql(&status.group_id);
    let query = format!(
        r#"query {{ RaftGroupStatus(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID }} }}"#
    );
    let resp = node.execute(&query).await;
    if resp.has_errors() {
        bail!("query RaftGroupStatus failed: {:?}", resp.errors);
    }
    let existing_id = resp
        .data
        .as_ref()
        .and_then(|d| d.get("RaftGroupStatus"))
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|row| row.get("_docID"))
        .and_then(|v| v.as_str())
        .map(str::to_owned);

    let voters_json = escape_gql(&serde_json::to_string(&status.voters)?);
    let learners_json = escape_gql(&serde_json::to_string(&status.learners)?);
    let leader_did = escape_gql(status.leader_did.as_deref().unwrap_or(""));
    let self_did = escape_gql(&status.self_did);
    let role = role_str(status.role);

    let mutation = match existing_id {
        Some(doc_id) => format!(
            r#"mutation {{ update_RaftGroupStatus(docID: "{doc_id}", input: {{
                self_did: "{self_did}",
                role: "{role}",
                term: {term},
                leader_did: "{leader_did}",
                commit_index: {commit},
                applied_index: {applied},
                voters_json: "{voters_json}",
                learners_json: "{learners_json}"
            }}) {{ _docID }} }}"#,
            term = status.term,
            commit = status.commit_index,
            applied = status.applied_index,
        ),
        None => format!(
            r#"mutation {{ create_RaftGroupStatus(input: {{
                group_id: "{gid}",
                self_did: "{self_did}",
                role: "{role}",
                term: {term},
                leader_did: "{leader_did}",
                commit_index: {commit},
                applied_index: {applied},
                voters_json: "{voters_json}",
                learners_json: "{learners_json}"
            }}) {{ _docID }} }}"#,
            term = status.term,
            commit = status.commit_index,
            applied = status.applied_index,
        ),
    };
    let res = node.execute(&mutation).await;
    if res.has_errors() {
        bail!("project RaftGroupStatus failed: {:?}", res.errors);
    }
    Ok(())
}

/// Reconcile committed KV & Lease state into local non-`@branchable` DefraDB views,
/// including deleting removed keys and released leases so stale rows never linger.
pub async fn project_coord_state(
    node: &defra_node::Node,
    group_id: &str,
    state: &CoordState,
) -> Result<()> {
    let gid = escape_gql(group_id);

    // Reconcile KV rows (upsert present keys, delete removed or duplicate keys).
    let q_kv = format!(
        r#"query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID key }} }}"#
    );
    let resp_kv = node.execute(&q_kv).await;
    if !resp_kv.has_errors() {
        let mut existing_kv: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        if let Some(rows) = resp_kv
            .data
            .as_ref()
            .and_then(|d| d.get("RaftKvView"))
            .and_then(|x| x.as_array())
        {
            for row in rows {
                if let (Some(id), Some(k)) = (
                    row.get("_docID").and_then(|v| v.as_str()),
                    row.get("key").and_then(|v| v.as_str()),
                ) {
                    existing_kv.entry(k.to_owned()).or_default().push(id.to_owned());
                }
            }
        }
        for entry in &state.kv {
            let k = escape_gql(&entry.key);
            let v = escape_gql(&entry.value);
            let ids = existing_kv.remove(&entry.key).unwrap_or_default();
            let primary = ids.first().cloned();
            let m = match primary {
                Some(id) => format!(
                    r#"mutation {{ update_RaftKvView(docID: "{id}", input: {{ value: "{v}", version: {ver} }}) {{ _docID }} }}"#,
                    ver = entry.version.min(i64::MAX as u64)
                ),
                None => format!(
                    r#"mutation {{ create_RaftKvView(input: {{ group_id: "{gid}", key: "{k}", value: "{v}", version: {ver} }}) {{ _docID }} }}"#,
                    ver = entry.version.min(i64::MAX as u64)
                ),
            };
            let _ = node.execute(&m).await;
            for dup_id in ids.into_iter().skip(1) {
                let m = format!(r#"mutation {{ delete_RaftKvView(docID: "{dup_id}") {{ _docID }} }}"#);
                let _ = node.execute(&m).await;
            }
        }
        for stale_ids in existing_kv.into_values() {
            for stale_id in stale_ids {
                let m = format!(r#"mutation {{ delete_RaftKvView(docID: "{stale_id}") {{ _docID }} }}"#);
                let _ = node.execute(&m).await;
            }
        }
    }

    // Reconcile Lease rows (upsert active leases, delete released or duplicate leases).
    let q_lease = format!(
        r#"query {{ RaftLeaseView(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID name }} }}"#
    );
    let resp_lease = node.execute(&q_lease).await;
    if !resp_lease.has_errors() {
        let mut existing_leases: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        if let Some(rows) = resp_lease
            .data
            .as_ref()
            .and_then(|d| d.get("RaftLeaseView"))
            .and_then(|x| x.as_array())
        {
            for row in rows {
                if let (Some(id), Some(n)) = (
                    row.get("_docID").and_then(|v| v.as_str()),
                    row.get("name").and_then(|v| v.as_str()),
                ) {
                    existing_leases.entry(n.to_owned()).or_default().push(id.to_owned());
                }
            }
        }
        for lease in &state.leases {
            let n = escape_gql(&lease.name);
            let holder = escape_gql(&lease.holder_did);
            let ids = existing_leases.remove(&lease.name).unwrap_or_default();
            let primary = ids.first().cloned();
            let m = match primary {
                Some(id) => format!(
                    r#"mutation {{ update_RaftLeaseView(docID: "{id}", input: {{ holder_did: "{holder}", fencing_token: {tok}, expires_at_tick: {exp} }}) {{ _docID }} }}"#,
                    tok = lease.fencing_token.min(i64::MAX as u64),
                    exp = lease.expires_at_tick.min(i64::MAX as u64),
                ),
                None => format!(
                    r#"mutation {{ create_RaftLeaseView(input: {{ group_id: "{gid}", name: "{n}", holder_did: "{holder}", fencing_token: {tok}, expires_at_tick: {exp} }}) {{ _docID }} }}"#,
                    tok = lease.fencing_token.min(i64::MAX as u64),
                    exp = lease.expires_at_tick.min(i64::MAX as u64),
                ),
            };
            let _ = node.execute(&m).await;
            for dup_id in ids.into_iter().skip(1) {
                let m = format!(r#"mutation {{ delete_RaftLeaseView(docID: "{dup_id}") {{ _docID }} }}"#);
                let _ = node.execute(&m).await;
            }
        }
        for stale_ids in existing_leases.into_values() {
            for stale_id in stale_ids {
                let m = format!(r#"mutation {{ delete_RaftLeaseView(docID: "{stale_id}") {{ _docID }} }}"#);
                let _ = node.execute(&m).await;
            }
        }
    }

    // Reconcile Durable Task Queue rows (upsert tasks, delete removed or duplicate tasks).
    let q_tasks = format!(
        r#"query {{ RaftTaskView(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID task_id }} }}"#
    );
    let resp_tasks = node.execute(&q_tasks).await;
    if !resp_tasks.has_errors() {
        let mut existing_tasks: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        if let Some(rows) = resp_tasks
            .data
            .as_ref()
            .and_then(|d| d.get("RaftTaskView"))
            .and_then(|x| x.as_array())
        {
            for row in rows {
                if let (Some(id), Some(tid)) = (
                    row.get("_docID").and_then(|v| v.as_str()),
                    row.get("task_id").and_then(|v| v.as_str()),
                ) {
                    existing_tasks.entry(tid.to_owned()).or_default().push(id.to_owned());
                }
            }
        }
        for task in &state.tasks {
            let tid = escape_gql(&task.task_id);
            let queue = escape_gql(&task.queue);
            let payload = escape_gql(&task.payload);
            let status = task_status_str(task.status);
            let holder = escape_gql(task.holder_did.as_deref().unwrap_or(""));
            let result = escape_gql(&task.result);
            let ids = existing_tasks.remove(&task.task_id).unwrap_or_default();
            let primary = ids.first().cloned();
            let m = match primary {
                Some(id) => format!(
                    r#"mutation {{ update_RaftTaskView(docID: "{id}", input: {{ status: "{status}", holder_did: "{holder}", fencing_token: {tok}, lease_expires_at_tick: {exp}, attempts: {att}, result: "{result}" }}) {{ _docID }} }}"#,
                    tok = task.fencing_token.min(i64::MAX as u64),
                    exp = task.lease_expires_at_tick.min(i64::MAX as u64),
                    att = task.attempts.min(i64::MAX as u64),
                ),
                None => format!(
                    r#"mutation {{ create_RaftTaskView(input: {{ group_id: "{gid}", task_id: "{tid}", queue: "{queue}", payload: "{payload}", status: "{status}", holder_did: "{holder}", fencing_token: {tok}, lease_expires_at_tick: {exp}, attempts: {att}, result: "{result}" }}) {{ _docID }} }}"#,
                    tok = task.fencing_token.min(i64::MAX as u64),
                    exp = task.lease_expires_at_tick.min(i64::MAX as u64),
                    att = task.attempts.min(i64::MAX as u64),
                ),
            };
            let _ = node.execute(&m).await;
            for dup_id in ids.into_iter().skip(1) {
                let m = format!(r#"mutation {{ delete_RaftTaskView(docID: "{dup_id}") {{ _docID }} }}"#);
                let _ = node.execute(&m).await;
            }
        }
        for stale_ids in existing_tasks.into_values() {
            for stale_id in stale_ids {
                let m = format!(r#"mutation {{ delete_RaftTaskView(docID: "{stale_id}") {{ _docID }} }}"#);
                let _ = node.execute(&m).await;
            }
        }
    }
    Ok(())
}

/// Content-addressed Raft checkpoint anchored in DefraDB's Merkle-DAG.
/// Checkpoints are immutable causal vertices (`checkpoint_id -> parent_id`)
/// that expose exact fork lineage and lowest common ancestors across surviving
/// peers in the event of catastrophic quorum loss or accidental dual recovery.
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
    if !existing.has_errors() {
        let already = existing
            .data
            .as_ref()
            .and_then(|d| d.get("RaftCheckpoint"))
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty());
        if already {
            return Ok(());
        }
    }
    let parent = escape_gql(&cp.parent_ids.join(","));
    let voters_json = escape_gql(&serde_json::to_string(&cp.voters)?);
    let sha = escape_gql(&cp.state_sha256);
    let state_json = escape_gql(&cp.state_json);
    let m = format!(
        r#"mutation {{ create_RaftCheckpoint(input: {{
            group_id: "{gid}",
            checkpoint_id: "{cid}",
            parent_checkpoint_id: "{parent}",
            term: {term},
            last_index: {last_index},
            voters_json: "{voters_json}",
            state_sha256: "{sha}",
            state_json: "{state_json}"
        }}) {{ _docID }} }}"#,
        term = cp.term.min(i64::MAX as u64),
        last_index = cp.last_index.min(i64::MAX as u64),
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
    let mut by_id: std::collections::BTreeMap<String, StoredCheckpoint> =
        std::collections::BTreeMap::new();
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
            let parent_raw = row
                .get("parent_checkpoint_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let parent_ids: Vec<String> = parent_raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let term = row.get("term").and_then(|v| v.as_u64()).unwrap_or(0);
            let last_index = row.get("last_index").and_then(|v| v.as_u64()).unwrap_or(0);
            let voters: Vec<String> = row
                .get("voters_json")
                .and_then(|v| v.as_str())
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            let state_sha256 = row
                .get("state_sha256")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            let state_json = row
                .get("state_json")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            by_id.entry(cid.to_owned()).or_insert(StoredCheckpoint {
                checkpoint_id: cid.to_owned(),
                parent_ids,
                group_id: group_id.to_owned(),
                term,
                last_index,
                voters,
                state_sha256,
                state_json,
            });
        }
    }
    Ok(by_id.into_values().collect())
}
