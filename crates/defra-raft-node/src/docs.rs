//! Local, non-`@branchable` DefraDB schemas projecting Raft cluster status,
//! committed KV/Lease views, and document-driven command intake.
//!
//! Zero `@branchable` collections are used: Raft owns replication and log compaction.

use anyhow::{bail, Result};
use defra_raft_core::{CoordState, Role};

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

type RaftCommand {
  group_id: String
  request_id: String
  command_json: String
  status: String
  result_json: String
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
            c => out.push(c),
        }
    }
    out
}

pub async fn ensure_raft_schemas(node: &defra_node::Node) -> Result<()> {
    if node.get_collection("RaftGroupStatus")?.is_some() {
        return Ok(());
    }
    node.add_collection(RAFT_SCHEMA_SDL).await?;
    Ok(())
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

    // Reconcile KV rows (upsert present keys, delete removed keys).
    let q_kv = format!(
        r#"query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID key }} }}"#
    );
    let resp_kv = node.execute(&q_kv).await;
    if !resp_kv.has_errors() {
        let mut existing_kv: std::collections::BTreeMap<String, String> =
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
                    existing_kv.insert(k.to_owned(), id.to_owned());
                }
            }
        }
        for entry in &state.kv {
            let k = escape_gql(&entry.key);
            let v = escape_gql(&entry.value);
            let m = match existing_kv.remove(&entry.key) {
                Some(id) => format!(
                    r#"mutation {{ update_RaftKvView(docID: "{id}", input: {{ value: "{v}", version: {ver} }}) {{ _docID }} }}"#,
                    ver = entry.version
                ),
                None => format!(
                    r#"mutation {{ create_RaftKvView(input: {{ group_id: "{gid}", key: "{k}", value: "{v}", version: {ver} }}) {{ _docID }} }}"#,
                    ver = entry.version
                ),
            };
            let _ = node.execute(&m).await;
        }
        for (_, stale_id) in existing_kv {
            let m = format!(r#"mutation {{ delete_RaftKvView(docID: "{stale_id}") {{ _docID }} }}"#);
            let _ = node.execute(&m).await;
        }
    }

    // Reconcile Lease rows (upsert active leases, delete released leases).
    let q_lease = format!(
        r#"query {{ RaftLeaseView(filter: {{ group_id: {{ _eq: "{gid}" }} }}) {{ _docID name }} }}"#
    );
    let resp_lease = node.execute(&q_lease).await;
    if !resp_lease.has_errors() {
        let mut existing_leases: std::collections::BTreeMap<String, String> =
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
                    existing_leases.insert(n.to_owned(), id.to_owned());
                }
            }
        }
        for lease in &state.leases {
            let n = escape_gql(&lease.name);
            let holder = escape_gql(&lease.holder_did);
            let m = match existing_leases.remove(&lease.name) {
                Some(id) => format!(
                    r#"mutation {{ update_RaftLeaseView(docID: "{id}", input: {{ holder_did: "{holder}", fencing_token: {tok}, expires_at_tick: {exp} }}) {{ _docID }} }}"#,
                    tok = lease.fencing_token,
                    exp = lease.expires_at_tick,
                ),
                None => format!(
                    r#"mutation {{ create_RaftLeaseView(input: {{ group_id: "{gid}", name: "{n}", holder_did: "{holder}", fencing_token: {tok}, expires_at_tick: {exp} }}) {{ _docID }} }}"#,
                    tok = lease.fencing_token,
                    exp = lease.expires_at_tick,
                ),
            };
            let _ = node.execute(&m).await;
        }
        for (_, stale_id) in existing_leases {
            let m = format!(r#"mutation {{ delete_RaftLeaseView(docID: "{stale_id}") {{ _docID }} }}"#);
            let _ = node.execute(&m).await;
        }
    }
    Ok(())
}
