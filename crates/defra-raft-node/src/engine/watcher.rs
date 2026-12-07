use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use defra_raft_core::CoordCommand;
use serde_json::{json, Value};
use tracing::warn;

use crate::docs::{escape_gql, query_rows};

use super::MultiRaftHost;

const COMMAND_DOC_TIMEOUT: Duration = Duration::from_secs(15);

impl MultiRaftHost {
    /// Watch local non-`@branchable` `RaftCommand` documents in DefraDB so agents/packs/CLI
    /// writing a pending `RaftCommand` automatically drive consensus.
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
        *guard = Some(tokio::spawn(async move {
            if let Err(err) = host.process_pending_command_docs().await {
                warn!(%err, "failed initial scan of pending RaftCommand docs");
            }
            while let Some(_batch) = sub.recv().await {
                if let Err(err) = host.process_pending_command_docs().await {
                    warn!(%err, "failed processing pending RaftCommand docs");
                }
            }
        }));
        Ok(())
    }

    async fn run_command_doc(
        &self,
        group_id: &str,
        request_id: Option<String>,
        principal_str: &str,
        cmd_json: &str,
    ) -> Result<Value> {
        let parsed: Value = serde_json::from_str(cmd_json).context("invalid command_json")?;
        // Always pass Some(principal) from RaftCommand documents (empty string when unstamped)
        // so actor-bound commands cannot bypass principal checks via unstamped GraphQL inserts.
        let principal_did = Some(principal_str.to_owned());
        match parsed.get("op").and_then(Value::as_str) {
            Some("recovery_checkpoint") => {
                let cp = self.anchor_checkpoint(group_id).await?;
                Ok(json!({
                    "checkpoint_id": cp.checkpoint_id,
                    "parent_ids": cp.parent_ids,
                    "term": cp.term,
                    "last_index": cp.last_index,
                    "state_sha256": cp.state_sha256,
                }))
            }
            Some("group_tune") => {
                let (index, output) = self
                    .tune_group(group_id, request_id, principal_did, &parsed)
                    .await?;
                Ok(json!({ "index": index, "output": output }))
            }
            _ => {
                let mut cmd: CoordCommand =
                    serde_json::from_value(parsed).context("invalid command_json")?;
                if !principal_str.is_empty() {
                    if let Some(actor) = cmd.actor_did_mut().filter(|a| a.is_empty()) {
                        *actor = principal_str.to_owned();
                    }
                }
                let (index, output) = self
                    .propose_idempotent(group_id, request_id, principal_did, cmd)
                    .await?;
                Ok(json!({ "index": index, "output": output }))
            }
        }
    }

    async fn process_pending_command_docs(&self) -> Result<()> {
        let q = r#"query { RaftCommand(filter: { status: { _eq: "pending" } }) { _docID group_id request_id principal_did command_json } }"#;
        for row in query_rows(&self.node, "RaftCommand", q).await? {
            let (Some(doc_id), Some(group_id), Some(cmd_json)) = (
                row.get("_docID").and_then(Value::as_str),
                row.get("group_id").and_then(Value::as_str),
                row.get("command_json").and_then(Value::as_str),
            ) else {
                continue;
            };
            let request_id = row
                .get("request_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let principal = row
                .get("principal_did")
                .and_then(Value::as_str)
                .unwrap_or("");

            let (status, result_json) = match tokio::time::timeout(
                COMMAND_DOC_TIMEOUT,
                self.run_command_doc(group_id, request_id, principal, cmd_json),
            )
            .await
            {
                Ok(Ok(val)) => ("committed", val.to_string()),
                Ok(Err(err)) => ("error", json!({ "error": err.to_string() }).to_string()),
                Err(_) => (
                    "error",
                    json!({ "error": "command timed out; retry with same request_id" }).to_string(),
                ),
            };
            let m = format!(
                r#"mutation {{ update_RaftCommand(docID: "{doc_id}", input: {{ status: "{status}", result_json: "{}" }}) {{ _docID }} }}"#,
                escape_gql(&result_json),
            );
            let upd = self.node.execute(&m).await;
            if upd.has_errors() {
                warn!(doc_id, status, errors = ?upd.errors, "failed updating RaftCommand status");
            }
        }
        Ok(())
    }
}
