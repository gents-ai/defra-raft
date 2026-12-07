use std::collections::BTreeMap;

use anyhow::{anyhow, bail, Result};
use defra_raft_core::{
    find_lca, inspect_checkpoints, reconcile_forked_state, CheckpointNode, ConfState, CoordState,
    HardState, LineageReport, ReconcileResult, SnapshotData, SnapshotMeta,
};
use serde::{Deserialize, Serialize};

use crate::docs::{
    anchor_checkpoint as anchor_checkpoint_doc, list_checkpoints, project_coord_state,
    StoredCheckpoint,
};
use crate::storage::GroupMeta;

use super::{GroupReq, MultiRaftHost};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryInspection {
    pub group_id: String,
    pub lineage: LineageReport,
    pub checkpoints: Vec<StoredCheckpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryReconcileReport {
    pub group_id: String,
    pub lineage: LineageReport,
    pub head_a_id: String,
    pub head_b_id: String,
    pub lca_id: Option<String>,
    pub new_term: u64,
    pub checkpoint: StoredCheckpoint,
    pub reconcile: ReconcileResult,
}

fn find_cp<'a>(checkpoints: &'a [StoredCheckpoint], id: &str) -> Result<&'a StoredCheckpoint> {
    checkpoints
        .iter()
        .find(|c| c.checkpoint_id == id)
        .ok_or_else(|| anyhow!("checkpoint {id:?} not found"))
}

impl MultiRaftHost {
    pub async fn anchor_checkpoint(&self, group_id: &str) -> Result<StoredCheckpoint> {
        self.call_group_res(group_id, |reply| GroupReq::AnchorCheckpoint { reply })
            .await
    }

    pub async fn import_checkpoints(&self, checkpoints: &[StoredCheckpoint]) -> Result<usize> {
        for cp in checkpoints {
            let _ = cp.parse_state()?;
            anchor_checkpoint_doc(&self.node, cp).await?;
        }
        Ok(checkpoints.len())
    }

    pub async fn inspect_recovery(&self, group_id: &str) -> Result<RecoveryInspection> {
        let checkpoints = list_checkpoints(&self.node, group_id).await?;
        let nodes: Vec<CheckpointNode> = checkpoints.iter().map(StoredCheckpoint::to_node).collect();
        let lineage = inspect_checkpoints(&nodes);
        Ok(RecoveryInspection {
            group_id: group_id.to_owned(),
            lineage,
            checkpoints,
        })
    }

    async fn boot_recovered_epoch(
        &self,
        group_id: &str,
        voters: Vec<(String, String)>,
        parent_ids: Vec<String>,
        new_term: u64,
        snap_index: u64,
        mut state: CoordState,
    ) -> Result<StoredCheckpoint> {
        self.stop_group_actor(group_id).await;
        state.last_applied_index = snap_index;
        let voter_dids: Vec<String> = voters.iter().map(|(d, _)| d.clone()).collect();
        let peer_addrs: BTreeMap<String, String> = voters.into_iter().collect();
        let conf = ConfState::with_voters(voter_dids.clone());
        let cp = StoredCheckpoint::build(
            group_id.to_owned(),
            parent_ids,
            new_term,
            snap_index,
            voter_dids,
            &state,
        )?;
        anchor_checkpoint_doc(&self.node, &cp).await?;

        let meta = GroupMeta {
            group_id: group_id.to_owned(),
            initial_conf: conf.clone(),
            peer_addrs,
            last_checkpoint_id: Some(cp.checkpoint_id.clone()),
        };
        let hard_state = HardState {
            current_term: new_term,
            voted_for: None,
        };
        let snapshot = SnapshotData {
            meta: SnapshotMeta { index: snap_index, term: new_term, conf },
            bytes: cp.state_json.as_bytes().to_vec(),
        };
        self.store
            .reset_group_for_recovery(meta.clone(), hard_state.clone(), snapshot.clone())
            .await?;
        let _ = project_coord_state(&self.node, group_id, &state).await;
        self.spawn_group_actor(meta, hard_state, Some(snapshot), Vec::new())
            .await?;
        Ok(cp)
    }

    pub async fn force_recover_group(
        &self,
        group_id: impl Into<String>,
        voters: Vec<(String, String)>,
        from_checkpoint_id: Option<String>,
    ) -> Result<StoredCheckpoint> {
        let group_id = group_id.into();
        if voters.is_empty() {
            bail!("force recovery requires at least one voter");
        }
        let _guard = self.create_lock.lock().await;
        let checkpoints = list_checkpoints(&self.node, &group_id).await?;

        let (parent_id, base_term, base_index, state) = if let Some(ref cid) = from_checkpoint_id {
            let cp = find_cp(&checkpoints, cid)?;
            (Some(cp.checkpoint_id.clone()), cp.term, cp.last_index, cp.parse_state()?)
        } else if let Ok(st) = self.status(&group_id).await {
            let cs = self.coord_state(&group_id, false).await?;
            let loaded_parent = self
                .store
                .load_group(&group_id)
                .await?
                .and_then(|l| l.meta.last_checkpoint_id);
            (loaded_parent, st.term, st.applied_index, cs)
        } else {
            bail!("force recovery requires an active local group or from_checkpoint_id");
        };

        self.boot_recovered_epoch(
            &group_id,
            voters,
            parent_id.into_iter().collect(),
            base_term.saturating_add(1),
            base_index.max(1),
            state,
        )
        .await
    }

    pub async fn reconcile_forked_recovery(
        &self,
        group_id: impl Into<String>,
        voters: Vec<(String, String)>,
        head_a_id: Option<String>,
        head_b_id: Option<String>,
    ) -> Result<RecoveryReconcileReport> {
        let group_id = group_id.into();
        if voters.is_empty() {
            bail!("reconciled recovery requires at least one voter");
        }
        let _guard = self.create_lock.lock().await;
        let checkpoints = list_checkpoints(&self.node, &group_id).await?;
        let nodes: Vec<CheckpointNode> = checkpoints.iter().map(StoredCheckpoint::to_node).collect();
        let lineage = inspect_checkpoints(&nodes);

        let (ha_id, hb_id) = match (head_a_id, head_b_id) {
            (Some(a), Some(b)) => (a, b),
            _ => {
                if lineage.head_ids.len() < 2 {
                    bail!(
                        "expected at least 2 forked checkpoint heads for group {group_id:?}, found {:?}",
                        lineage.head_ids
                    );
                }
                (lineage.head_ids[0].clone(), lineage.head_ids[1].clone())
            }
        };

        let (cp_a, cp_b) = (find_cp(&checkpoints, &ha_id)?, find_cp(&checkpoints, &hb_id)?);
        let lca_id = find_lca(&nodes, &ha_id, &hb_id);
        let lca_state = match lca_id.as_deref() {
            Some(lid) => checkpoints
                .iter()
                .find(|c| c.checkpoint_id == lid)
                .map(StoredCheckpoint::parse_state)
                .transpose()?,
            None => None,
        };
        let reconcile = reconcile_forked_state(lca_state.as_ref(), &cp_a.parse_state()?, &cp_b.parse_state()?);
        let new_term = cp_a.term.max(cp_b.term).saturating_add(1);
        let snap_index = cp_a.last_index.max(cp_b.last_index).max(1);

        let checkpoint = self
            .boot_recovered_epoch(
                &group_id,
                voters,
                vec![ha_id.clone(), hb_id.clone()],
                new_term,
                snap_index,
                reconcile.merged.clone(),
            )
            .await?;

        Ok(RecoveryReconcileReport {
            group_id,
            lineage,
            head_a_id: ha_id,
            head_b_id: hb_id,
            lca_id,
            new_term,
            checkpoint,
            reconcile,
        })
    }
}
