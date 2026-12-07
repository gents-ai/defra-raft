//! Pure deterministic DAG-anchored checkpoint inspection and fence-safe
//! recovery branch reconciliation.
//!
//! Formally owned by `proofs/lean/DefraRaft/Recovery/Checkpoints.lean` and
//! verified 1:1 via `crates/defra-raft-conformance`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::state_machine::{CoordState, KvEntry, TaskEntry, TaskStatus};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointNode {
    pub checkpoint_id: String,
    pub parent_ids: Vec<String>,
    pub term: u64,
    pub last_index: u64,
    pub state_sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LineageKind {
    Empty,
    Linear,
    Forked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineageReport {
    pub kind: LineageKind,
    pub head_ids: Vec<String>,
    pub lca_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvConflict {
    pub key: String,
    pub value_a: String,
    pub version_a: u64,
    pub value_b: String,
    pub version_b: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskConflict {
    pub task_id: String,
    pub status_a: TaskStatus,
    pub result_a: String,
    pub status_b: TaskStatus,
    pub result_b: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileResult {
    pub merged: CoordState,
    pub kv_conflicts: Vec<KvConflict>,
    pub task_conflicts: Vec<TaskConflict>,
    pub invalidated_lease_count: usize,
}

fn find_checkpoint<'a>(nodes: &'a [CheckpointNode], id: &str) -> Option<&'a CheckpointNode> {
    nodes.iter().find(|n| n.checkpoint_id == id)
}

pub fn ancestors(nodes: &[CheckpointNode], start_id: &str) -> Vec<String> {
    let mut fuel = nodes.len() * 4 + 4;
    let mut queue = VecDeque::new();
    queue.push_back(start_id.to_owned());
    let mut visited = BTreeSet::new();
    let mut out = Vec::new();
    while fuel > 0 {
        let Some(cur) = queue.pop_front() else {
            break;
        };
        fuel -= 1;
        if !visited.insert(cur.clone()) {
            continue;
        }
        out.push(cur.clone());
        if let Some(node) = find_checkpoint(nodes, &cur) {
            for p in &node.parent_ids {
                queue.push_back(p.clone());
            }
        }
    }
    out
}

pub fn find_lca(nodes: &[CheckpointNode], head_a: &str, head_b: &str) -> Option<String> {
    let anc_b: BTreeSet<String> = ancestors(nodes, head_b).into_iter().collect();
    ancestors(nodes, head_a)
        .into_iter()
        .find(|id| anc_b.contains(id))
}

pub fn dag_head_ids(nodes: &[CheckpointNode]) -> Vec<String> {
    let all_ids: BTreeSet<String> = nodes.iter().map(|n| n.checkpoint_id.clone()).collect();
    let referenced_parents: BTreeSet<String> = nodes
        .iter()
        .flat_map(|n| n.parent_ids.iter().cloned())
        .collect();
    all_ids
        .into_iter()
        .filter(|id| !referenced_parents.contains(id))
        .collect()
}

/// Inspect observed checkpoints from DefraDB's Merkle-DAG and classify whether
/// surviving state has a single dominant head (`Linear`) or divergent recovery
/// branches (`Forked`, with exact lowest common ancestor `lca_id`).
pub fn inspect_checkpoints(nodes: &[CheckpointNode]) -> LineageReport {
    let heads = dag_head_ids(nodes);
    match heads.as_slice() {
        [] => {
            if nodes.is_empty() {
                LineageReport {
                    kind: LineageKind::Empty,
                    head_ids: Vec::new(),
                    lca_id: None,
                }
            } else {
                let all_ids: BTreeSet<String> =
                    nodes.iter().map(|n| n.checkpoint_id.clone()).collect();
                LineageReport {
                    kind: LineageKind::Forked,
                    head_ids: all_ids.into_iter().collect(),
                    lca_id: None,
                }
            }
        }
        [head] => LineageReport {
            kind: LineageKind::Linear,
            head_ids: vec![head.clone()],
            lca_id: None,
        },
        [h1, h2, ..] => LineageReport {
            kind: LineageKind::Forked,
            head_ids: heads.clone(),
            lca_id: find_lca(nodes, h1, h2),
        },
    }
}

fn is_terminal_task(status: TaskStatus) -> bool {
    matches!(status, TaskStatus::Completed | TaskStatus::Failed)
}

fn requeue_task(t: &TaskEntry, attempts: u64) -> TaskEntry {
    TaskEntry {
        task_id: t.task_id.clone(),
        queue: t.queue.clone(),
        payload: t.payload.clone(),
        status: TaskStatus::Pending,
        holder_did: None,
        fencing_token: 0,
        lease_expires_at_tick: 0,
        attempts,
        result: String::new(),
    }
}

fn reconcile_kv_key(
    lca_kv: &BTreeMap<&str, &KvEntry>,
    a_kv: &BTreeMap<&str, &KvEntry>,
    b_kv: &BTreeMap<&str, &KvEntry>,
    k: &str,
) -> (Option<KvEntry>, Option<KvConflict>) {
    let o_l = lca_kv.get(k).copied();
    let o_a = a_kv.get(k).copied();
    let o_b = b_kv.get(k).copied();
    if o_a == o_b {
        return (o_a.cloned(), None);
    }
    if o_l.is_some() {
        if o_a == o_l {
            return (o_b.cloned(), None);
        }
        if o_b == o_l {
            return (o_a.cloned(), None);
        }
        match (o_a, o_b) {
            (Some(ea), Some(eb)) => {
                let chosen_val = if eb.version > ea.version {
                    eb.value.clone()
                } else {
                    ea.value.clone()
                };
                let bumped = ea.version.max(eb.version).saturating_add(1);
                (
                    Some(KvEntry {
                        key: k.to_owned(),
                        value: chosen_val,
                        version: bumped,
                    }),
                    Some(KvConflict {
                        key: k.to_owned(),
                        value_a: ea.value.clone(),
                        version_a: ea.version,
                        value_b: eb.value.clone(),
                        version_b: eb.version,
                    }),
                )
            }
            (Some(ea), None) => (
                Some(KvEntry {
                    key: ea.key.clone(),
                    value: ea.value.clone(),
                    version: ea.version.saturating_add(1),
                }),
                Some(KvConflict {
                    key: k.to_owned(),
                    value_a: ea.value.clone(),
                    version_a: ea.version,
                    value_b: String::new(),
                    version_b: 0,
                }),
            ),
            (None, Some(eb)) => (
                Some(KvEntry {
                    key: eb.key.clone(),
                    value: eb.value.clone(),
                    version: eb.version.saturating_add(1),
                }),
                Some(KvConflict {
                    key: k.to_owned(),
                    value_a: String::new(),
                    version_a: 0,
                    value_b: eb.value.clone(),
                    version_b: eb.version,
                }),
            ),
            (None, None) => (None, None),
        }
    } else {
        match (o_a, o_b) {
            (Some(ea), None) => (Some(ea.clone()), None),
            (None, Some(eb)) => (Some(eb.clone()), None),
            (Some(ea), Some(eb)) => {
                if ea.value == eb.value {
                    (
                        Some(KvEntry {
                            key: k.to_owned(),
                            value: ea.value.clone(),
                            version: ea.version.max(eb.version),
                        }),
                        None,
                    )
                } else {
                    let chosen_val = if eb.version > ea.version {
                        eb.value.clone()
                    } else {
                        ea.value.clone()
                    };
                    let bumped = ea.version.max(eb.version).saturating_add(1);
                    (
                        Some(KvEntry {
                            key: k.to_owned(),
                            value: chosen_val,
                            version: bumped,
                        }),
                        Some(KvConflict {
                            key: k.to_owned(),
                            value_a: ea.value.clone(),
                            version_a: ea.version,
                            value_b: eb.value.clone(),
                            version_b: eb.version,
                        }),
                    )
                }
            }
            (None, None) => (None, None),
        }
    }
}

fn reconcile_task_pair(
    o_a: Option<&TaskEntry>,
    o_b: Option<&TaskEntry>,
) -> (Option<TaskEntry>, Option<TaskConflict>) {
    match (o_a, o_b) {
        (None, None) => (None, None),
        (Some(ta), None) => {
            if is_terminal_task(ta.status) {
                (Some(ta.clone()), None)
            } else {
                (Some(requeue_task(ta, ta.attempts)), None)
            }
        }
        (None, Some(tb)) => {
            if is_terminal_task(tb.status) {
                (Some(tb.clone()), None)
            } else {
                (Some(requeue_task(tb, tb.attempts)), None)
            }
        }
        (Some(ta), Some(tb)) => {
            let max_att = ta.attempts.max(tb.attempts);
            match (is_terminal_task(ta.status), is_terminal_task(tb.status)) {
                (true, true) => {
                    let mut merged = ta.clone();
                    merged.attempts = max_att;
                    if ta.status == tb.status && ta.result == tb.result {
                        (Some(merged), None)
                    } else {
                        (
                            Some(merged),
                            Some(TaskConflict {
                                task_id: ta.task_id.clone(),
                                status_a: ta.status,
                                result_a: ta.result.clone(),
                                status_b: tb.status,
                                result_b: tb.result.clone(),
                            }),
                        )
                    }
                }
                (true, false) => {
                    let mut merged = ta.clone();
                    merged.attempts = max_att;
                    (Some(merged), None)
                }
                (false, true) => {
                    let mut merged = tb.clone();
                    merged.attempts = max_att;
                    (Some(merged), None)
                }
                (false, false) => (Some(requeue_task(ta, max_att)), None),
            }
        }
    }
}

/// Deterministically merge two forked recovery branches (with optional lowest
/// common ancestor `lca`), strictly raising the fencing token floor above both
/// branches, invalidating all pre-fork exclusive leases, requeuing active
/// claims, preserving every task from both sides, and surfacing true
/// divergences explicitly.
pub fn reconcile_forked_state(
    lca: Option<&CoordState>,
    branch_a: &CoordState,
    branch_b: &CoordState,
) -> ReconcileResult {
    let lca_kv: BTreeMap<&str, &KvEntry> = lca
        .map(|s| s.kv.iter().map(|e| (e.key.as_str(), e)).collect())
        .unwrap_or_default();
    let a_kv: BTreeMap<&str, &KvEntry> = branch_a.kv.iter().map(|e| (e.key.as_str(), e)).collect();
    let b_kv: BTreeMap<&str, &KvEntry> = branch_b.kv.iter().map(|e| (e.key.as_str(), e)).collect();

    let all_keys: BTreeSet<&str> = a_kv.keys().chain(b_kv.keys()).copied().collect();
    let mut merged_kv = Vec::new();
    let mut kv_conflicts = Vec::new();
    for k in all_keys {
        let (entry, conflict) = reconcile_kv_key(&lca_kv, &a_kv, &b_kv, k);
        if let Some(e) = entry {
            merged_kv.push(e);
        }
        if let Some(c) = conflict {
            kv_conflicts.push(c);
        }
    }

    let a_tasks: BTreeMap<&str, &TaskEntry> = branch_a
        .tasks
        .iter()
        .map(|t| (t.task_id.as_str(), t))
        .collect();
    let b_tasks: BTreeMap<&str, &TaskEntry> = branch_b
        .tasks
        .iter()
        .map(|t| (t.task_id.as_str(), t))
        .collect();
    let all_tids: BTreeSet<&str> = a_tasks.keys().chain(b_tasks.keys()).copied().collect();
    let mut merged_tasks = Vec::new();
    let mut task_conflicts = Vec::new();
    for tid in all_tids {
        let (task, conflict) = reconcile_task_pair(a_tasks.get(tid).copied(), b_tasks.get(tid).copied());
        if let Some(t) = task {
            merged_tasks.push(t);
        }
        if let Some(c) = conflict {
            task_conflicts.push(c);
        }
    }

    let invalidated_lease_names: BTreeSet<&str> = branch_a
        .leases
        .iter()
        .chain(branch_b.leases.iter())
        .map(|l| l.name.as_str())
        .collect();

    let merged = CoordState {
        last_applied_index: 0,
        clock_tick: branch_a.clock_tick.max(branch_b.clock_tick),
        max_fencing_token: branch_a
            .max_fencing_token
            .max(branch_b.max_fencing_token)
            .saturating_add(1),
        kv: merged_kv,
        leases: Vec::new(),
        barriers: Vec::new(),
        votes: Vec::new(),
        tasks: merged_tasks,
        dedup: Vec::new(),
    };

    ReconcileResult {
        merged,
        kv_conflicts,
        task_conflicts,
        invalidated_lease_count: invalidated_lease_names.len(),
    }
}
