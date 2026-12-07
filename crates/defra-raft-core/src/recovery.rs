//! Pure, Lean-verified DAG checkpoint lineage analysis and fence-safe
//! quorum-loss fork reconciliation.
//!
//! Lean owner: `proofs/lean/DefraRaft/Recovery/Checkpoints.lean`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::state_machine::{
    validate_group_tuning, CoordState, GroupTuning, KvEntry, TaskEntry, TaskStatus,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointNode {
    pub checkpoint_id: String,
    #[serde(default)]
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

/// BFS ancestor walk starting from `id` (inclusive), matching Lean's `ancestors`.
pub fn ancestors(nodes: &[CheckpointNode], id: &str) -> Vec<String> {
    let by_id: BTreeMap<&str, &CheckpointNode> =
        nodes.iter().map(|n| (n.checkpoint_id.as_str(), n)).collect();
    let mut visited: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::new();
    let mut queue = VecDeque::from([id.to_owned()]);
    while let Some(cur) = queue.pop_front() {
        if !visited.insert(cur.clone()) {
            continue;
        }
        if let Some(node) = by_id.get(cur.as_str()) {
            for p in &node.parent_ids {
                queue.push_back(p.clone());
            }
        }
        out.push(cur);
    }
    out
}

pub fn find_lca(nodes: &[CheckpointNode], head_a: &str, head_b: &str) -> Option<String> {
    let anc_b: BTreeSet<String> = ancestors(nodes, head_b).into_iter().collect();
    ancestors(nodes, head_a).into_iter().find(|id| anc_b.contains(id))
}

pub fn dag_head_ids(nodes: &[CheckpointNode]) -> Vec<String> {
    let all_ids: BTreeSet<&str> = nodes.iter().map(|n| n.checkpoint_id.as_str()).collect();
    let referenced: BTreeSet<&str> = nodes
        .iter()
        .flat_map(|n| n.parent_ids.iter().map(String::as_str))
        .collect();
    all_ids
        .into_iter()
        .filter(|id| !referenced.contains(id))
        .map(str::to_owned)
        .collect()
}

/// Lean owner: `DefraRaft.Recovery.inspectCheckpoints`.
pub fn inspect_checkpoints(nodes: &[CheckpointNode]) -> LineageReport {
    let heads = dag_head_ids(nodes);
    match heads.as_slice() {
        [] if nodes.is_empty() => LineageReport {
            kind: LineageKind::Empty,
            head_ids: Vec::new(),
            lca_id: None,
        },
        [] => LineageReport {
            kind: LineageKind::Forked,
            head_ids: nodes
                .iter()
                .map(|n| n.checkpoint_id.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            lca_id: None,
        },
        [head] => LineageReport {
            kind: LineageKind::Linear,
            head_ids: vec![head.clone()],
            lca_id: None,
        },
        [h1, h2, ..] => LineageReport {
            kind: LineageKind::Forked,
            lca_id: find_lca(nodes, h1, h2),
            head_ids: heads,
        },
    }
}

fn is_terminal_task(s: TaskStatus) -> bool {
    matches!(s, TaskStatus::Completed | TaskStatus::Failed)
}

fn requeue_task(t: &TaskEntry, attempts: u64) -> TaskEntry {
    TaskEntry {
        status: TaskStatus::Pending,
        holder_did: None,
        fencing_token: 0,
        lease_expires_at_tick: 0,
        attempts,
        result: String::new(),
        ..t.clone()
    }
}

fn kv_conflict_both(k: &str, ea: &KvEntry, eb: &KvEntry) -> (Option<KvEntry>, Option<KvConflict>) {
    let chosen_val = if eb.version > ea.version { &eb.value } else { &ea.value };
    (
        Some(KvEntry {
            key: k.to_owned(),
            value: chosen_val.clone(),
            version: ea.version.max(eb.version).saturating_add(1),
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

fn kv_conflict_one(k: &str, e: &KvEntry, from_a: bool) -> (Option<KvEntry>, Option<KvConflict>) {
    let (va, vera, vb, verb) = if from_a {
        (e.value.clone(), e.version, String::new(), 0)
    } else {
        (String::new(), 0, e.value.clone(), e.version)
    };
    (
        Some(KvEntry {
            version: e.version.saturating_add(1),
            ..e.clone()
        }),
        Some(KvConflict {
            key: k.to_owned(),
            value_a: va,
            version_a: vera,
            value_b: vb,
            version_b: verb,
        }),
    )
}

fn reconcile_kv_key(
    lca_kv: &BTreeMap<&str, &KvEntry>,
    a_kv: &BTreeMap<&str, &KvEntry>,
    b_kv: &BTreeMap<&str, &KvEntry>,
    k: &str,
) -> (Option<KvEntry>, Option<KvConflict>) {
    let (o_l, o_a, o_b) = (lca_kv.get(k).copied(), a_kv.get(k).copied(), b_kv.get(k).copied());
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
        return match (o_a, o_b) {
            (Some(ea), Some(eb)) => kv_conflict_both(k, ea, eb),
            (Some(ea), None) => kv_conflict_one(k, ea, true),
            (None, Some(eb)) => kv_conflict_one(k, eb, false),
            (None, None) => (None, None),
        };
    }
    match (o_a, o_b) {
        (Some(e), None) | (None, Some(e)) => (Some(e.clone()), None),
        (Some(ea), Some(eb)) if ea.value == eb.value => (
            Some(KvEntry {
                key: k.to_owned(),
                value: ea.value.clone(),
                version: ea.version.max(eb.version),
            }),
            None,
        ),
        (Some(ea), Some(eb)) => kv_conflict_both(k, ea, eb),
        (None, None) => (None, None),
    }
}

fn reconcile_task_pair(
    o_a: Option<&TaskEntry>,
    o_b: Option<&TaskEntry>,
) -> (Option<TaskEntry>, Option<TaskConflict>) {
    match (o_a, o_b) {
        (None, None) => (None, None),
        (Some(t), None) | (None, Some(t)) => {
            let out = if is_terminal_task(t.status) { t.clone() } else { requeue_task(t, t.attempts) };
            (Some(out), None)
        }
        (Some(ta), Some(tb)) => {
            let max_att = ta.attempts.max(tb.attempts);
            match (is_terminal_task(ta.status), is_terminal_task(tb.status)) {
                (true, true) => {
                    let merged = TaskEntry { attempts: max_att, ..ta.clone() };
                    let conflict = (ta.status != tb.status || ta.result != tb.result).then(|| {
                        TaskConflict {
                            task_id: ta.task_id.clone(),
                            status_a: ta.status,
                            result_a: ta.result.clone(),
                            status_b: tb.status,
                            result_b: tb.result.clone(),
                        }
                    });
                    (Some(merged), conflict)
                }
                (true, false) => (Some(TaskEntry { attempts: max_att, ..ta.clone() }), None),
                (false, true) => (Some(TaskEntry { attempts: max_att, ..tb.clone() }), None),
                (false, false) => (Some(requeue_task(ta, max_att)), None),
            }
        }
    }
}

/// Lean owner: `DefraRaft.Recovery.reconcileForkedState`.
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

    let mut merged_kv = Vec::new();
    let mut kv_conflicts = Vec::new();
    for k in a_kv.keys().chain(b_kv.keys()).copied().collect::<BTreeSet<_>>() {
        let (entry, conflict) = reconcile_kv_key(&lca_kv, &a_kv, &b_kv, k);
        if let Some(e) = entry {
            merged_kv.push(e);
        }
        if let Some(c) = conflict {
            kv_conflicts.push(c);
        }
    }

    let a_tasks: BTreeMap<&str, &TaskEntry> =
        branch_a.tasks.iter().map(|t| (t.task_id.as_str(), t)).collect();
    let b_tasks: BTreeMap<&str, &TaskEntry> =
        branch_b.tasks.iter().map(|t| (t.task_id.as_str(), t)).collect();

    let mut merged_tasks = Vec::new();
    let mut task_conflicts = Vec::new();
    for tid in a_tasks.keys().chain(b_tasks.keys()).copied().collect::<BTreeSet<_>>() {
        let (task, conflict) = reconcile_task_pair(a_tasks.get(tid).copied(), b_tasks.get(tid).copied());
        if let Some(t) = task {
            merged_tasks.push(t);
        }
        if let Some(c) = conflict {
            task_conflicts.push(c);
        }
    }

    let invalidated_lease_count = branch_a
        .leases
        .iter()
        .chain(branch_b.leases.iter())
        .map(|l| l.name.as_str())
        .collect::<BTreeSet<_>>()
        .len();

    let chosen_tuning = match lca {
        Some(l) if branch_a.tuning != branch_b.tuning && branch_a.tuning == l.tuning => {
            &branch_b.tuning
        }
        _ => &branch_a.tuning,
    };
    let tuning = if validate_group_tuning(chosen_tuning) {
        chosen_tuning.clone()
    } else {
        GroupTuning::default()
    };

    let merged = CoordState {
        last_applied_index: 0,
        clock_tick: branch_a.clock_tick.max(branch_b.clock_tick),
        max_fencing_token: branch_a
            .max_fencing_token
            .max(branch_b.max_fencing_token)
            .saturating_add(1),
        tuning,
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
        invalidated_lease_count,
    }
}
