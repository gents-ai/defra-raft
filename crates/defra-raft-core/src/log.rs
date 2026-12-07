use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::decisions::{may_advance_commit, ConfChangeAction, LogOrder, MemberKind, Ord};

pub fn cmp_nat(a: u64, b: u64) -> Ord {
    match a.cmp(&b) {
        Ordering::Less => Ord::Lt,
        Ordering::Equal => Ord::Eq,
        Ordering::Greater => Ord::Gt,
    }
}

pub fn is_quorum(votes: usize, total: usize) -> bool {
    total > 0 && votes > total / 2
}

pub fn compare_log(cand_term: u64, cand_idx: u64, voter_term: u64, voter_idx: u64) -> LogOrder {
    match (cand_term, cand_idx).cmp(&(voter_term, voter_idx)) {
        Ordering::Less => LogOrder::Behind,
        Ordering::Equal => LogOrder::Equal,
        Ordering::Greater => LogOrder::Ahead,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub command: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LogState {
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    pub entries: Vec<LogEntry>,
}

impl LogState {
    pub fn term_at(&self, idx: u64) -> Option<u64> {
        if idx == 0 {
            Some(0)
        } else if idx == self.snapshot_index {
            Some(self.snapshot_term)
        } else if idx < self.snapshot_index {
            None
        } else {
            self.entries.iter().find(|e| e.index == idx).map(|e| e.term)
        }
    }

    pub fn prev_log_matches(&self, prev_index: u64, prev_term: u64) -> bool {
        if prev_index == 0 {
            prev_term == 0
        } else {
            self.term_at(prev_index) == Some(prev_term)
        }
    }

    pub fn apply_append(&self, incoming: &[LogEntry]) -> Self {
        let mut entries = self.entries.clone();
        for (pos, inc) in incoming.iter().enumerate() {
            if inc.index <= self.snapshot_index {
                continue;
            }
            if entries
                .iter()
                .find(|e| e.index == inc.index)
                .is_some_and(|e| e.term == inc.term)
            {
                continue;
            }
            entries.retain(|e| e.index < inc.index);
            entries.extend_from_slice(&incoming[pos..]);
            break;
        }
        Self {
            snapshot_index: self.snapshot_index,
            snapshot_term: self.snapshot_term,
            entries,
        }
    }

    pub fn install_snapshot(&self, snap_index: u64, snap_term: u64) -> Self {
        if snap_index <= self.snapshot_index {
            return self.clone();
        }
        let entries = match self.term_at(snap_index) {
            Some(t) if t == snap_term => self
                .entries
                .iter()
                .filter(|e| e.index > snap_index)
                .cloned()
                .collect(),
            _ => Vec::new(),
        };
        Self {
            snapshot_index: snap_index,
            snapshot_term: snap_term,
            entries,
        }
    }
}

pub fn compute_commit_index(
    current_term: u64,
    commit_index: u64,
    log: &LogState,
    voter_match_indices: &[u64],
) -> u64 {
    let total = voter_match_indices.len();
    let mut best = commit_index;
    for entry in &log.entries {
        if entry.index <= commit_index || entry.term != current_term {
            continue;
        }
        let count = voter_match_indices.iter().filter(|&&m| m >= entry.index).count();
        if may_advance_commit(true, is_quorum(count, total), entry.index > best) {
            best = entry.index;
        }
    }
    best
}

/// Lean owner: `RaftCore.computeNextIndexOnConflict`.
pub fn compute_next_index_on_conflict(
    log: &LogState,
    prev_match: u64,
    current_next: u64,
    conflict_term: Option<u64>,
    conflict_index: Option<u64>,
) -> u64 {
    let raw_next = match (conflict_term, conflict_index) {
        (Some(ct), Some(ci)) => log
            .entries
            .iter()
            .rev()
            .find(|e| e.term == ct)
            .map(|e| e.index.saturating_add(1))
            .unwrap_or_else(|| {
                if log.snapshot_index > 0 && log.snapshot_term == ct {
                    log.snapshot_index.saturating_add(1)
                } else {
                    ci.max(1)
                }
            }),
        (_, Some(ci)) => ci.max(1),
        (_, None) => current_next.saturating_sub(1).max(1),
    };
    raw_next.max(prev_match.saturating_add(1))
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ConfState {
    pub voters: Vec<String>,
    pub learners: Vec<String>,
}

impl ConfState {
    pub fn with_voters(voters: Vec<String>) -> Self {
        let mut dedup = Vec::new();
        for did in voters {
            if !dedup.contains(&did) {
                dedup.push(did);
            }
        }
        Self {
            voters: dedup,
            learners: Vec::new(),
        }
    }

    pub fn member_kind(&self, did: &str) -> MemberKind {
        if self.voters.iter().any(|v| v == did) {
            MemberKind::Voter
        } else if self.learners.iter().any(|l| l == did) {
            MemberKind::Learner
        } else {
            MemberKind::Absent
        }
    }

    pub fn is_sole_voter(&self, did: &str) -> bool {
        self.voters.iter().any(|v| v == did) && self.voters.iter().all(|v| v == did)
    }

    pub fn all_peers(&self) -> impl Iterator<Item = &str> {
        self.voters.iter().chain(self.learners.iter()).map(String::as_str)
    }

    pub fn apply_change(&self, action: ConfChangeAction, did: &str) -> Self {
        let mut next = self.clone();
        match action {
            ConfChangeAction::AddLearner if self.member_kind(did) == MemberKind::Absent => {
                next.learners.push(did.to_owned());
            }
            ConfChangeAction::PromoteVoter if self.member_kind(did) == MemberKind::Learner => {
                next.voters.push(did.to_owned());
                next.learners.retain(|l| l != did);
            }
            ConfChangeAction::RemoveMember => {
                let remaining: Vec<String> = self
                    .voters
                    .iter()
                    .filter(|v| v.as_str() != did)
                    .cloned()
                    .collect();
                if !remaining.is_empty() {
                    next.voters = remaining;
                    next.learners.retain(|l| l != did);
                }
            }
            _ => {}
        }
        next
    }
}
