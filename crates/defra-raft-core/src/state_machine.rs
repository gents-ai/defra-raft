use std::fmt::Debug;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Pluggable deterministic state machine driven by Raft commits.
/// Future adapters (CFT Zanzibar ACP, Governed DefraDB Collections) implement this trait.
pub trait StateMachine: Send + Sync {
    type Command: Serialize + DeserializeOwned + Clone + Send + Sync + Debug;
    type Output: Serialize + DeserializeOwned + Clone + Send + Sync + Debug;
    type Snapshot: Serialize + DeserializeOwned + Clone + Send + Sync + Debug;

    fn apply(&mut self, index: u64, term: u64, command: Self::Command) -> Self::Output;
    fn snapshot(&self) -> Self::Snapshot;
    fn restore(&mut self, snapshot: Self::Snapshot);
    fn last_applied(&self) -> u64;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvEntry {
    pub key: String,
    pub value: String,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseEntry {
    pub name: String,
    pub holder_did: String,
    pub fencing_token: u64,
    pub expires_at_tick: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarrierArrival {
    pub participant_did: String,
    pub payload: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarrierEntry {
    pub name: String,
    pub required_count: u64,
    pub arrivals: Vec<BarrierArrival>,
    pub released: bool,
    pub coordinator_did: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteBallot {
    pub voter_did: String,
    pub approve: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteProposal {
    pub proposal_id: String,
    pub proposer_did: String,
    pub threshold: u64,
    pub payload: String,
    pub ballots: Vec<VoteBallot>,
    pub decided: bool,
    pub approved: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CoordState {
    pub last_applied_index: u64,
    pub max_fencing_token: u64,
    pub kv: Vec<KvEntry>,
    pub leases: Vec<LeaseEntry>,
    pub barriers: Vec<BarrierEntry>,
    pub votes: Vec<VoteProposal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KvCasOutcome {
    Applied,
    VersionMismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseOutcome {
    Acquired,
    Renewed,
    Released,
    AlreadyHeld,
    NotHolderOrStaleToken,
    NotFound,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CoordCommand {
    KvPut {
        key: String,
        value: String,
    },
    KvCas {
        key: String,
        value: String,
        expected_version: u64,
    },
    KvDelete {
        key: String,
        expected_version: Option<u64>,
    },
    LockAcquire {
        name: String,
        holder_did: String,
        ttl_ticks: u64,
        now_tick: u64,
    },
    LockRenew {
        name: String,
        holder_did: String,
        fencing_token: u64,
        ttl_ticks: u64,
        now_tick: u64,
    },
    LockRelease {
        name: String,
        holder_did: String,
        fencing_token: u64,
    },
    BarrierArrive {
        name: String,
        participant_did: String,
        payload: String,
        required_count: u64,
    },
    VotePropose {
        proposal_id: String,
        proposer_did: String,
        threshold: u64,
        payload: String,
    },
    VoteCast {
        proposal_id: String,
        voter_did: String,
        approve: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CoordOutput {
    KvPut {
        version: u64,
    },
    KvCas {
        outcome: KvCasOutcome,
        version: Option<u64>,
    },
    KvDelete {
        deleted: bool,
    },
    LockAcquire {
        outcome: LeaseOutcome,
        fencing_token: u64,
        expires_at_tick: u64,
    },
    LockRenew {
        outcome: LeaseOutcome,
        expires_at_tick: u64,
    },
    LockRelease {
        outcome: LeaseOutcome,
    },
    BarrierArrive {
        released: bool,
        arrived: u64,
        required: u64,
        coordinator_did: Option<String>,
    },
    VotePropose {
        created: bool,
    },
    VoteCast {
        found: bool,
        decided: bool,
        approved: bool,
        yes_count: u64,
        threshold: u64,
    },
}

/// Lean owner: `CoordinationSM.applyKvCas`.
pub fn apply_kv_cas(
    state: &CoordState,
    commit_index: u64,
    key: &str,
    value: &str,
    expected_version: u64,
) -> (CoordState, KvCasOutcome) {
    let existing = state.kv.iter().find(|e| e.key == key);
    let ok = match existing {
        None => expected_version == 0,
        Some(e) => expected_version == e.version,
    };
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    if !ok {
        return (next, KvCasOutcome::VersionMismatch);
    }
    next.kv.retain(|e| e.key != key);
    next.kv.push(KvEntry {
        key: key.to_owned(),
        value: value.to_owned(),
        version: commit_index,
    });
    (next, KvCasOutcome::Applied)
}

/// Lean owner: `CoordinationSM.applyLockAcquire`.
pub fn apply_lock_acquire(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    ttl_ticks: u64,
    now_tick: u64,
) -> (CoordState, LeaseOutcome, u64) {
    let blocked = state
        .leases
        .iter()
        .find(|l| l.name == name)
        .is_some_and(|l| l.expires_at_tick > now_tick);
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    if blocked {
        return (next, LeaseOutcome::AlreadyHeld, 0);
    }
    let token = if commit_index > state.max_fencing_token {
        commit_index
    } else {
        state.max_fencing_token + 1
    };
    next.max_fencing_token = token;
    next.leases.retain(|l| l.name != name);
    next.leases.push(LeaseEntry {
        name: name.to_owned(),
        holder_did: holder_did.to_owned(),
        fencing_token: token,
        expires_at_tick: now_tick.saturating_add(ttl_ticks),
    });
    (next, LeaseOutcome::Acquired, token)
}

/// Lean owner: `CoordinationSM.applyLockRenew`.
pub fn apply_lock_renew(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    fencing_token: u64,
    ttl_ticks: u64,
    now_tick: u64,
) -> (CoordState, LeaseOutcome) {
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    let Some(existing) = state.leases.iter().find(|l| l.name == name).cloned() else {
        return (next, LeaseOutcome::NotFound);
    };
    if existing.expires_at_tick <= now_tick
        || existing.holder_did != holder_did
        || existing.fencing_token != fencing_token
    {
        return (next, LeaseOutcome::NotHolderOrStaleToken);
    }
    next.leases.retain(|l| l.name != name);
    next.leases.push(LeaseEntry {
        expires_at_tick: now_tick.saturating_add(ttl_ticks),
        ..existing
    });
    (next, LeaseOutcome::Renewed)
}

/// Lean owner: `CoordinationSM.applyLockRelease`.
pub fn apply_lock_release(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    holder_did: &str,
    fencing_token: u64,
) -> (CoordState, LeaseOutcome) {
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    let Some(existing) = state.leases.iter().find(|l| l.name == name) else {
        return (next, LeaseOutcome::NotFound);
    };
    if existing.holder_did != holder_did || existing.fencing_token != fencing_token {
        return (next, LeaseOutcome::NotHolderOrStaleToken);
    }
    next.leases.retain(|l| l.name != name);
    (next, LeaseOutcome::Released)
}

/// Lean owner: `CoordinationSM.applyBarrierArrive`.
pub fn apply_barrier_arrive(
    state: &CoordState,
    commit_index: u64,
    name: &str,
    participant_did: &str,
    payload: &str,
    required_count: u64,
) -> (CoordState, bool) {
    let req = required_count.max(1);
    let mut entry = state
        .barriers
        .iter()
        .find(|b| b.name == name)
        .cloned()
        .unwrap_or_else(|| BarrierEntry {
            name: name.to_owned(),
            required_count: req,
            arrivals: Vec::new(),
            released: false,
            coordinator_did: None,
        });
    if !entry
        .arrivals
        .iter()
        .any(|a| a.participant_did == participant_did)
    {
        entry.arrivals.push(BarrierArrival {
            participant_did: participant_did.to_owned(),
            payload: payload.to_owned(),
        });
    }
    entry.released = entry.released || (entry.arrivals.len() as u64) >= entry.required_count;
    if entry.coordinator_did.is_none() && entry.released {
        entry.coordinator_did = entry.arrivals.first().map(|a| a.participant_did.clone());
    }
    let released = entry.released;
    let mut next = state.clone();
    next.last_applied_index = commit_index;
    next.barriers.retain(|b| b.name != name);
    next.barriers.push(entry);
    (next, released)
}

#[derive(Debug, Clone, Default)]
pub struct CoordinationStateMachine {
    state: CoordState,
}

impl CoordinationStateMachine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn state(&self) -> &CoordState {
        &self.state
    }

    /// Advance `last_applied_index` for non-command Raft entries (`Noop`, `ConfChange`)
    /// so `state.last_applied_index` strictly matches the Raft applied index at snapshot time.
    pub fn advance_applied(&mut self, index: u64) {
        if index > self.state.last_applied_index {
            self.state.last_applied_index = index;
        }
    }

    pub fn kv_get(&self, key: &str) -> Option<&KvEntry> {
        self.state.kv.iter().find(|e| e.key == key)
    }

    pub fn kv_list(&self, prefix: Option<&str>) -> Vec<KvEntry> {
        self.state
            .kv
            .iter()
            .filter(|e| prefix.is_none_or(|p| e.key.starts_with(p)))
            .cloned()
            .collect()
    }

    pub fn lease_get(&self, name: &str) -> Option<&LeaseEntry> {
        self.state.leases.iter().find(|l| l.name == name)
    }

    pub fn barrier_get(&self, name: &str) -> Option<&BarrierEntry> {
        self.state.barriers.iter().find(|b| b.name == name)
    }

    pub fn vote_get(&self, proposal_id: &str) -> Option<&VoteProposal> {
        self.state
            .votes
            .iter()
            .find(|v| v.proposal_id == proposal_id)
    }
}

impl StateMachine for CoordinationStateMachine {
    type Command = CoordCommand;
    type Output = CoordOutput;
    type Snapshot = CoordState;

    fn apply(&mut self, index: u64, _term: u64, command: Self::Command) -> Self::Output {
        if index <= self.state.last_applied_index {
            // Idempotency guard on replay.
            return match command {
                CoordCommand::KvPut { .. } => CoordOutput::KvPut { version: index },
                CoordCommand::KvCas { .. } => CoordOutput::KvCas {
                    outcome: KvCasOutcome::VersionMismatch,
                    version: None,
                },
                CoordCommand::KvDelete { .. } => CoordOutput::KvDelete { deleted: false },
                CoordCommand::LockAcquire { .. } => CoordOutput::LockAcquire {
                    outcome: LeaseOutcome::AlreadyHeld,
                    fencing_token: 0,
                    expires_at_tick: 0,
                },
                CoordCommand::LockRenew { .. } => CoordOutput::LockRenew {
                    outcome: LeaseOutcome::NotHolderOrStaleToken,
                    expires_at_tick: 0,
                },
                CoordCommand::LockRelease { .. } => CoordOutput::LockRelease {
                    outcome: LeaseOutcome::NotFound,
                },
                CoordCommand::BarrierArrive { name, .. } => {
                    let b = self.barrier_get(&name);
                    CoordOutput::BarrierArrive {
                        released: b.is_some_and(|x| x.released),
                        arrived: b.map_or(0, |x| x.arrivals.len() as u64),
                        required: b.map_or(0, |x| x.required_count),
                        coordinator_did: b.and_then(|x| x.coordinator_did.clone()),
                    }
                }
                CoordCommand::VotePropose { .. } => CoordOutput::VotePropose { created: false },
                CoordCommand::VoteCast { proposal_id, .. } => {
                    let v = self.vote_get(&proposal_id);
                    CoordOutput::VoteCast {
                        found: v.is_some(),
                        decided: v.is_some_and(|x| x.decided),
                        approved: v.is_some_and(|x| x.approved),
                        yes_count: v.map_or(0, |x| {
                            x.ballots.iter().filter(|b| b.approve).count() as u64
                        }),
                        threshold: v.map_or(0, |x| x.threshold),
                    }
                }
            };
        }

        match command {
            CoordCommand::KvPut { key, value } => {
                self.state.last_applied_index = index;
                self.state.kv.retain(|e| e.key != key);
                self.state.kv.push(KvEntry {
                    key,
                    value,
                    version: index,
                });
                CoordOutput::KvPut { version: index }
            }
            CoordCommand::KvCas {
                key,
                value,
                expected_version,
            } => {
                let (next, outcome) =
                    apply_kv_cas(&self.state, index, &key, &value, expected_version);
                self.state = next;
                CoordOutput::KvCas {
                    outcome,
                    version: (outcome == KvCasOutcome::Applied).then_some(index),
                }
            }
            CoordCommand::KvDelete {
                key,
                expected_version,
            } => {
                self.state.last_applied_index = index;
                let matches = self
                    .state
                    .kv
                    .iter()
                    .find(|e| e.key == key)
                    .is_some_and(|e| expected_version.is_none_or(|v| v == e.version));
                if matches {
                    self.state.kv.retain(|e| e.key != key);
                }
                CoordOutput::KvDelete { deleted: matches }
            }
            CoordCommand::LockAcquire {
                name,
                holder_did,
                ttl_ticks,
                now_tick,
            } => {
                let (next, outcome, fencing_token) =
                    apply_lock_acquire(&self.state, index, &name, &holder_did, ttl_ticks, now_tick);
                self.state = next;
                let expires_at_tick = if outcome == LeaseOutcome::Acquired {
                    now_tick.saturating_add(ttl_ticks)
                } else {
                    0
                };
                CoordOutput::LockAcquire {
                    outcome,
                    fencing_token,
                    expires_at_tick,
                }
            }
            CoordCommand::LockRenew {
                name,
                holder_did,
                fencing_token,
                ttl_ticks,
                now_tick,
            } => {
                let (next, outcome) = apply_lock_renew(
                    &self.state,
                    index,
                    &name,
                    &holder_did,
                    fencing_token,
                    ttl_ticks,
                    now_tick,
                );
                self.state = next;
                let expires_at_tick = if outcome == LeaseOutcome::Renewed {
                    now_tick.saturating_add(ttl_ticks)
                } else {
                    0
                };
                CoordOutput::LockRenew {
                    outcome,
                    expires_at_tick,
                }
            }
            CoordCommand::LockRelease {
                name,
                holder_did,
                fencing_token,
            } => {
                let (next, outcome) =
                    apply_lock_release(&self.state, index, &name, &holder_did, fencing_token);
                self.state = next;
                CoordOutput::LockRelease { outcome }
            }
            CoordCommand::BarrierArrive {
                name,
                participant_did,
                payload,
                required_count,
            } => {
                let (next, released) = apply_barrier_arrive(
                    &self.state,
                    index,
                    &name,
                    &participant_did,
                    &payload,
                    required_count,
                );
                self.state = next;
                let b = self.barrier_get(&name).expect("barrier just updated");
                CoordOutput::BarrierArrive {
                    released,
                    arrived: b.arrivals.len() as u64,
                    required: b.required_count,
                    coordinator_did: b.coordinator_did.clone(),
                }
            }
            CoordCommand::VotePropose {
                proposal_id,
                proposer_did,
                threshold,
                payload,
            } => {
                self.state.last_applied_index = index;
                if self.state.votes.iter().any(|v| v.proposal_id == proposal_id) {
                    return CoordOutput::VotePropose { created: false };
                }
                self.state.votes.push(VoteProposal {
                    proposal_id,
                    proposer_did,
                    threshold: threshold.max(1),
                    payload,
                    ballots: Vec::new(),
                    decided: false,
                    approved: false,
                });
                CoordOutput::VotePropose { created: true }
            }
            CoordCommand::VoteCast {
                proposal_id,
                voter_did,
                approve,
            } => {
                self.state.last_applied_index = index;
                let Some(proposal) = self
                    .state
                    .votes
                    .iter_mut()
                    .find(|v| v.proposal_id == proposal_id)
                else {
                    return CoordOutput::VoteCast {
                        found: false,
                        decided: false,
                        approved: false,
                        yes_count: 0,
                        threshold: 0,
                    };
                };
                if !proposal.decided && !proposal.ballots.iter().any(|b| b.voter_did == voter_did) {
                    proposal.ballots.push(VoteBallot { voter_did, approve });
                    let yes_count = proposal.ballots.iter().filter(|b| b.approve).count() as u64;
                    if yes_count >= proposal.threshold {
                        proposal.decided = true;
                        proposal.approved = true;
                    }
                }
                let yes_count = proposal.ballots.iter().filter(|b| b.approve).count() as u64;
                CoordOutput::VoteCast {
                    found: true,
                    decided: proposal.decided,
                    approved: proposal.approved,
                    yes_count,
                    threshold: proposal.threshold,
                }
            }
        }
    }

    fn snapshot(&self) -> Self::Snapshot {
        self.state.clone()
    }

    fn restore(&mut self, snapshot: Self::Snapshot) {
        self.state = snapshot;
    }

    fn last_applied(&self) -> u64 {
        self.state.last_applied_index
    }
}
