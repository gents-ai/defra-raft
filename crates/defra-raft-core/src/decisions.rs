use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ord {
    Lt,
    Eq,
    Gt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoteState {
    None,
    SameCandidate,
    OtherCandidate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogOrder {
    Behind,
    Equal,
    Ahead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TermAction {
    RejectStale,
    KeepRole,
    StepDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoteGrant {
    Reject,
    GrantPreVote,
    Grant,
    GrantAndStepDown,
    StepDownReject,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppendVerdict {
    RejectStale,
    Accept,
    Conflict,
    AcceptAndStepDown,
    ConflictAndStepDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfChangeAction {
    AddLearner,
    PromoteVoter,
    RemoveMember,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberKind {
    Absent,
    Learner,
    Voter,
}

/// Lean owner: `RaftDecisions.termAction`.
pub fn term_action(msg_term_cmp: Ord, _role: Role) -> TermAction {
    match msg_term_cmp {
        Ord::Lt => TermAction::RejectStale,
        Ord::Gt => TermAction::StepDown,
        Ord::Eq => TermAction::KeepRole,
    }
}

/// Lean owner: `RaftDecisions.voteDecision`.
pub fn vote_decision(
    msg_term_cmp: Ord,
    vote_state: VoteState,
    log_cmp: LogOrder,
    is_pre_vote: bool,
    leader_fresh: bool,
    is_forced: bool,
) -> VoteGrant {
    if leader_fresh && !is_forced {
        return VoteGrant::Reject;
    }
    if is_pre_vote {
        return match (msg_term_cmp, log_cmp) {
            (Ord::Lt, _) | (_, LogOrder::Behind) => VoteGrant::Reject,
            _ => VoteGrant::GrantPreVote,
        };
    }

    match msg_term_cmp {
        Ord::Lt => VoteGrant::Reject,
        Ord::Gt => match log_cmp {
            LogOrder::Behind => VoteGrant::StepDownReject,
            LogOrder::Equal | LogOrder::Ahead => VoteGrant::GrantAndStepDown,
        },
        Ord::Eq => match (vote_state, log_cmp) {
            (VoteState::OtherCandidate, _) | (_, LogOrder::Behind) => VoteGrant::Reject,
            (VoteState::None | VoteState::SameCandidate, LogOrder::Equal | LogOrder::Ahead) => {
                VoteGrant::Grant
            }
        },
    }
}

/// Lean owner: `RaftDecisions.appendDecision`.
pub fn append_decision(msg_term_cmp: Ord, role: Role, prev_log_matches: bool) -> AppendVerdict {
    match msg_term_cmp {
        Ord::Lt => AppendVerdict::RejectStale,
        Ord::Gt => {
            if prev_log_matches {
                AppendVerdict::AcceptAndStepDown
            } else {
                AppendVerdict::ConflictAndStepDown
            }
        }
        Ord::Eq => {
            let must_step_down = !matches!(role, Role::Follower);
            match (must_step_down, prev_log_matches) {
                (true, true) => AppendVerdict::AcceptAndStepDown,
                (true, false) => AppendVerdict::ConflictAndStepDown,
                (false, true) => AppendVerdict::Accept,
                (false, false) => AppendVerdict::Conflict,
            }
        }
    }
}

/// Lean owner: `RaftDecisions.mayAdvanceCommit`.
pub fn may_advance_commit(
    entry_term_is_current: bool,
    has_quorum: bool,
    index_greater: bool,
) -> bool {
    entry_term_is_current && has_quorum && index_greater
}

/// Lean owner: `RaftDecisions.mayProposeConfChange`.
pub fn may_propose_conf_change(
    role: Role,
    committed_in_current_term: bool,
    has_pending_conf: bool,
    action: ConfChangeAction,
    target_kind: MemberKind,
    is_sole_voter: bool,
) -> bool {
    if role != Role::Leader || !committed_in_current_term || has_pending_conf {
        return false;
    }
    match (action, target_kind) {
        (ConfChangeAction::AddLearner, MemberKind::Absent) => true,
        (ConfChangeAction::PromoteVoter, MemberKind::Learner) => true,
        (ConfChangeAction::RemoveMember, MemberKind::Learner) => true,
        (ConfChangeAction::RemoveMember, MemberKind::Voter) => !is_sole_voter,
        _ => false,
    }
}

/// Lean owner: `RaftDecisions.mayServeReadIndex`.
pub fn may_serve_read_index(
    role: Role,
    committed_in_current_term: bool,
    heartbeat_quorum_confirmed: bool,
) -> bool {
    role == Role::Leader && committed_in_current_term && heartbeat_quorum_confirmed
}
