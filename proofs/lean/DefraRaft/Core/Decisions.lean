import Lean
import DefraRaft.Conformance.Family

/-! Pure Raft finite-domain decision owners.
Every `@[conformance_function]` here is both exhaustively replayed against
`defra-raft-core` and exported as a `LeanDecision_RaftDecisions.tla` lookup
table so TLA+ never restates decision policy. -/

namespace RaftDecisions

open Lean

inductive Ord where
  | lt
  | eq
  | gt
  deriving Repr, DecidableEq, BEq, ToJson

inductive Role where
  | follower
  | preCandidate
  | candidate
  | leader
  deriving Repr, DecidableEq, BEq, ToJson

inductive VoteState where
  | none
  | sameCandidate
  | otherCandidate
  deriving Repr, DecidableEq, BEq, ToJson

inductive LogOrder where
  | behind
  | equal
  | ahead
  deriving Repr, DecidableEq, BEq, ToJson

inductive TermAction where
  | rejectStale
  | keepRole
  | stepDown
  deriving Repr, DecidableEq, BEq, ToJson

inductive VoteGrant where
  | reject
  | grantPreVote
  | grant
  | grantAndStepDown
  | stepDownReject
  deriving Repr, DecidableEq, BEq, ToJson

inductive AppendVerdict where
  | rejectStale
  | accept
  | conflict
  | acceptAndStepDown
  | conflictAndStepDown
  deriving Repr, DecidableEq, BEq, ToJson

inductive ConfChangeAction where
  | addLearner
  | promoteVoter
  | removeMember
  deriving Repr, DecidableEq, BEq, ToJson

inductive MemberKind where
  | absent
  | learner
  | voter
  deriving Repr, DecidableEq, BEq, ToJson

/-- Compare an incoming RPC term against local `currentTerm`.
When `msgTerm > currentTerm`, every role steps down to follower (`stepDown`).
When `msgTerm < currentTerm`, the RPC is stale (`rejectStale`). -/
@[conformance_function]
def termAction (msgTermCmp : Ord) (role : Role) : TermAction :=
  match msgTermCmp with
  | .lt => .rejectStale
  | .gt => .stepDown
  | .eq =>
    match role with
    | .follower => .keepRole
    | .preCandidate => .keepRole
    | .candidate => .keepRole
    | .leader => .keepRole

/-- Unified `PreVote` and `RequestVote` grant decision (Ongaro Fig. 2 & §9.6).
- `PreVote` (`isPreVote = true`): never mutates `currentTerm` or `votedFor` and
  is rejected while the local node considers its current leader fresh.
- `RequestVote` (`isPreVote = false`): when `msgTermCmp = .gt`, the node steps
  down and clears `votedFor`, so it grants iff candidate's log is at least as
  up-to-date (`logCmp != .behind`). When `msgTermCmp = .eq`, it grants only if
  it has not voted for a different candidate and the candidate's log is at
  least as up-to-date. -/
@[conformance_function]
def voteDecision
    (msgTermCmp : Ord)
    (voteState : VoteState)
    (logCmp : LogOrder)
    (isPreVote : Bool)
    (leaderFresh : Bool) : VoteGrant :=
  if isPreVote then
    if leaderFresh then
      .reject
    else
      match msgTermCmp, logCmp with
      | .lt, _ => .reject
      | _, .behind => .reject
      | _, _ => .grantPreVote
  else
    match msgTermCmp with
    | .lt => .reject
    | .gt =>
      match logCmp with
      | .behind => .stepDownReject
      | .equal | .ahead => .grantAndStepDown
    | .eq =>
      match voteState, logCmp with
      | .otherCandidate, _ => .reject
      | _, .behind => .reject
      | .none, .equal | .none, .ahead
      | .sameCandidate, .equal | .sameCandidate, .ahead => .grant

/-- `AppendEntries` admission decision (Ongaro Fig. 2).
Any `AppendEntries` with `msgTerm >= currentTerm` recognizes the sender as
leader for that term (stepping down if `msgTerm > currentTerm` or if currently
a candidate/preCandidate in the same term). -/
@[conformance_function]
def appendDecision
    (msgTermCmp : Ord)
    (role : Role)
    (prevLogMatches : Bool) : AppendVerdict :=
  match msgTermCmp with
  | .lt => .rejectStale
  | .gt =>
    if prevLogMatches then .acceptAndStepDown else .conflictAndStepDown
  | .eq =>
    let mustStepDown := match role with
      | .follower => false
      | .preCandidate | .candidate | .leader => true
    if mustStepDown then
      if prevLogMatches then .acceptAndStepDown else .conflictAndStepDown
    else
      if prevLogMatches then .accept else .conflict

/-- Leader commit advancement rule (Ongaro §5.4.2).
A leader may ONLY advance `commitIndex` directly to an index `N` whose log entry
was created in the leader's **current** term and is replicated on a majority of
voters. Entries from prior terms are committed indirectly once a current-term
entry is committed. -/
@[conformance_function]
def mayAdvanceCommit
    (entryTermIsCurrent : Bool)
    (hasQuorum : Bool)
    (indexGreater : Bool) : Bool :=
  entryTermIsCurrent && hasQuorum && indexGreater

/-- Single-server membership change validation (Ongaro §4.1 & 2015 correction).
Only the leader may propose a `ConfChange`, it must have committed at least one
entry in its current term (`committedInCurrentTerm`) so two leaders can never
activate incompatible successor configs, at most one uncommitted `ConfChange`
may be in flight at a time, and removing the last remaining voter is forbidden. -/
@[conformance_function]
def mayProposeConfChange
    (role : Role)
    (committedInCurrentTerm : Bool)
    (hasPendingConf : Bool)
    (action : ConfChangeAction)
    (targetKind : MemberKind)
    (isSoleVoter : Bool) : Bool :=
  match role with
  | .leader =>
    if !committedInCurrentTerm || hasPendingConf then
      false
    else
      match action, targetKind with
      | .addLearner, .absent => true
      | .promoteVoter, .learner => true
      | .removeMember, .learner => true
      | .removeMember, .voter => !isSoleVoter
      | _, _ => false
  | _ => false

/-- Linearizable `ReadIndex` readiness gate (Ongaro §6.4).
A leader may serve a linearizable read only after committing at least one entry
in its current term (`committedInCurrentTerm`) and confirming leadership with a
heartbeat quorum round (`heartbeatQuorumConfirmed`). -/
@[conformance_function]
def mayServeReadIndex
    (role : Role)
    (committedInCurrentTerm : Bool)
    (heartbeatQuorumConfirmed : Bool) : Bool :=
  match role with
  | .leader => committedInCurrentTerm && heartbeatQuorumConfirmed
  | _ => false

-- ============================================================================
-- Safety Theorems (zero `sorry`)
-- ============================================================================

/-- A node can never grant a real vote to a second candidate in the same term. -/
theorem no_double_vote_same_term
    (logCmp : LogOrder) (leaderFresh : Bool) :
    voteDecision .eq .otherCandidate logCmp false leaderFresh = .reject := by
  cases logCmp <;> rfl

/-- `PreVote` never mutates term, never steps down the receiver, and never grants a real vote. -/
theorem prevote_never_steps_down
    (msgTermCmp : Ord) (voteState : VoteState) (logCmp : LogOrder) (leaderFresh : Bool) :
    voteDecision msgTermCmp voteState logCmp true leaderFresh ≠ .grantAndStepDown ∧
    voteDecision msgTermCmp voteState logCmp true leaderFresh ≠ .stepDownReject ∧
    voteDecision msgTermCmp voteState logCmp true leaderFresh ≠ .grant := by
  cases leaderFresh <;> cases msgTermCmp <;> cases voteState <;> cases logCmp <;> decide

/-- Stale-term `AppendEntries` is always rejected. -/
theorem append_stale_term_always_rejects (role : Role) (prevLogMatches : Bool) :
    appendDecision .lt role prevLogMatches = .rejectStale := by
  cases role <;> cases prevLogMatches <;> rfl

/-- `AppendEntries` with a mismatched `prevLog` is never accepted. -/
theorem append_mismatch_never_accepts (msgTermCmp : Ord) (role : Role) :
    appendDecision msgTermCmp role false ≠ .accept ∧
    appendDecision msgTermCmp role false ≠ .acceptAndStepDown := by
  cases msgTermCmp <;> cases role <;> decide

/-- Linearizable `ReadIndex` requires leader role, current-term commit, and heartbeat quorum. -/
theorem read_index_requires_leader_term_quorum
    (role : Role) (committedInCurrentTerm heartbeatQuorumConfirmed : Bool)
    (h : mayServeReadIndex role committedInCurrentTerm heartbeatQuorumConfirmed = true) :
    role = .leader ∧ committedInCurrentTerm = true ∧ heartbeatQuorumConfirmed = true := by
  cases role <;> cases committedInCurrentTerm <;> cases heartbeatQuorumConfirmed <;> simp_all [mayServeReadIndex]

/-- A fresh leader blocks disruptive `PreVote` requests from partitioned nodes. -/
theorem leader_fresh_blocks_prevote
    (msgTermCmp : Ord) (voteState : VoteState) (logCmp : LogOrder) :
    voteDecision msgTermCmp voteState logCmp true true = .reject := by
  rfl

/-- A candidate whose log is behind the voter's log is never granted a vote. -/
theorem stale_log_never_granted
    (msgTermCmp : Ord) (voteState : VoteState) (isPreVote leaderFresh : Bool) :
    voteDecision msgTermCmp voteState .behind isPreVote leaderFresh ≠ .grant ∧
    voteDecision msgTermCmp voteState .behind isPreVote leaderFresh ≠ .grantAndStepDown ∧
    voteDecision msgTermCmp voteState .behind isPreVote leaderFresh ≠ .grantPreVote := by
  cases isPreVote <;> cases leaderFresh <;> cases msgTermCmp <;> cases voteState <;> decide

/-- Leaders never commit entries from previous terms directly (Ongaro §5.4.2). -/
theorem commit_requires_current_term (hasQuorum indexGreater : Bool) :
    mayAdvanceCommit false hasQuorum indexGreater = false := by
  rfl

/-- At most one uncommitted configuration change may be in flight (Ongaro §4.1). -/
theorem conf_change_forbids_concurrent_pending
    (role : Role) (committedInCurrentTerm : Bool)
    (action : ConfChangeAction) (targetKind : MemberKind) (isSoleVoter : Bool) :
    mayProposeConfChange role committedInCurrentTerm true action targetKind isSoleVoter = false := by
  cases role <;> cases committedInCurrentTerm <;> rfl

/-- A newly elected leader may not reconfigure until it commits a current-term entry (Ongaro 2015). -/
theorem conf_change_requires_current_term_commit
    (role : Role) (hasPendingConf : Bool)
    (action : ConfChangeAction) (targetKind : MemberKind) (isSoleVoter : Bool) :
    mayProposeConfChange role false hasPendingConf action targetKind isSoleVoter = false := by
  cases role <;> rfl

/-- Removing the sole remaining voter is always rejected. -/
theorem cannot_remove_sole_voter (role : Role) (committedInCurrentTerm hasPendingConf : Bool) :
    mayProposeConfChange role committedInCurrentTerm hasPendingConf .removeMember .voter true = false := by
  cases role <;> cases committedInCurrentTerm <;> cases hasPendingConf <;> rfl

end RaftDecisions
