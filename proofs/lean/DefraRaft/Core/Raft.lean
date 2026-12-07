import Lean
import DefraRaft.Core.Decisions
import DefraRaft.Conformance.Family

/-! Pure Raft quorum arithmetic, log matching, suffix truncation, commit index
advancement, and single-server DID membership configuration transitions, with
machine-checked proofs (zero Mathlib, zero `sorry`). -/

namespace RaftCore

open Lean
open RaftDecisions

/-- Majority quorum predicate: `2 * votes > total`. -/
def isQuorum (votes total : Nat) : Bool :=
  total > 0 && 2 * votes > total

/-- Count distinct elements of `voters` that appear in `votes`. -/
def countVotes {α : Type} [BEq α] (voters votes : List α) : Nat :=
  (voters.filter (fun v => votes.contains v)).length

private theorem disjoint_filter_length_le {α : Type} (p q : α → Bool) :
    ∀ (xs : List α),
      (∀ x ∈ xs, !(p x && q x)) →
      (xs.filter p).length + (xs.filter q).length ≤ xs.length
  | [], _ => by simp
  | x :: xs, h => by
    have hx := h x (by simp)
    have hxs : ∀ y ∈ xs, !(p y && q y) := fun y hy => h y (by simp [hy])
    have ih := disjoint_filter_length_le p q xs hxs
    cases hp : p x <;> cases hq : q x
    · simp [List.filter, hp, hq]; omega
    · simp [List.filter, hp, hq]; omega
    · simp [List.filter, hp, hq]; omega
    · simp [hp, hq] at hx

/-- **Quorum Intersection Theorem (zero `sorry`)**:
Any two majorities of `voters` share at least one common voter. -/
theorem quorum_intersection {α : Type} [BEq α]
    (voters votes1 votes2 : List α)
    (h1 : 2 * countVotes voters votes1 > voters.length)
    (h2 : 2 * countVotes voters votes2 > voters.length) :
    ∃ v ∈ voters, votes1.contains v = true ∧ votes2.contains v = true := by
  apply Classical.byContradiction
  intro hnone
  have hdisj : ∀ x ∈ voters, !(votes1.contains x && votes2.contains x) := by
    intro x hx
    cases h1x : votes1.contains x <;> cases h2x : votes2.contains x <;> simp
    exact hnone ⟨x, hx, h1x, h2x⟩
  have hle := disjoint_filter_length_le
    (fun v => votes1.contains v) (fun v => votes2.contains v) voters hdisj
  unfold countVotes at h1 h2
  omega

/-- Compare two `Nat`s into `RaftDecisions.Ord`. -/
def cmpNat (a b : Nat) : Ord :=
  if a < b then .lt else if a == b then .eq else .gt

/-- Compare candidate's `(lastTerm, lastIndex)` against voter's `(lastTerm, lastIndex)`
per Ongaro §5.4.1. -/
def compareLog (candTerm candIdx voterTerm voterIdx : Nat) : LogOrder :=
  if candTerm < voterTerm then
    .behind
  else if candTerm > voterTerm then
    .ahead
  else if candIdx < voterIdx then
    .behind
  else if candIdx == voterIdx then
    .equal
  else
    .ahead

/-- Minimal log entry representation for conformance verification. -/
structure LogEntry where
  index : Nat
  term : Nat
  command : String
  deriving Repr, DecidableEq, BEq, ToJson

/-- Snapshot + suffix log representation.
`snapshotIndex` and `snapshotTerm` represent the compacted prefix;
`entries` holds contiguous entries with indices `snapshotIndex + 1 ..`. -/
structure LogState where
  snapshotIndex : Nat
  snapshotTerm : Nat
  entries : List LogEntry
  deriving Repr, DecidableEq, BEq, ToJson

def LogState.lastIndex (log : LogState) : Nat :=
  match log.entries.getLast? with
  | some e => e.index
  | none => log.snapshotIndex

def LogState.lastTerm (log : LogState) : Nat :=
  match log.entries.getLast? with
  | some e => e.term
  | none => log.snapshotTerm

def LogState.termAt (log : LogState) (idx : Nat) : Option Nat :=
  if idx == 0 then
    some 0
  else if idx == log.snapshotIndex then
    some log.snapshotTerm
  else if idx < log.snapshotIndex then
    none
  else
    (log.entries.find? (fun e => e.index == idx)).map (·.term)

/-- Whether local log contains an entry at `prevIndex` with term `prevTerm`. -/
def LogState.prevLogMatches (log : LogState) (prevIndex prevTerm : Nat) : Bool :=
  if prevIndex == 0 then
    prevTerm == 0
  else
    match log.termAt prevIndex with
    | some t => t == prevTerm
    | none => false

/-- Append leader entries after verifying `prevLogMatches`, truncating only when
an existing entry at the same index has a *different* term (Ongaro Fig. 2,
AppendEntries rules 3 & 4 — never truncate matching entries on a stale/reordered
RPC). -/
def LogState.applyAppend (log : LogState) (incoming : List LogEntry) : LogState :=
  let rec go (entries : List LogEntry) : List LogEntry → List LogEntry
    | [] => entries
    | inc :: rest =>
      if inc.index <= log.snapshotIndex then
        go entries rest
      else
        match entries.find? (fun e => e.index == inc.index) with
        | some existing =>
          if existing.term == inc.term then
            go entries rest
          else
            let kept := entries.filter (fun e => e.index < inc.index)
            kept ++ (inc :: rest)
        | none =>
          let kept := entries.filter (fun e => e.index < inc.index)
          kept ++ (inc :: rest)
  { log with entries := go log.entries incoming }

/-- Compact log prefix up to `(snapIdx, snapTerm)`.
Retains any suffix entries strictly above `snapIdx` if our log already matched
`snapTerm` at `snapIdx`; otherwise discards the log and resets to the snapshot. -/
def LogState.installSnapshot (log : LogState) (snapIdx snapTerm : Nat) : LogState :=
  if snapIdx <= log.snapshotIndex then
    log
  else
    let retained :=
      match log.termAt snapIdx with
      | some t =>
        if t == snapTerm then
          log.entries.filter (fun e => e.index > snapIdx)
        else
          []
      | none => []
    { snapshotIndex := snapIdx, snapshotTerm := snapTerm, entries := retained }

private def commitStep (voterMatchIndices : List Nat) (total : Nat) (best : Nat) (e : LogEntry) : Nat :=
  let count := (voterMatchIndices.filter (fun m => m >= e.index)).length
  if isQuorum count total && e.index > best then e.index else best

/-- Compute the highest index `N > commitIndex` replicated on a majority of
voters whose entry term equals `currentTerm`. -/
def computeCommitIndex
    (currentTerm commitIndex : Nat)
    (log : LogState)
    (voterMatchIndices : List Nat) : Nat :=
  let total := voterMatchIndices.length
  let candidates := log.entries.filter (fun e => e.index > commitIndex && e.term == currentTerm)
  candidates.foldl (commitStep voterMatchIndices total) commitIndex

private theorem commitStep_ge (voterMatchIndices : List Nat) (total best : Nat) (e : LogEntry) :
    commitStep voterMatchIndices total best e ≥ best := by
  unfold commitStep
  dsimp only
  split
  · rename_i h
    simp only [Bool.and_eq_true, decide_eq_true_eq] at h
    omega
  · exact Nat.le_refl best

private theorem foldl_commitStep_ge (voterMatchIndices : List Nat) (total : Nat) :
    ∀ (entries : List LogEntry) (acc : Nat),
      entries.foldl (commitStep voterMatchIndices total) acc ≥ acc
  | [], acc => Nat.le_refl acc
  | e :: rest, acc =>
    Nat.le_trans (commitStep_ge voterMatchIndices total acc e)
      (foldl_commitStep_ge voterMatchIndices total rest (commitStep voterMatchIndices total acc e))

/-- **Commit Monotonicity Theorem (zero `sorry`)**:
`computeCommitIndex` never decreases `commitIndex`. -/
theorem commit_index_monotone
    (currentTerm commitIndex : Nat) (log : LogState) (voterMatchIndices : List Nat) :
    computeCommitIndex currentTerm commitIndex log voterMatchIndices ≥ commitIndex :=
  foldl_commitStep_ge voterMatchIndices voterMatchIndices.length _ commitIndex

/-- **Ongaro §5.4.2 Commit Safety Theorem (zero `sorry`)**:
Whenever `computeCommitIndex` advances past `commitIndex`, the returned index is an
actual current-term entry in `log.entries` replicated on a majority quorum of voters. -/
theorem computeCommitIndex_safety
    (currentTerm commitIndex : Nat) (log : LogState) (voterMatchIndices : List Nat)
    (hadv : computeCommitIndex currentTerm commitIndex log voterMatchIndices > commitIndex) :
    ∃ e ∈ log.entries,
      e.index = computeCommitIndex currentTerm commitIndex log voterMatchIndices ∧
      e.term = currentTerm ∧
      isQuorum (voterMatchIndices.filter (fun m => m >= e.index)).length voterMatchIndices.length = true := by
  have hmem : ∀ (entries : List LogEntry) (acc : Nat),
      (∀ e ∈ entries, e ∈ log.entries ∧ e.index > commitIndex ∧ e.term = currentTerm) →
      (acc = commitIndex ∨ ∃ e ∈ log.entries, e.index = acc ∧ e.term = currentTerm ∧
        isQuorum (voterMatchIndices.filter (fun m => m >= e.index)).length voterMatchIndices.length = true) →
      let res := entries.foldl (commitStep voterMatchIndices voterMatchIndices.length) acc
      res = commitIndex ∨ ∃ e ∈ log.entries, e.index = res ∧ e.term = currentTerm ∧
        isQuorum (voterMatchIndices.filter (fun m => m >= e.index)).length voterMatchIndices.length = true := by
    intro entries
    induction entries with
    | nil => intro acc _ hacc; exact hacc
    | cons e rest ih =>
      intro acc hall2 hacc
      have he := hall2 e (List.Mem.head rest)
      apply ih _ (fun x hx => hall2 x (List.Mem.tail e hx))
      unfold commitStep
      dsimp only
      split
      · rename_i hcond
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        exact Or.inr ⟨e, he.1, rfl, he.2.2, hcond.1⟩
      · exact hacc
  have hall2 : ∀ e ∈ log.entries.filter (fun e => e.index > commitIndex && e.term == currentTerm),
      e ∈ log.entries ∧ e.index > commitIndex ∧ e.term = currentTerm := by
    intro e he
    rw [List.mem_filter] at he
    have h := he.2
    simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq] at h
    exact ⟨he.1, h⟩
  have hres := hmem _ commitIndex hall2 (Or.inl rfl)
  unfold computeCommitIndex at hadv ⊢
  dsimp only at hadv ⊢
  cases hres with
  | inl heq => omega
  | inr hex => exact hex

/-- DID-based cluster membership configuration. -/
structure ConfState where
  voters : List String
  learners : List String
  deriving Repr, DecidableEq, BEq, ToJson

def ConfState.memberKind (conf : ConfState) (did : String) : MemberKind :=
  if conf.voters.contains did then .voter
  else if conf.learners.contains did then .learner
  else .absent

/-- True iff removing `did` would leave the voter set empty. -/
def ConfState.isSoleVoter (conf : ConfState) (did : String) : Bool :=
  conf.voters.contains did && (conf.voters.filter (· != did)).isEmpty

/-- Apply a single-server membership transition to `ConfState`. -/
def ConfState.applyChange (conf : ConfState) (action : ConfChangeAction) (did : String) : ConfState :=
  match action with
  | .addLearner =>
    if conf.memberKind did == .absent then
      { conf with learners := conf.learners ++ [did] }
    else conf
  | .promoteVoter =>
    if conf.memberKind did == .learner then
      { voters := conf.voters ++ [did]
      , learners := conf.learners.filter (· != did) }
    else conf
  | .removeMember =>
    let remaining := conf.voters.filter (· != did)
    if remaining.isEmpty then
      conf
    else
      { voters := remaining
      , learners := conf.learners.filter (· != did) }

/-- **Non-Empty Voter Preservation Theorem (zero `sorry`)**:
Applying any single-server `ConfChange` to a cluster with at least one voter
always leaves at least one voter (preventing accidental cluster bricking during
rolling DID migrations `{A,B,C} -> {D,E,F}`). -/
theorem conf_change_preserves_nonempty_voters
    (conf : ConfState) (action : ConfChangeAction) (did : String)
    (hne : conf.voters.length > 0) :
    (conf.applyChange action did).voters.length > 0 := by
  cases action
  · simp only [ConfState.applyChange]
    split <;> exact hne
  · simp only [ConfState.applyChange]
    split
    · simp
    · exact hne
  · simp only [ConfState.applyChange]
    split
    · exact hne
    · rename_i hneRem
      cases h : conf.voters.filter (· != did) with
      | nil => simp [h] at hneRem
      | cons _ _ => simp [h]

/-- **Single-Server Voter Delta Theorem (zero `sorry`)**:
Applying any single-server `ConfChange` adds at most one voter and preserves every
existing voter other than `did`. -/
theorem conf_change_voter_delta_le_one
    (conf : ConfState) (action : ConfChangeAction) (did : String) :
    (conf.applyChange action did).voters.length ≤ conf.voters.length + 1 ∧
    (∀ v ∈ conf.voters, v ≠ did → v ∈ (conf.applyChange action did).voters) := by
  cases action
  · simp only [ConfState.applyChange]
    split
    · exact ⟨Nat.le_succ _, fun _ hv _ => hv⟩
    · exact ⟨Nat.le_succ _, fun _ hv _ => hv⟩
  · simp only [ConfState.applyChange]
    split
    · constructor
      · simp
      · intro v hv _; exact List.mem_append_left _ hv
    · exact ⟨Nat.le_succ _, fun _ hv _ => hv⟩
  · simp only [ConfState.applyChange]
    split
    · exact ⟨Nat.le_succ _, fun _ hv _ => hv⟩
    · constructor
      · exact Nat.le_trans (List.length_filter_le _ _) (Nat.le_succ _)
      · intro v hv hneq
        rw [List.mem_filter]
        exact ⟨hv, by simp [bne_iff_ne, hneq]⟩

-- ============================================================================
-- Conformance Families (replayed 1:1 against `defra-raft-core`)
-- ============================================================================

structure AppendLogInput where
  log : LogState
  prevIndex : Nat
  prevTerm : Nat
  incoming : List LogEntry
  deriving Repr, ToJson

structure AppendLogOutput where
  matched : Bool
  resultingLog : LogState
  deriving Repr, ToJson

@[conformance_family]
def appendLogFamily : Conformance.Family AppendLogInput AppendLogOutput :=
  let e (i t : Nat) (c : String) : LogEntry := { index := i, term := t, command := c }
  { inputs :=
      [ -- Empty log, valid genesis append
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [] }
        , prevIndex := 0, prevTerm := 0
        , incoming := [e 1 1 "put:a=1", e 2 1 "put:b=2"] }
      , -- Non-matching prevIndex on empty log
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [] }
        , prevIndex := 1, prevTerm := 1
        , incoming := [e 2 1 "put:b=2"] }
      , -- Conflicting uncommitted suffix truncated and replaced
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1 "a", e 2 1 "stale1", e 3 1 "stale2"] }
        , prevIndex := 1, prevTerm := 1
        , incoming := [e 2 2 "new2"] }
      , -- Duplicate / stale shorter AppendEntries with MATCHING term MUST NOT truncate tail (Ongaro Fig 2!)
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1 "a", e 2 1 "b", e 3 2 "c"] }
        , prevIndex := 1, prevTerm := 1
        , incoming := [e 2 1 "b"] }
      , -- Append strictly after snapshot boundary
        { log := { snapshotIndex := 5, snapshotTerm := 2, entries := [e 6 2 "x"] }
        , prevIndex := 5, prevTerm := 2
        , incoming := [e 6 2 "x", e 7 3 "y"] }
      , -- Overlapping snapshot entries skipped cleanly
        { log := { snapshotIndex := 5, snapshotTerm := 2, entries := [e 6 2 "x"] }
        , prevIndex := 5, prevTerm := 2
        , incoming := [e 4 1 "old", e 5 2 "snap", e 6 2 "x", e 7 2 "z"] }
      , -- Mismatched prevTerm at snapshot boundary rejected
        { log := { snapshotIndex := 5, snapshotTerm := 2, entries := [] }
        , prevIndex := 5, prevTerm := 1
        , incoming := [e 6 2 "x"] }
      , -- prevIndex strictly below snapshotIndex rejected
        { log := { snapshotIndex := 5, snapshotTerm := 2, entries := [e 6 2 "x"] }
        , prevIndex := 3, prevTerm := 1
        , incoming := [e 4 1 "old"] }
      , -- Empty heartbeat with matching prevIndex preserves log
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1 "a"] }
        , prevIndex := 1, prevTerm := 1
        , incoming := [] }
      , -- Mid-batch conflict: first entry matches, second conflicts and replaces tail
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1 "a", e 2 1 "b", e 3 1 "old"] }
        , prevIndex := 1, prevTerm := 1
        , incoming := [e 2 1 "b", e 3 2 "new", e 4 2 "new2"] }
      ]
  , model := fun input =>
      let matched := input.log.prevLogMatches input.prevIndex input.prevTerm
      let resulting := if matched then input.log.applyAppend input.incoming else input.log
      { matched, resultingLog := resulting }
  }

structure CommitInput where
  currentTerm : Nat
  commitIndex : Nat
  log : LogState
  voterMatchIndices : List Nat
  deriving Repr, ToJson

@[conformance_family]
def commitIndexFamily : Conformance.Family CommitInput Nat :=
  let e (i t : Nat) : LogEntry := { index := i, term := t, command := "op" }
  { inputs :=
      [ -- Majority on current term advances commit
        { currentTerm := 2, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 2, e 3 2] }
        , voterMatchIndices := [3, 2, 1] }
      , -- Majority ONLY on previous term entry MUST NOT advance commit (Ongaro §5.4.2!)
        { currentTerm := 2, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1] }
        , voterMatchIndices := [2, 2, 0] }
      , -- Current term entry committed indirectly commits prior-term prefix
        { currentTerm := 3, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 2, e 3 3] }
        , voterMatchIndices := [3, 3, 1] }
      , -- 1-node cluster commits immediately
        { currentTerm := 1, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1] }
        , voterMatchIndices := [1] }
      , -- No majority (1 of 3) stays at commitIndex
        { currentTerm := 1, commitIndex := 1
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1] }
        , voterMatchIndices := [2, 1, 1] }
      , -- Even cluster (2 nodes): 1 of 2 is NOT a quorum; 2 of 2 IS a quorum
        { currentTerm := 1, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1] }
        , voterMatchIndices := [2, 1] }
      , -- Even cluster (4 nodes): 2 of 4 is NOT a quorum; 3 of 4 IS a quorum
        { currentTerm := 2, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 2, e 2 2] }
        , voterMatchIndices := [2, 2, 1, 0] }
      , -- Empty voter set never advances commit
        { currentTerm := 1, commitIndex := 0
        , log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1] }
        , voterMatchIndices := [] }
      ]
  , model := fun i => computeCommitIndex i.currentTerm i.commitIndex i.log i.voterMatchIndices
  }

structure ConfChangeInput where
  conf : ConfState
  action : ConfChangeAction
  did : String
  deriving Repr, ToJson

@[conformance_family]
def confChangeFamily : Conformance.Family ConfChangeInput ConfState :=
  { inputs :=
      [ -- Add learner to 1-node cluster
        { conf := { voters := ["did:key:A"], learners := [] }, action := .addLearner, did := "did:key:B" }
      , -- Promote learner to voter
        { conf := { voters := ["did:key:A"], learners := ["did:key:B"] }, action := .promoteVoter, did := "did:key:B" }
      , -- Remove old voter during rolling migration
        { conf := { voters := ["did:key:A", "did:key:B", "did:key:C", "did:key:D"], learners := [] }, action := .removeMember, did := "did:key:A" }
      , -- Refusing to remove sole remaining voter
        { conf := { voters := ["did:key:A"], learners := ["did:key:B"] }, action := .removeMember, did := "did:key:A" }
      , -- Removing a learner leaves voters intact
        { conf := { voters := ["did:key:A"], learners := ["did:key:B"] }, action := .removeMember, did := "did:key:B" }
      , -- No-op invalid transitions leave conf unchanged
        { conf := { voters := ["did:key:A"], learners := ["did:key:B"] }, action := .addLearner, did := "did:key:A" }
      , { conf := { voters := ["did:key:A"], learners := [] }, action := .promoteVoter, did := "did:key:C" }
      , { conf := { voters := ["did:key:A"], learners := [] }, action := .removeMember, did := "did:key:Z" }
      ]
  , model := fun i => i.conf.applyChange i.action i.did
  }

structure InstallSnapshotInput where
  log : LogState
  snapIndex : Nat
  snapTerm : Nat
  deriving Repr, ToJson

@[conformance_family]
def installSnapshotFamily : Conformance.Family InstallSnapshotInput LogState :=
  let e (i t : Nat) : LogEntry := { index := i, term := t, command := "op" }
  { inputs :=
      [ -- Matching snapshot index retains higher suffix
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1, e 3 2, e 4 2] }
        , snapIndex := 2, snapTerm := 1 }
      , -- Conflicting snapshot term discards divergent suffix
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1, e 3 1] }
        , snapIndex := 2, snapTerm := 2 }
      , -- Stale snapshot below current snapshotIndex is a no-op
        { log := { snapshotIndex := 5, snapshotTerm := 2, entries := [e 6 2] }
        , snapIndex := 3, snapTerm := 1 }
      , -- Snapshot strictly past lastIndex resets log cleanly
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1] }
        , snapIndex := 10, snapTerm := 3 }
      , -- Snapshot equal to current snapshotIndex is a no-op
        { log := { snapshotIndex := 5, snapshotTerm := 2, entries := [e 6 2] }
        , snapIndex := 5, snapTerm := 2 }
      ]
  , model := fun i => i.log.installSnapshot i.snapIndex i.snapTerm
  }

structure CompareLogInput where
  candTerm : Nat
  candIndex : Nat
  voterTerm : Nat
  voterIndex : Nat
  deriving Repr, ToJson

@[conformance_family]
def compareLogFamily : Conformance.Family CompareLogInput LogOrder :=
  { inputs :=
      [ { candTerm := 2, candIndex := 1, voterTerm := 1, voterIndex := 10 }
      , { candTerm := 1, candIndex := 10, voterTerm := 2, voterIndex := 1 }
      , { candTerm := 2, candIndex := 5, voterTerm := 2, voterIndex := 5 }
      , { candTerm := 2, candIndex := 6, voterTerm := 2, voterIndex := 5 }
      , { candTerm := 2, candIndex := 4, voterTerm := 2, voterIndex := 5 }
      ]
  , model := fun i => compareLog i.candTerm i.candIndex i.voterTerm i.voterIndex
  }

/-- Leader fast-backup `nextIndex` update on a rejected `AppendEntriesResp` (Ongaro §5.3).
Searches the leader's in-memory entries (from the tail) for `conflictTerm`; if all entries
of `conflictTerm` were compacted into the leader's snapshot (`snapshotIndex > 0` and
`snapshotTerm == conflictTerm`), jumps directly to `snapshotIndex + 1` instead of
triggering an unnecessary `InstallSnapshot`. Always floors at `prevMatch + 1`. -/
def computeNextIndexOnConflict
    (log : LogState)
    (prevMatch currentNext : Nat)
    (conflictTerm conflictIndex : Option Nat) : Nat :=
  let rawNext :=
    match conflictTerm, conflictIndex with
    | some ct, some ci =>
      match log.entries.reverse.find? (fun e => e.term == ct) with
      | some e => e.index + 1
      | none =>
        if log.snapshotIndex > 0 && log.snapshotTerm == ct then
          log.snapshotIndex + 1
        else
          max ci 1
    | _, some ci => max ci 1
    | _, none => max (currentNext - 1) 1
  max rawNext (prevMatch + 1)

/-- **Conflict Backup Floor Theorem (zero `sorry`)**:
Fast-backup `nextIndex` never regresses to or below `prevMatch` (and is strictly positive). -/
theorem computeNextIndexOnConflict_ge_prevMatch_succ
    (log : LogState) (prevMatch currentNext : Nat)
    (conflictTerm conflictIndex : Option Nat) :
    computeNextIndexOnConflict log prevMatch currentNext conflictTerm conflictIndex ≥ prevMatch + 1 := by
  unfold computeNextIndexOnConflict
  exact Nat.le_max_right _ _

/-- **Compacted Snapshot Fast-Backup Theorem (zero `sorry`)**:
When `conflictTerm` matches the leader's compacted snapshot term (and is absent from the
in-memory suffix) with `prevMatch ≤ snapshotIndex`, the leader jumps directly to
`snapshotIndex + 1`, avoiding an unnecessary `InstallSnapshot`. -/
theorem computeNextIndexOnConflict_snapshot_term_hit
    (log : LogState) (prevMatch currentNext ct ci : Nat)
    (hnone : log.entries.reverse.find? (fun e => e.term == ct) = none)
    (hpos : log.snapshotIndex > 0)
    (hterm : log.snapshotTerm = ct)
    (hmatch : prevMatch ≤ log.snapshotIndex) :
    computeNextIndexOnConflict log prevMatch currentNext (some ct) (some ci) = log.snapshotIndex + 1 := by
  unfold computeNextIndexOnConflict
  simp only [hnone, hterm, beq_self_eq_true, Bool.and_true, decide_eq_true hpos, ↓reduceIte]
  omega

structure NextIndexConflictInput where
  log : LogState
  prevMatch : Nat
  currentNext : Nat
  conflictTerm : Option Nat
  conflictIndex : Option Nat
  deriving Repr, ToJson

@[conformance_family]
def nextIndexConflictFamily : Conformance.Family NextIndexConflictInput Nat :=
  let e (i t : Nat) : LogEntry := { index := i, term := t, command := "op" }
  { inputs :=
      [ -- Leader finds conflictTerm in its in-memory suffix -> last matching index + 1
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1, e 3 2] }
        , prevMatch := 0, currentNext := 4, conflictTerm := some 1, conflictIndex := some 1 }
      , -- Leader does not have conflictTerm -> jumps to conflictIndex
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 3] }
        , prevMatch := 0, currentNext := 3, conflictTerm := some 2, conflictIndex := some 2 }
      , -- Leader compacted conflictTerm into snapshot -> jumps straight to snapshotIndex + 1
        { log := { snapshotIndex := 10, snapshotTerm := 2, entries := [e 11 3, e 12 3] }
        , prevMatch := 0, currentNext := 12, conflictTerm := some 2, conflictIndex := some 1 }
      , -- Leader snapshot term differs from conflictTerm -> falls back to conflictIndex
        { log := { snapshotIndex := 10, snapshotTerm := 3, entries := [e 11 4] }
        , prevMatch := 0, currentNext := 12, conflictTerm := some 2, conflictIndex := some 5 }
      , -- Stale conflict never moves nextIndex at or below prevMatch
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 2, e 3 2] }
        , prevMatch := 3, currentNext := 4, conflictTerm := some 1, conflictIndex := some 1 }
      , -- Missing conflictTerm uses conflictIndex directly
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [e 1 1, e 2 1] }
        , prevMatch := 0, currentNext := 5, conflictTerm := none, conflictIndex := some 3 }
      , -- Neither conflictTerm nor conflictIndex decrements currentNext floored at 1
        { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [] }
        , prevMatch := 0, currentNext := 1, conflictTerm := none, conflictIndex := none }
      , { log := { snapshotIndex := 0, snapshotTerm := 0, entries := [] }
        , prevMatch := 0, currentNext := 5, conflictTerm := none, conflictIndex := none }
      ]
  , model := fun i =>
      computeNextIndexOnConflict i.log i.prevMatch i.currentNext i.conflictTerm i.conflictIndex
  }

end RaftCore
