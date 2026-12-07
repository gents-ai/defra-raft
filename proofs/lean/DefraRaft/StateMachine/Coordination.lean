import Lean
import DefraRaft.Conformance.Family

/-! Pure deterministic Coordination State Machine applied on Raft commit:
- Linearizable KV + Compare-And-Swap (`expectedVersion = 0` means create-only)
- Fenced Leases / Locks with strictly monotonic fencing tokens (`commitIndex`)
- Swarm `k`-of-`n` Barriers with deterministic coordinator election
- Quorum Votes / Proposals with commit receipts

Zero wall-clock nondeterminism: lease expirations use logical `nowTick` carried
inside the committed Raft command (monotonic ticks driven by the leader). -/

namespace CoordinationSM

open Lean

structure KvEntry where
  key : String
  value : String
  version : Nat
  deriving Repr, DecidableEq, BEq, ToJson

structure LeaseEntry where
  name : String
  holderDid : String
  fencingToken : Nat
  expiresAtTick : Nat
  deriving Repr, DecidableEq, BEq, ToJson

structure BarrierArrival where
  participantDid : String
  payload : String
  deriving Repr, DecidableEq, BEq, ToJson

structure BarrierEntry where
  name : String
  requiredCount : Nat
  arrivals : List BarrierArrival
  released : Bool
  coordinatorDid : Option String
  deriving Repr, DecidableEq, BEq, ToJson

structure VoteBallot where
  voterDid : String
  approve : Bool
  deriving Repr, DecidableEq, BEq, ToJson

structure VoteProposal where
  proposalId : String
  proposerDid : String
  threshold : Nat
  payload : String
  ballots : List VoteBallot
  decided : Bool
  approved : Bool
  deriving Repr, DecidableEq, BEq, ToJson

structure CoordState where
  lastAppliedIndex : Nat
  maxFencingToken : Nat
  kv : List KvEntry
  leases : List LeaseEntry
  barriers : List BarrierEntry
  votes : List VoteProposal
  deriving Repr, DecidableEq, BEq, ToJson

def CoordState.empty : CoordState :=
  { lastAppliedIndex := 0
  , maxFencingToken := 0
  , kv := []
  , leases := []
  , barriers := []
  , votes := [] }

inductive KvCasOutcome where
  | applied
  | versionMismatch
  deriving Repr, DecidableEq, BEq, ToJson

inductive LeaseOutcome where
  | acquired
  | renewed
  | released
  | alreadyHeld
  | notHolderOrStaleToken
  | notFound
  deriving Repr, DecidableEq, BEq, ToJson

/-- Pure KV Compare-And-Swap at committed `commitIndex`.
- `expectedVersion = 0`: succeeds only if key is absent (create-only).
- `expectedVersion > 0`: succeeds only if key exists with `version == expectedVersion`.
On success, key's new version becomes `commitIndex`. -/
def applyKvCas
    (state : CoordState)
    (commitIndex : Nat)
    (key value : String)
    (expectedVersion : Nat) : CoordState × KvCasOutcome :=
  let existing := state.kv.find? (fun e => e.key == key)
  let ok :=
    match existing with
    | none => expectedVersion == 0
    | some e => expectedVersion == e.version
  if !ok then
    ({ state with lastAppliedIndex := commitIndex }, .versionMismatch)
  else
    let rest := state.kv.filter (fun e => e.key != key)
    let updated : KvEntry := { key, value, version := commitIndex }
    ({ state with lastAppliedIndex := commitIndex, kv := rest ++ [updated] }, .applied)

/-- Pure Fenced Lease acquisition at committed `commitIndex` (requires `commitIndex > state.maxFencingToken`).
Succeeds iff no lease exists for `name`, OR existing lease has expired (`expiresAtTick <= nowTick`).
On success, assigns strictly monotonic `fencingToken := max(commitIndex, state.maxFencingToken + 1)`. -/
def applyLockAcquire
    (state : CoordState)
    (commitIndex : Nat)
    (name holderDid : String)
    (ttlTicks nowTick : Nat) : CoordState × LeaseOutcome × Nat :=
  let existing := state.leases.find? (fun l => l.name == name)
  let blocked :=
    match existing with
    | none => false
    | some l => l.expiresAtTick > nowTick
  if blocked then
    ({ state with lastAppliedIndex := commitIndex }, .alreadyHeld, 0)
  else
    let token := if commitIndex > state.maxFencingToken then commitIndex else state.maxFencingToken + 1
    let rest := state.leases.filter (fun l => l.name != name)
    let lease : LeaseEntry :=
      { name, holderDid, fencingToken := token, expiresAtTick := nowTick + ttlTicks }
    ({ state with
         lastAppliedIndex := commitIndex
         maxFencingToken := token
         leases := rest ++ [lease] }, .acquired, token)

/-- Pure Fenced Lease renewal: succeeds only if lease exists, is unexpired,
matches both `holderDid` and `fencingToken`. -/
def applyLockRenew
    (state : CoordState)
    (commitIndex : Nat)
    (name holderDid : String)
    (fencingToken ttlTicks nowTick : Nat) : CoordState × LeaseOutcome :=
  match state.leases.find? (fun l => l.name == name) with
  | none => ({ state with lastAppliedIndex := commitIndex }, .notFound)
  | some l =>
    if l.expiresAtTick <= nowTick || l.holderDid != holderDid || l.fencingToken != fencingToken then
      ({ state with lastAppliedIndex := commitIndex }, .notHolderOrStaleToken)
    else
      let rest := state.leases.filter (fun x => x.name != name)
      let renewed := { l with expiresAtTick := nowTick + ttlTicks }
      ({ state with lastAppliedIndex := commitIndex, leases := rest ++ [renewed] }, .renewed)

/-- Pure Fenced Lease release: succeeds only if `holderDid` and `fencingToken` match. -/
def applyLockRelease
    (state : CoordState)
    (commitIndex : Nat)
    (name holderDid : String)
    (fencingToken : Nat) : CoordState × LeaseOutcome :=
  match state.leases.find? (fun l => l.name == name) with
  | none => ({ state with lastAppliedIndex := commitIndex }, .notFound)
  | some l =>
    if l.holderDid != holderDid || l.fencingToken != fencingToken then
      ({ state with lastAppliedIndex := commitIndex }, .notHolderOrStaleToken)
    else
      let rest := state.leases.filter (fun x => x.name != name)
      ({ state with lastAppliedIndex := commitIndex, leases := rest }, .released)

/-- Pure Swarm `k`-of-`n` Barrier arrival.
Idempotent per `participantDid`; once `arrivals.length >= requiredCount`, marks
`released := true` and elects the first arrival's DID as deterministic coordinator. -/
def applyBarrierArrive
    (state : CoordState)
    (commitIndex : Nat)
    (name participantDid payload : String)
    (requiredCount : Nat) : CoordState × Bool :=
  let req := if requiredCount == 0 then 1 else requiredCount
  let current :=
    match state.barriers.find? (fun b => b.name == name) with
    | some b => b
    | none => { name, requiredCount := req, arrivals := [], released := false, coordinatorDid := none }
  let arrivals :=
    if current.arrivals.any (fun a => a.participantDid == participantDid) then
      current.arrivals
    else
      current.arrivals ++ [{ participantDid := participantDid, payload := payload }]
  let released := current.released || arrivals.length >= current.requiredCount
  let coordinator :=
    match current.coordinatorDid with
    | some c => some c
    | none => if released then arrivals.head?.map (·.participantDid) else none
  let updated : BarrierEntry :=
    { current with arrivals, released, coordinatorDid := coordinator }
  let rest := state.barriers.filter (fun b => b.name != name)
  ({ state with lastAppliedIndex := commitIndex, barriers := rest ++ [updated] }, released)

-- ============================================================================
-- Safety Theorems (zero `sorry`)
-- ============================================================================

/-- **Strict Fencing Token Monotonicity Theorem (zero `sorry`)**:
Every successful `applyLockAcquire` produces a fencing token strictly greater
than `state.maxFencingToken` and updates `state'.maxFencingToken` to that token. -/
theorem lock_acquire_fencing_token_strictly_increases
    (state : CoordState) (commitIndex : Nat) (name holderDid : String)
    (ttlTicks nowTick : Nat)
    (state' : CoordState) (token : Nat)
    (h : applyLockAcquire state commitIndex name holderDid ttlTicks nowTick = (state', .acquired, token)) :
    token > state.maxFencingToken ∧ state'.maxFencingToken = token := by
  unfold applyLockAcquire at h
  dsimp only at h
  by_cases hblk :
      (match state.leases.find? (fun l => l.name == name) with
       | none => false
       | some l => decide (l.expiresAtTick > nowTick)) = true
  · simp [hblk] at h
  · simp [hblk] at h
    rcases h with ⟨rfl, rfl⟩
    constructor
    · split <;> omega
    · rfl

/-- **Active Lease Exclusion Theorem (zero `sorry`)**:
If a lease for `name` currently exists with `expiresAtTick > nowTick`,
`applyLockAcquire` MUST return `.alreadyHeld` and cannot grant a second holder. -/
theorem active_lease_blocks_acquire
    (state : CoordState) (commitIndex : Nat) (name holderDid : String)
    (ttlTicks nowTick : Nat) (l : LeaseEntry)
    (hfind : state.leases.find? (fun x => x.name == name) = some l)
    (hactive : l.expiresAtTick > nowTick) :
    (applyLockAcquire state commitIndex name holderDid ttlTicks nowTick).2.1 = .alreadyHeld := by
  unfold applyLockAcquire
  simp [hfind, hactive]

-- ============================================================================
-- Conformance Families (replayed 1:1 against `defra-raft-core`)
-- ============================================================================

structure KvCasInput where
  state : CoordState
  commitIndex : Nat
  key : String
  value : String
  expectedVersion : Nat
  deriving Repr, ToJson

structure KvCasResult where
  outcome : KvCasOutcome
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def kvCasFamily : Conformance.Family KvCasInput KvCasResult :=
  let s1 := (applyKvCas CoordState.empty 1 "k" "v1" 0).1
  { inputs :=
      [ -- Create-only succeeds on absent key
        { state := CoordState.empty, commitIndex := 1, key := "k", value := "v1", expectedVersion := 0 }
      , -- Create-only fails on existing key
        { state := s1, commitIndex := 2, key := "k", value := "v2", expectedVersion := 0 }
      , -- CAS with matching version succeeds
        { state := s1, commitIndex := 2, key := "k", value := "v2", expectedVersion := 1 }
      , -- CAS with wrong version fails
        { state := s1, commitIndex := 3, key := "k", value := "v3", expectedVersion := 99 }
      ]
  , model := fun i =>
      let (newState, outcome) := applyKvCas i.state i.commitIndex i.key i.value i.expectedVersion
      { outcome, newState }
  }

structure LockAcquireInput where
  state : CoordState
  commitIndex : Nat
  name : String
  holderDid : String
  ttlTicks : Nat
  nowTick : Nat
  deriving Repr, ToJson

structure LockAcquireResult where
  outcome : LeaseOutcome
  fencingToken : Nat
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def lockAcquireFamily : Conformance.Family LockAcquireInput LockAcquireResult :=
  let (s1, _, _) := applyLockAcquire CoordState.empty 5 "deploy" "did:key:A" 10 100
  { inputs :=
      [ -- Fresh acquire gets fencing token = commitIndex (5)
        { state := CoordState.empty, commitIndex := 5, name := "deploy", holderDid := "did:key:A", ttlTicks := 10, nowTick := 100 }
      , -- Contending acquire before expiry (105 < 110) rejected
        { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 105 }
      , -- Acquire at exact expiry boundary (110 >= 110) succeeds with strictly higher token (7)
        { state := s1, commitIndex := 7, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 110 }
      ]
  , model := fun i =>
      let (newState, outcome, fencingToken) :=
        applyLockAcquire i.state i.commitIndex i.name i.holderDid i.ttlTicks i.nowTick
      { outcome, fencingToken, newState }
  }

end CoordinationSM
