import Lean
import DefraRaft.Conformance.Family

/-! Pure deterministic Coordination State Machine applied on Raft commit:
- Monotonic replicated logical clock (`clockTick`) — immune to clock regression
- Snapshotted `requestId` deduplication receipts for exactly-once retries
- Linearizable KV + Compare-And-Swap (`expectedVersion = 0` means create-only)
- Fenced Leases / Locks with strictly monotonic fencing tokens
- Durable Task Queue (`enqueue`, `claim` with lease TTL + fencing token, `ack`, `nack`)
- Swarm `k`-of-`n` Barriers and Quorum Votes -/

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

inductive TaskStatus where
  | pending
  | claimed
  | completed
  | failed
  deriving Repr, DecidableEq, BEq, ToJson

structure TaskEntry where
  taskId : String
  queue : String
  payload : String
  status : TaskStatus
  holderDid : Option String
  fencingToken : Nat
  leaseExpiresAtTick : Nat
  attempts : Nat
  result : String
  deriving Repr, DecidableEq, BEq, ToJson

structure DedupEntry where
  requestId : String
  principalDid : Option String
  cmdSha256 : String
  commitIndex : Nat
  outcome : String
  deriving Repr, DecidableEq, BEq, ToJson

structure CoordState where
  lastAppliedIndex : Nat
  clockTick : Nat
  maxFencingToken : Nat
  kv : List KvEntry
  leases : List LeaseEntry
  barriers : List BarrierEntry
  votes : List VoteProposal
  tasks : List TaskEntry
  dedup : List DedupEntry
  deriving Repr, DecidableEq, BEq, ToJson

def CoordState.empty : CoordState :=
  { lastAppliedIndex := 0
  , clockTick := 0
  , maxFencingToken := 0
  , kv := []
  , leases := []
  , barriers := []
  , votes := []
  , tasks := []
  , dedup := [] }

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

inductive TaskOutcome where
  | enqueued
  | duplicateTaskId
  | claimed
  | empty
  | acked
  | nacked
  | notFound
  | staleToken
  | alreadyTerminal
  deriving Repr, DecidableEq, BEq, ToJson

/-- Clamp stamped tick to never regress below `state.clockTick`. -/
def advanceClock (currentTick stampedTick : Nat) : Nat :=
  if stampedTick >= currentTick then stampedTick else currentTick

/-- Strictly monotonic next fencing token. -/
def nextToken (commitIndex maxToken : Nat) : Nat :=
  if commitIndex > maxToken then commitIndex else maxToken + 1

/-- Pure KV Compare-And-Swap at committed `commitIndex`. -/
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

/-- Pure Fenced Lease acquisition using monotonic `clockTick := advanceClock state.clockTick stampedTick`. -/
def applyLockAcquire
    (state : CoordState)
    (commitIndex : Nat)
    (name holderDid : String)
    (ttlTicks stampedTick : Nat) : CoordState × LeaseOutcome × Nat :=
  let nowTick := advanceClock state.clockTick stampedTick
  let existing := state.leases.find? (fun l => l.name == name)
  let blocked :=
    match existing with
    | none => false
    | some l => l.expiresAtTick > nowTick
  if blocked then
    ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .alreadyHeld, 0)
  else
    let token := nextToken commitIndex state.maxFencingToken
    let rest := state.leases.filter (fun l => l.name != name)
    let lease : LeaseEntry :=
      { name, holderDid, fencingToken := token, expiresAtTick := nowTick + ttlTicks }
    ({ state with
         lastAppliedIndex := commitIndex
         clockTick := nowTick
         maxFencingToken := token
         leases := rest ++ [lease] }, .acquired, token)

/-- Pure Fenced Lease renewal using monotonic `clockTick`. -/
def applyLockRenew
    (state : CoordState)
    (commitIndex : Nat)
    (name holderDid : String)
    (fencingToken ttlTicks stampedTick : Nat) : CoordState × LeaseOutcome :=
  let nowTick := advanceClock state.clockTick stampedTick
  match state.leases.find? (fun l => l.name == name) with
  | none => ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .notFound)
  | some l =>
    if l.expiresAtTick <= nowTick || l.holderDid != holderDid || l.fencingToken != fencingToken then
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .notHolderOrStaleToken)
    else
      let rest := state.leases.filter (fun x => x.name != name)
      let renewed := { l with expiresAtTick := nowTick + ttlTicks }
      ({ state with
           lastAppliedIndex := commitIndex
           clockTick := nowTick
           leases := rest ++ [renewed] }, .renewed)

/-- Pure Fenced Lease release: requires matching `holderDid` and `fencingToken`. -/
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

/-- Durable Task Queue: enqueue a new task (rejects duplicate `taskId`). -/
def applyTaskEnqueue
    (state : CoordState)
    (commitIndex : Nat)
    (taskId queue payload : String) : CoordState × TaskOutcome :=
  if state.tasks.any (fun t => t.taskId == taskId) then
    ({ state with lastAppliedIndex := commitIndex }, .duplicateTaskId)
  else
    let entry : TaskEntry :=
      { taskId, queue, payload, status := .pending, holderDid := none
      , fencingToken := 0, leaseExpiresAtTick := 0, attempts := 0, result := "" }
    ({ state with lastAppliedIndex := commitIndex, tasks := state.tasks ++ [entry] }, .enqueued)

/-- Whether a task in `queue` is currently claimable at monotonic tick `nowTick`:
either `pending`, or `claimed` whose lease has expired (`leaseExpiresAtTick <= nowTick`). -/
def taskClaimable (queue : String) (nowTick : Nat) (t : TaskEntry) : Bool :=
  t.queue == queue &&
  (t.status == .pending || (t.status == .claimed && t.leaseExpiresAtTick <= nowTick))

/-- Durable Task Queue: claim the earliest pending or lease-expired task in `queue`,
issuing a strictly monotonic `fencingToken` and lease deadline `nowTick + ttlTicks`. -/
def applyTaskClaim
    (state : CoordState)
    (commitIndex : Nat)
    (queue workerDid : String)
    (ttlTicks stampedTick : Nat) : CoordState × TaskOutcome × Option String × Nat :=
  let nowTick := advanceClock state.clockTick stampedTick
  match state.tasks.find? (taskClaimable queue nowTick) with
  | none =>
    ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .empty, none, 0)
  | some t =>
    let token := nextToken commitIndex state.maxFencingToken
    let claimed : TaskEntry :=
      { t with
          status := .claimed
          holderDid := some workerDid
          fencingToken := token
          leaseExpiresAtTick := nowTick + ttlTicks
          attempts := t.attempts + 1 }
    let updatedTasks := state.tasks.map (fun x => if x.taskId == t.taskId then claimed else x)
    ({ state with
         lastAppliedIndex := commitIndex
         clockTick := nowTick
         maxFencingToken := token
         tasks := updatedTasks }, .claimed, some t.taskId, token)

/-- Durable Task Queue: acknowledge completion (requires exact `workerDid` and `fencingToken`). -/
def applyTaskAck
    (state : CoordState)
    (commitIndex : Nat)
    (taskId workerDid : String)
    (fencingToken : Nat)
    (result : String) : CoordState × TaskOutcome :=
  match state.tasks.find? (fun t => t.taskId == taskId) with
  | none => ({ state with lastAppliedIndex := commitIndex }, .notFound)
  | some t =>
    match t.status with
    | .completed | .failed =>
      ({ state with lastAppliedIndex := commitIndex }, .alreadyTerminal)
    | .pending =>
      ({ state with lastAppliedIndex := commitIndex }, .staleToken)
    | .claimed =>
      if t.leaseExpiresAtTick <= state.clockTick || t.holderDid != some workerDid || t.fencingToken != fencingToken then
        ({ state with lastAppliedIndex := commitIndex }, .staleToken)
      else
        let doneTask : TaskEntry :=
          { t with status := .completed, leaseExpiresAtTick := 0, result }
        let updatedTasks := state.tasks.map (fun x => if x.taskId == taskId then doneTask else x)
        ({ state with lastAppliedIndex := commitIndex, tasks := updatedTasks }, .acked)

/-- Durable Task Queue: release/requeue a claimed task (requires exact `workerDid`,
    unexpired lease, and `fencingToken`). -/
def applyTaskNack
    (state : CoordState)
    (commitIndex : Nat)
    (taskId workerDid : String)
    (fencingToken : Nat) : CoordState × TaskOutcome :=
  match state.tasks.find? (fun t => t.taskId == taskId) with
  | none => ({ state with lastAppliedIndex := commitIndex }, .notFound)
  | some t =>
    match t.status with
    | .completed | .failed =>
      ({ state with lastAppliedIndex := commitIndex }, .alreadyTerminal)
    | .pending =>
      ({ state with lastAppliedIndex := commitIndex }, .staleToken)
    | .claimed =>
      if t.leaseExpiresAtTick <= state.clockTick || t.holderDid != some workerDid || t.fencingToken != fencingToken then
        ({ state with lastAppliedIndex := commitIndex }, .staleToken)
      else
        let requeued : TaskEntry :=
          { t with status := .pending, holderDid := none, leaseExpiresAtTick := 0 }
        let updatedTasks := state.tasks.map (fun x => if x.taskId == taskId then requeued else x)
        ({ state with lastAppliedIndex := commitIndex, tasks := updatedTasks }, .nacked)

/-- Pure Swarm `k`-of-`n` Barrier arrival. -/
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
-- Machine-Checked Safety Theorems
-- ============================================================================

theorem advanceClock_ge (currentTick stampedTick : Nat) :
    advanceClock currentTick stampedTick ≥ currentTick := by
  unfold advanceClock
  split <;> omega

theorem nextToken_gt (commitIndex maxToken : Nat) :
    nextToken commitIndex maxToken > maxToken := by
  unfold nextToken
  split <;> omega

theorem lock_acquire_fencing_token_strictly_increases
    (state : CoordState) (commitIndex : Nat) (name holderDid : String)
    (ttlTicks stampedTick : Nat)
    (state' : CoordState) (token : Nat)
    (h : applyLockAcquire state commitIndex name holderDid ttlTicks stampedTick = (state', .acquired, token)) :
    token > state.maxFencingToken ∧ state'.maxFencingToken = token ∧ state'.clockTick ≥ state.clockTick := by
  unfold applyLockAcquire at h
  dsimp only at h
  by_cases hblk :
      (match state.leases.find? (fun l => l.name == name) with
       | none => false
       | some l => decide (l.expiresAtTick > advanceClock state.clockTick stampedTick)) = true
  · simp [hblk] at h
  · simp [hblk] at h
    rcases h with ⟨rfl, rfl⟩
    refine ⟨nextToken_gt commitIndex state.maxFencingToken, rfl, advanceClock_ge state.clockTick stampedTick⟩

theorem active_lease_blocks_acquire
    (state : CoordState) (commitIndex : Nat) (name holderDid : String)
    (ttlTicks stampedTick : Nat) (l : LeaseEntry)
    (hfind : state.leases.find? (fun x => x.name == name) = some l)
    (hactive : l.expiresAtTick > advanceClock state.clockTick stampedTick) :
    (applyLockAcquire state commitIndex name holderDid ttlTicks stampedTick).2.1 = .alreadyHeld := by
  unfold applyLockAcquire
  simp [hfind, hactive]

theorem task_claim_fencing_token_strictly_increases
    (state : CoordState) (commitIndex : Nat) (queue workerDid : String)
    (ttlTicks stampedTick : Nat)
    (state' : CoordState) (tid : Option String) (token : Nat)
    (h : applyTaskClaim state commitIndex queue workerDid ttlTicks stampedTick = (state', .claimed, tid, token)) :
    token > state.maxFencingToken ∧ state'.maxFencingToken = token ∧ state'.clockTick ≥ state.clockTick := by
  unfold applyTaskClaim at h
  dsimp only at h
  cases hf : state.tasks.find? (taskClaimable queue (advanceClock state.clockTick stampedTick)) with
  | none => simp [hf] at h
  | some t =>
    simp [hf] at h
    rcases h with ⟨rfl, _, rfl⟩
    refine ⟨nextToken_gt commitIndex state.maxFencingToken, rfl, advanceClock_ge state.clockTick stampedTick⟩

theorem task_ack_rejects_stale_token
    (state : CoordState) (commitIndex : Nat) (taskId workerDid result : String)
    (presentedToken : Nat) (t : TaskEntry)
    (hfind : state.tasks.find? (fun x => x.taskId == taskId) = some t)
    (hclaimed : t.status = .claimed)
    (hneq : t.fencingToken ≠ presentedToken) :
    (applyTaskAck state commitIndex taskId workerDid presentedToken result).2 = .staleToken := by
  unfold applyTaskAck
  have hbne : (t.fencingToken != presentedToken) = true := by
    simp [bne_iff_ne, hneq]
  simp [hfind, hclaimed, hbne]

theorem task_ack_rejects_expired_lease
    (state : CoordState) (commitIndex : Nat) (taskId workerDid result : String)
    (presentedToken : Nat) (t : TaskEntry)
    (hfind : state.tasks.find? (fun x => x.taskId == taskId) = some t)
    (hclaimed : t.status = .claimed)
    (hexp : t.leaseExpiresAtTick ≤ state.clockTick) :
    (applyTaskAck state commitIndex taskId workerDid presentedToken result).2 = .staleToken := by
  unfold applyTaskAck
  have hle : (t.leaseExpiresAtTick <= state.clockTick) = true := by
    simp [hexp]
  simp [hfind, hclaimed, hle]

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
      [ { state := CoordState.empty, commitIndex := 1, key := "k", value := "v1", expectedVersion := 0 }
      , { state := s1, commitIndex := 2, key := "k", value := "v2", expectedVersion := 0 }
      , { state := s1, commitIndex := 2, key := "k", value := "v2", expectedVersion := 1 }
      , { state := s1, commitIndex := 3, key := "k", value := "v3", expectedVersion := 99 }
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
      [ { state := CoordState.empty, commitIndex := 5, name := "deploy", holderDid := "did:key:A", ttlTicks := 10, nowTick := 100 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 105 }
      , -- Regressed stampedTick (50 < clockTick 100) clamps to 100 and stays blocked!
        { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 50 }
      , { state := s1, commitIndex := 7, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 110 }
      ]
  , model := fun i =>
      let (newState, outcome, fencingToken) :=
        applyLockAcquire i.state i.commitIndex i.name i.holderDid i.ttlTicks i.nowTick
      { outcome, fencingToken, newState }
  }

structure TaskClaimInput where
  state : CoordState
  commitIndex : Nat
  queue : String
  workerDid : String
  ttlTicks : Nat
  stampedTick : Nat
  deriving Repr, ToJson

structure TaskClaimResult where
  outcome : TaskOutcome
  taskId : Option String
  fencingToken : Nat
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def taskClaimFamily : Conformance.Family TaskClaimInput TaskClaimResult :=
  let (s1, _) := applyTaskEnqueue CoordState.empty 1 "amygdala-1" "jobs" "summarize"
  let (s2, _, _, _) := applyTaskClaim s1 2 "jobs" "did:key:worker1" 10 100
  { inputs :=
      [ -- Empty queue returns empty
        { state := CoordState.empty, commitIndex := 1, queue := "jobs", workerDid := "did:key:w1", ttlTicks := 10, stampedTick := 100 }
      , -- Pending task is claimed with token = 2
        { state := s1, commitIndex := 2, queue := "jobs", workerDid := "did:key:worker1", ttlTicks := 10, stampedTick := 100 }
      , -- Active claimed task cannot be double-claimed before expiry (105 < 110)
        { state := s2, commitIndex := 3, queue := "jobs", workerDid := "did:key:worker2", ttlTicks := 10, stampedTick := 105 }
      , -- Expired claimed task (110 >= 110) is reclaimed by worker2 with strictly higher token (4) and attempts = 2
        { state := s2, commitIndex := 4, queue := "jobs", workerDid := "did:key:worker2", ttlTicks := 10, stampedTick := 110 }
      ]
  , model := fun i =>
      let (newState, outcome, taskId, fencingToken) :=
        applyTaskClaim i.state i.commitIndex i.queue i.workerDid i.ttlTicks i.stampedTick
      { outcome, taskId, fencingToken, newState }
  }

end CoordinationSM
