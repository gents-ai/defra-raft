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

/-- Replicated per-group Raft protocol tuning parameters stored inside
`CoordState` (never leaked onto node boot flags). -/
structure GroupTuning where
  tickMs : Nat
  electionTimeoutMinTicks : Nat
  electionTimeoutMaxTicks : Nat
  heartbeatIntervalTicks : Nat
  snapshotThresholdEntries : Nat
  maxEntriesPerAppend : Nat
  maxAppendBytes : Nat
  snapshotChunkBytes : Nat
  deriving Repr, DecidableEq, BEq, ToJson

def GroupTuning.default : GroupTuning :=
  { tickMs := 50
  , electionTimeoutMinTicks := 8
  , electionTimeoutMaxTicks := 16
  , heartbeatIntervalTicks := 2
  , snapshotThresholdEntries := 64
  , maxEntriesPerAppend := 64
  , maxAppendBytes := 12288
  , snapshotChunkBytes := 32768 }

structure CoordState where
  lastAppliedIndex : Nat
  clockTick : Nat
  maxFencingToken : Nat
  tuning : GroupTuning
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
  , tuning := GroupTuning.default
  , kv := []
  , leases := []
  , barriers := []
  , votes := []
  , tasks := []
  , dedup := [] }

inductive GroupTuneOutcome where
  | applied
  | invalidTuning
  deriving Repr, DecidableEq, BEq, ToJson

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

/-- Durable Task Queue: acknowledge completion (requires exact `workerDid`,
    unexpired lease at monotonic `advanceClock state.clockTick stampedTick`, and `fencingToken`). -/
def applyTaskAck
    (state : CoordState)
    (commitIndex : Nat)
    (taskId workerDid : String)
    (fencingToken stampedTick : Nat)
    (result : String) : CoordState × TaskOutcome :=
  let nowTick := advanceClock state.clockTick stampedTick
  match state.tasks.find? (fun t => t.taskId == taskId) with
  | none => ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .notFound)
  | some t =>
    match t.status with
    | .completed | .failed =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .alreadyTerminal)
    | .pending =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken)
    | .claimed =>
      if t.leaseExpiresAtTick <= nowTick || t.holderDid != some workerDid || t.fencingToken != fencingToken then
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken)
      else
        let doneTask : TaskEntry :=
          { t with status := .completed, leaseExpiresAtTick := 0, result }
        let updatedTasks := state.tasks.map (fun x => if x.taskId == taskId then doneTask else x)
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick, tasks := updatedTasks }, .acked)

/-- Durable Task Queue: release/requeue a claimed task (requires exact `workerDid`,
    unexpired lease at monotonic `advanceClock state.clockTick stampedTick`, and `fencingToken`). -/
def applyTaskNack
    (state : CoordState)
    (commitIndex : Nat)
    (taskId workerDid : String)
    (fencingToken stampedTick : Nat) : CoordState × TaskOutcome :=
  let nowTick := advanceClock state.clockTick stampedTick
  match state.tasks.find? (fun t => t.taskId == taskId) with
  | none => ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .notFound)
  | some t =>
    match t.status with
    | .completed | .failed =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .alreadyTerminal)
    | .pending =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken)
    | .claimed =>
      if t.leaseExpiresAtTick <= nowTick || t.holderDid != some workerDid || t.fencingToken != fencingToken then
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken)
      else
        let requeued : TaskEntry :=
          { t with status := .pending, holderDid := none, leaseExpiresAtTick := 0 }
        let updatedTasks := state.tasks.map (fun x => if x.taskId == taskId then requeued else x)
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick, tasks := updatedTasks }, .nacked)

/-- Durable Task Queue: extend an active task lease using monotonic `clockTick`. -/
def applyTaskHeartbeat
    (state : CoordState)
    (commitIndex : Nat)
    (taskId workerDid : String)
    (fencingToken ttlTicks stampedTick : Nat) : CoordState × TaskOutcome × Nat :=
  let nowTick := advanceClock state.clockTick stampedTick
  match state.tasks.find? (fun t => t.taskId == taskId) with
  | none => ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .notFound, 0)
  | some t =>
    match t.status with
    | .completed | .failed =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .alreadyTerminal, 0)
    | .pending =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken, 0)
    | .claimed =>
      if t.leaseExpiresAtTick <= nowTick || t.holderDid != some workerDid || t.fencingToken != fencingToken then
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken, 0)
      else
        let exp := nowTick + ttlTicks
        let extended : TaskEntry := { t with leaseExpiresAtTick := exp }
        let updatedTasks := state.tasks.map (fun x => if x.taskId == taskId then extended else x)
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick, tasks := updatedTasks }, .claimed, exp)

/-- Durable Task Queue: mark a claimed task terminally failed (requires exact `workerDid`,
    unexpired lease at monotonic `advanceClock state.clockTick stampedTick`, and `fencingToken`). -/
def applyTaskFail
    (state : CoordState)
    (commitIndex : Nat)
    (taskId workerDid : String)
    (fencingToken stampedTick : Nat)
    (error : String) : CoordState × TaskOutcome :=
  let nowTick := advanceClock state.clockTick stampedTick
  match state.tasks.find? (fun t => t.taskId == taskId) with
  | none => ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .notFound)
  | some t =>
    match t.status with
    | .completed | .failed =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .alreadyTerminal)
    | .pending =>
      ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken)
    | .claimed =>
      if t.leaseExpiresAtTick <= nowTick || t.holderDid != some workerDid || t.fencingToken != fencingToken then
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick }, .staleToken)
      else
        let failedTask : TaskEntry :=
          { t with status := .failed, leaseExpiresAtTick := 0, result := error }
        let updatedTasks := state.tasks.map (fun x => if x.taskId == taskId then failedTask else x)
        ({ state with lastAppliedIndex := commitIndex, clockTick := nowTick, tasks := updatedTasks }, .acked)

/-- Liveness-safe bounds for replicated per-group Raft tuning parameters.
Prevents election storms (`electionTimeoutMinTicks ≥ 3 * heartbeatIntervalTicks`
and `electionTimeoutMaxTicks > electionTimeoutMinTicks`), zero-tick busy loops
(`tickMs ≥ 10`), and oversized wire frames (`snapshotChunkBytes ≤ 131072`). -/
def validateGroupTuning (t : GroupTuning) : Bool :=
  t.tickMs >= 10 && t.tickMs <= 5000 &&
  t.heartbeatIntervalTicks >= 1 && t.heartbeatIntervalTicks <= 1000 &&
  t.electionTimeoutMinTicks >= 3 * t.heartbeatIntervalTicks && t.electionTimeoutMinTicks <= 10000 &&
  t.electionTimeoutMaxTicks > t.electionTimeoutMinTicks && t.electionTimeoutMaxTicks <= 20000 &&
  t.snapshotThresholdEntries >= 16 && t.snapshotThresholdEntries <= 1000000 &&
  t.maxEntriesPerAppend >= 1 && t.maxEntriesPerAppend <= 4096 &&
  t.maxAppendBytes >= 1024 && t.maxAppendBytes <= 1048576 &&
  t.snapshotChunkBytes >= 256 && t.snapshotChunkBytes <= 131072

/-- Pure live Raft group tuning update at committed `commitIndex`.
Invalid bounds are rejected deterministically without mutating `state.tuning`. -/
def applyGroupTune
    (state : CoordState)
    (commitIndex : Nat)
    (tuning : GroupTuning) : CoordState × GroupTuneOutcome :=
  if validateGroupTuning tuning then
    ({ state with lastAppliedIndex := commitIndex, tuning := tuning }, .applied)
  else
    ({ state with lastAppliedIndex := commitIndex }, .invalidTuning)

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
    (presentedToken stampedTick : Nat) (t : TaskEntry)
    (hfind : state.tasks.find? (fun x => x.taskId == taskId) = some t)
    (hclaimed : t.status = .claimed)
    (hneq : t.fencingToken ≠ presentedToken) :
    let res := applyTaskAck state commitIndex taskId workerDid presentedToken stampedTick result
    res.2 = .staleToken ∧ res.1.tasks = state.tasks := by
  unfold applyTaskAck
  have hbne : (t.fencingToken != presentedToken) = true := by
    simp [bne_iff_ne, hneq]
  simp [hfind, hclaimed, hbne]

theorem task_ack_rejects_expired_lease
    (state : CoordState) (commitIndex : Nat) (taskId workerDid result : String)
    (presentedToken stampedTick : Nat) (t : TaskEntry)
    (hfind : state.tasks.find? (fun x => x.taskId == taskId) = some t)
    (hclaimed : t.status = .claimed)
    (hexp : t.leaseExpiresAtTick ≤ advanceClock state.clockTick stampedTick) :
    let res := applyTaskAck state commitIndex taskId workerDid presentedToken stampedTick result
    res.2 = .staleToken ∧ res.1.tasks = state.tasks := by
  unfold applyTaskAck
  have hle : (t.leaseExpiresAtTick <= advanceClock state.clockTick stampedTick) = true := by
    simp [hexp]
  simp [hfind, hclaimed, hle]

theorem task_fail_rejects_expired_lease
    (state : CoordState) (commitIndex : Nat) (taskId workerDid err : String)
    (presentedToken stampedTick : Nat) (t : TaskEntry)
    (hfind : state.tasks.find? (fun x => x.taskId == taskId) = some t)
    (hclaimed : t.status = .claimed)
    (hexp : t.leaseExpiresAtTick ≤ advanceClock state.clockTick stampedTick) :
    let res := applyTaskFail state commitIndex taskId workerDid presentedToken stampedTick err
    res.2 = .staleToken ∧ res.1.tasks = state.tasks := by
  unfold applyTaskFail
  have hle : (t.leaseExpiresAtTick <= advanceClock state.clockTick stampedTick) = true := by
    simp [hexp]
  simp [hfind, hclaimed, hle]

theorem lock_renew_rejects_stale_token
    (state : CoordState) (commitIndex : Nat) (name holderDid : String)
    (presentedToken ttlTicks stampedTick : Nat) (l : LeaseEntry)
    (hfind : state.leases.find? (fun x => x.name == name) = some l)
    (hneq : l.fencingToken ≠ presentedToken) :
    let res := applyLockRenew state commitIndex name holderDid presentedToken ttlTicks stampedTick
    res.2 = .notHolderOrStaleToken ∧ res.1.leases = state.leases := by
  unfold applyLockRenew
  have hbne : (l.fencingToken != presentedToken) = true := by
    simp [bne_iff_ne, hneq]
  simp [hfind, hbne]

theorem default_tuning_valid : validateGroupTuning GroupTuning.default = true := by
  decide

theorem valid_tuning_preserves_liveness_invariants (t : GroupTuning)
    (h : validateGroupTuning t = true) :
    t.tickMs ≥ 10 ∧
    t.heartbeatIntervalTicks ≥ 1 ∧
    t.electionTimeoutMinTicks ≥ 3 * t.heartbeatIntervalTicks ∧
    t.electionTimeoutMaxTicks > t.electionTimeoutMinTicks ∧
    t.snapshotChunkBytes ≥ 256 ∧
    t.snapshotChunkBytes ≤ 131072 := by
  unfold validateGroupTuning at h
  simp only [Bool.and_eq_true, decide_eq_true_eq] at h
  omega

theorem group_tune_rejects_invalid_preserves_tuning
    (state : CoordState) (commitIndex : Nat) (t : GroupTuning)
    (h : validateGroupTuning t = false) :
    let res := applyGroupTune state commitIndex t
    res.2 = .invalidTuning ∧ res.1.tuning = state.tuning := by
  unfold applyGroupTune
  simp [h]

theorem group_tune_applies_valid
    (state : CoordState) (commitIndex : Nat) (t : GroupTuning)
    (h : validateGroupTuning t = true) :
    let res := applyGroupTune state commitIndex t
    res.2 = .applied ∧ res.1.tuning = t ∧ res.1.lastAppliedIndex = commitIndex := by
  unfold applyGroupTune
  simp [h]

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
  let sHighTok := { s1 with maxFencingToken := 100 }
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 5, name := "deploy", holderDid := "did:key:A", ttlTicks := 10, nowTick := 100 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 105 }
      , -- Regressed stampedTick (50 < clockTick 100) clamps to 100 and stays blocked
        { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 50 }
      , { state := s1, commitIndex := 7, name := "deploy", holderDid := "did:key:B", ttlTicks := 10, nowTick := 110 }
      , -- Exercises `nextToken` `maxToken + 1` branch when commitIndex <= maxFencingToken
        { state := sHighTok, commitIndex := 8, name := "deploy", holderDid := "did:key:C", ttlTicks := 10, nowTick := 120 }
      ]
  , model := fun i =>
      let (newState, outcome, fencingToken) :=
        applyLockAcquire i.state i.commitIndex i.name i.holderDid i.ttlTicks i.nowTick
      { outcome, fencingToken, newState }
  }

structure LockRenewInput where
  state : CoordState
  commitIndex : Nat
  name : String
  holderDid : String
  fencingToken : Nat
  ttlTicks : Nat
  stampedTick : Nat
  deriving Repr, ToJson

structure LockSimpleResult where
  outcome : LeaseOutcome
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def lockRenewFamily : Conformance.Family LockRenewInput LockSimpleResult :=
  let (s1, _, tok1) := applyLockAcquire CoordState.empty 5 "deploy" "did:key:A" 10 100
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 6, name := "deploy", holderDid := "did:key:A", fencingToken := 1, ttlTicks := 10, stampedTick := 105 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:A", fencingToken := tok1, ttlTicks := 20, stampedTick := 105 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:B", fencingToken := tok1, ttlTicks := 20, stampedTick := 105 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:A", fencingToken := tok1, ttlTicks := 20, stampedTick := 110 }
      ]
  , model := fun i =>
      let (newState, outcome) :=
        applyLockRenew i.state i.commitIndex i.name i.holderDid i.fencingToken i.ttlTicks i.stampedTick
      { outcome, newState }
  }

structure LockReleaseInput where
  state : CoordState
  commitIndex : Nat
  name : String
  holderDid : String
  fencingToken : Nat
  deriving Repr, ToJson

@[conformance_family]
def lockReleaseFamily : Conformance.Family LockReleaseInput LockSimpleResult :=
  let (s1, _, tok1) := applyLockAcquire CoordState.empty 5 "deploy" "did:key:A" 10 100
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 6, name := "deploy", holderDid := "did:key:A", fencingToken := 1 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:A", fencingToken := tok1 }
      , { state := s1, commitIndex := 6, name := "deploy", holderDid := "did:key:A", fencingToken := tok1 + 1 }
      ]
  , model := fun i =>
      let (newState, outcome) :=
        applyLockRelease i.state i.commitIndex i.name i.holderDid i.fencingToken
      { outcome, newState }
  }

structure TaskEnqueueInput where
  state : CoordState
  commitIndex : Nat
  taskId : String
  queue : String
  payload : String
  deriving Repr, ToJson

structure TaskSimpleResult where
  outcome : TaskOutcome
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def taskEnqueueFamily : Conformance.Family TaskEnqueueInput TaskSimpleResult :=
  let (s1, _) := applyTaskEnqueue CoordState.empty 1 "job-1" "amygdala" "{}"
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 1, taskId := "job-1", queue := "amygdala", payload := "{}" }
      , { state := s1, commitIndex := 2, taskId := "job-1", queue := "amygdala", payload := "{}" }
      , { state := s1, commitIndex := 2, taskId := "job-2", queue := "amygdala", payload := "{\"n\":2}" }
      ]
  , model := fun i =>
      let (newState, outcome) := applyTaskEnqueue i.state i.commitIndex i.taskId i.queue i.payload
      { outcome, newState }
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
  let (s1b, _) := applyTaskEnqueue s1 2 "amygdala-2" "jobs" "index"
  let (s2, _, _, _) := applyTaskClaim s1 2 "jobs" "did:key:worker1" 10 100
  let (s2b, _, _, _) := applyTaskClaim s1b 3 "jobs" "did:key:worker1" 10 100
  { inputs :=
      [ -- Empty queue returns empty
        { state := CoordState.empty, commitIndex := 1, queue := "jobs", workerDid := "did:key:w1", ttlTicks := 10, stampedTick := 100 }
      , -- Pending task is claimed with token = 2
        { state := s1, commitIndex := 2, queue := "jobs", workerDid := "did:key:worker1", ttlTicks := 10, stampedTick := 100 }
      , -- Active claimed task cannot be double-claimed before expiry (105 < 110)
        { state := s2, commitIndex := 3, queue := "jobs", workerDid := "did:key:worker2", ttlTicks := 10, stampedTick := 105 }
      , -- Regressed stampedTick (50 < 100) clamps to 100 and stays blocked
        { state := s2, commitIndex := 3, queue := "jobs", workerDid := "did:key:worker2", ttlTicks := 10, stampedTick := 50 }
      , -- Expired claimed task (110 >= 110) is reclaimed by worker2 with strictly higher token
        { state := s2, commitIndex := 4, queue := "jobs", workerDid := "did:key:worker2", ttlTicks := 10, stampedTick := 110 }
      , -- Skips active claimed task-1 to claim pending task-2 in FIFO order (plus maxToken + 1 branch!)
        { state := { s2b with maxFencingToken := 99 }, commitIndex := 5, queue := "jobs", workerDid := "did:key:worker2", ttlTicks := 10, stampedTick := 105 }
      ]
  , model := fun i =>
      let (newState, outcome, taskId, fencingToken) :=
        applyTaskClaim i.state i.commitIndex i.queue i.workerDid i.ttlTicks i.stampedTick
      { outcome, taskId, fencingToken, newState }
  }

structure TaskAckInput where
  state : CoordState
  commitIndex : Nat
  taskId : String
  workerDid : String
  fencingToken : Nat
  stampedTick : Nat
  result : String
  deriving Repr, ToJson

@[conformance_family]
def taskAckFamily : Conformance.Family TaskAckInput TaskSimpleResult :=
  let (s1, _) := applyTaskEnqueue CoordState.empty 1 "job-1" "jobs" "p"
  let (s2, _, _, tok1) := applyTaskClaim s1 2 "jobs" "did:key:w1" 10 100
  let (sDone, _) := applyTaskAck s2 3 "job-1" "did:key:w1" tok1 105 "ok"
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := 1, stampedTick := 105, result := "ok" }
      , -- Valid ack before expiry
        { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 105, result := "ok" }
      , -- Stale token rejected
        { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1 + 1, stampedTick := 105, result := "bad" }
      , -- Expired lease at stampedTick = 110 rejected even when state.clockTick was still 100!
        { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 110, result := "late" }
      , -- Already terminal rejected
        { state := sDone, commitIndex := 4, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 106, result := "dup" }
      ]
  , model := fun i =>
      let (newState, outcome) :=
        applyTaskAck i.state i.commitIndex i.taskId i.workerDid i.fencingToken i.stampedTick i.result
      { outcome, newState }
  }

structure TaskNackInput where
  state : CoordState
  commitIndex : Nat
  taskId : String
  workerDid : String
  fencingToken : Nat
  stampedTick : Nat
  deriving Repr, ToJson

@[conformance_family]
def taskNackFamily : Conformance.Family TaskNackInput TaskSimpleResult :=
  let (s1, _) := applyTaskEnqueue CoordState.empty 1 "job-1" "jobs" "p"
  let (s2, _, _, tok1) := applyTaskClaim s1 2 "jobs" "did:key:w1" 10 100
  { inputs :=
      [ { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 105 }
      , { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 110 }
      , { state := s1, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := 1, stampedTick := 105 }
      ]
  , model := fun i =>
      let (newState, outcome) :=
        applyTaskNack i.state i.commitIndex i.taskId i.workerDid i.fencingToken i.stampedTick
      { outcome, newState }
  }

structure TaskHeartbeatInput where
  state : CoordState
  commitIndex : Nat
  taskId : String
  workerDid : String
  fencingToken : Nat
  ttlTicks : Nat
  stampedTick : Nat
  deriving Repr, ToJson

structure TaskHeartbeatResult where
  outcome : TaskOutcome
  expiresAtTick : Nat
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def taskHeartbeatFamily : Conformance.Family TaskHeartbeatInput TaskHeartbeatResult :=
  let (s1, _) := applyTaskEnqueue CoordState.empty 1 "job-1" "jobs" "p"
  let (s2, _, _, tok1) := applyTaskClaim s1 2 "jobs" "did:key:w1" 10 100
  let (sDone, _) := applyTaskAck s2 3 "job-1" "did:key:w1" tok1 105 "ok"
  { inputs :=
      [ { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, ttlTicks := 20, stampedTick := 105 }
      , { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, ttlTicks := 20, stampedTick := 110 }
      , { state := sDone, commitIndex := 4, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, ttlTicks := 20, stampedTick := 106 }
      ]
  , model := fun i =>
      let (newState, outcome, expiresAtTick) :=
        applyTaskHeartbeat i.state i.commitIndex i.taskId i.workerDid i.fencingToken i.ttlTicks i.stampedTick
      { outcome, expiresAtTick, newState }
  }

structure TaskFailInput where
  state : CoordState
  commitIndex : Nat
  taskId : String
  workerDid : String
  fencingToken : Nat
  stampedTick : Nat
  error : String
  deriving Repr, ToJson

@[conformance_family]
def taskFailFamily : Conformance.Family TaskFailInput TaskSimpleResult :=
  let (s1, _) := applyTaskEnqueue CoordState.empty 1 "job-1" "jobs" "p"
  let (s2, _, _, tok1) := applyTaskClaim s1 2 "jobs" "did:key:w1" 10 100
  { inputs :=
      [ { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 105, error := "err" }
      , { state := s2, commitIndex := 3, taskId := "job-1", workerDid := "did:key:w1", fencingToken := tok1, stampedTick := 110, error := "late" }
      ]
  , model := fun i =>
      let (newState, outcome) :=
        applyTaskFail i.state i.commitIndex i.taskId i.workerDid i.fencingToken i.stampedTick i.error
      { outcome, newState }
  }

structure BarrierArriveInput where
  state : CoordState
  commitIndex : Nat
  name : String
  participantDid : String
  payload : String
  requiredCount : Nat
  deriving Repr, ToJson

structure BarrierArriveResult where
  released : Bool
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def barrierArriveFamily : Conformance.Family BarrierArriveInput BarrierArriveResult :=
  let (s1, _) := applyBarrierArrive CoordState.empty 1 "sync" "did:key:A" "ok" 2
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 1, name := "sync", participantDid := "did:key:A", payload := "ok", requiredCount := 2 }
      , { state := s1, commitIndex := 2, name := "sync", participantDid := "did:key:A", payload := "dup", requiredCount := 2 }
      , { state := s1, commitIndex := 2, name := "sync", participantDid := "did:key:B", payload := "go", requiredCount := 2 }
      ]
  , model := fun i =>
      let (newState, released) :=
        applyBarrierArrive i.state i.commitIndex i.name i.participantDid i.payload i.requiredCount
      { released, newState }
  }

structure GroupTuneInput where
  state : CoordState
  commitIndex : Nat
  tuning : GroupTuning
  deriving Repr, ToJson

structure GroupTuneResult where
  outcome : GroupTuneOutcome
  newState : CoordState
  deriving Repr, ToJson

@[conformance_family]
def groupTuneFamily : Conformance.Family GroupTuneInput GroupTuneResult :=
  let fastTuning : GroupTuning :=
    { GroupTuning.default with
      tickMs := 25
      heartbeatIntervalTicks := 2
      electionTimeoutMinTicks := 6
      electionTimeoutMaxTicks := 12
      snapshotThresholdEntries := 32
      snapshotChunkBytes := 256 }
  let wanTuning : GroupTuning :=
    { GroupTuning.default with
      tickMs := 200
      heartbeatIntervalTicks := 3
      electionTimeoutMinTicks := 12
      electionTimeoutMaxTicks := 24
      snapshotThresholdEntries := 512
      maxEntriesPerAppend := 128
      maxAppendBytes := 65536
      snapshotChunkBytes := 65536 }
  let badElectionStorm : GroupTuning :=
    { GroupTuning.default with heartbeatIntervalTicks := 5, electionTimeoutMinTicks := 10, electionTimeoutMaxTicks := 20 }
  let badEqualBounds : GroupTuning :=
    { GroupTuning.default with electionTimeoutMinTicks := 10, electionTimeoutMaxTicks := 10 }
  let badTickTooFast : GroupTuning :=
    { GroupTuning.default with tickMs := 5 }
  let badChunkTooBig : GroupTuning :=
    { GroupTuning.default with snapshotChunkBytes := 262144 }
  let (s1, _) := applyGroupTune CoordState.empty 4 fastTuning
  { inputs :=
      [ { state := CoordState.empty, commitIndex := 4, tuning := fastTuning }
      , { state := s1, commitIndex := 5, tuning := wanTuning }
      , { state := s1, commitIndex := 6, tuning := badElectionStorm }
      , { state := s1, commitIndex := 7, tuning := badEqualBounds }
      , { state := s1, commitIndex := 8, tuning := badTickTooFast }
      , { state := s1, commitIndex := 9, tuning := badChunkTooBig }
      ]
  , model := fun i =>
      let (newState, outcome) := applyGroupTune i.state i.commitIndex i.tuning
      { outcome, newState }
  }

end CoordinationSM
