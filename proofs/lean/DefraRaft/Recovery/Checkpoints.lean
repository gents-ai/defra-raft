import Lean
import DefraRaft.Conformance.Family
import DefraRaft.StateMachine.Coordination

/-! Formal model of DAG-anchored Raft checkpoints and fence-safe quorum-loss
recovery:
- `inspectCheckpoints`: analyzes surviving DefraDB Merkle-DAG checkpoints to
  distinguish a linear dominant head (safe single-branch recovery, no blind
  surgery) from a forked lineage (exposing all divergent heads and their
  lowest common ancestor).
- `reconcileForkedState`: deterministically merges two accidentally-forked
  recovery branches while strictly raising the fencing floor above both
  branches, invalidating all pre-fork exclusive leases and active task claims,
  preserving every task from both sides, and surfacing true divergences as
  explicit conflict records. -/

namespace DefraRaft.Recovery

open Lean
open CoordinationSM

structure CheckpointNode where
  checkpointId : String
  parentIds : List String
  term : Nat
  lastIndex : Nat
  stateSha256 : String
  deriving Repr, DecidableEq, BEq, ToJson

inductive LineageKind where
  | empty
  | linear
  | forked
  deriving Repr, DecidableEq, BEq, ToJson

structure LineageReport where
  kind : LineageKind
  headIds : List String
  lcaId : Option String
  deriving Repr, DecidableEq, BEq, ToJson

structure KvConflict where
  key : String
  valueA : String
  versionA : Nat
  valueB : String
  versionB : Nat
  deriving Repr, DecidableEq, BEq, ToJson

structure TaskConflict where
  taskId : String
  statusA : TaskStatus
  resultA : String
  statusB : TaskStatus
  resultB : String
  deriving Repr, DecidableEq, BEq, ToJson

structure ReconcileResult where
  merged : CoordState
  kvConflicts : List KvConflict
  taskConflicts : List TaskConflict
  invalidatedLeaseCount : Nat
  deriving Repr, DecidableEq, BEq, ToJson

def findCheckpoint (nodes : List CheckpointNode) (id : String) : Option CheckpointNode :=
  nodes.find? (fun n => n.checkpointId == id)

def ancestorsBfs : Nat → List CheckpointNode → List String → List String → List String
  | 0, _, _, acc => acc
  | _, _, [], acc => acc
  | fuel + 1, nodes, cur :: rest, acc =>
      if acc.contains cur then
        ancestorsBfs fuel nodes rest acc
      else
        let ps := match findCheckpoint nodes cur with
          | none => []
          | some node => node.parentIds
        ancestorsBfs fuel nodes (rest ++ ps) (acc ++ [cur])

def ancestors (nodes : List CheckpointNode) (id : String) : List String :=
  ancestorsBfs (nodes.length * 4 + 4) nodes [id] []

def findLca (nodes : List CheckpointNode) (headA headB : String) : Option String :=
  let ancB := ancestors nodes headB
  (ancestors nodes headA).find? (fun id => ancB.contains id)

def sortStrings (xs : List String) : List String :=
  (xs.toArray.qsort (fun a b => a < b)).toList

def dedupSortedStrings : List String → List String
  | [] => []
  | [x] => [x]
  | x :: y :: rest =>
      if x == y then dedupSortedStrings (y :: rest)
      else x :: dedupSortedStrings (y :: rest)

def uniqueSortedStrings (xs : List String) : List String :=
  dedupSortedStrings (sortStrings xs)

def dagHeadIds (nodes : List CheckpointNode) : List String :=
  let allIds := uniqueSortedStrings (nodes.map (fun n => n.checkpointId))
  let referencedParents := nodes.flatMap (fun n => n.parentIds)
  allIds.filter (fun id => !(referencedParents.contains id))

def inspectCheckpoints (nodes : List CheckpointNode) : LineageReport :=
  match dagHeadIds nodes with
  | [] =>
      match nodes with
      | [] => { kind := .empty, headIds := [], lcaId := none }
      | _ => { kind := .forked, headIds := uniqueSortedStrings (nodes.map (fun n => n.checkpointId)), lcaId := none }
  | [head] => { kind := .linear, headIds := [head], lcaId := none }
  | h1 :: h2 :: rest => { kind := .forked, headIds := h1 :: h2 :: rest, lcaId := findLca nodes h1 h2 }

theorem inspectCheckpoints_empty :
    inspectCheckpoints [] = { kind := .empty, headIds := [], lcaId := none } := rfl

theorem findLca_is_common_ancestor
    (nodes : List CheckpointNode) (a b lca : String)
    (h : findLca nodes a b = some lca) :
    lca ∈ ancestors nodes a ∧ lca ∈ ancestors nodes b := by
  unfold findLca at h
  have hmem := List.mem_of_find?_eq_some h
  have hpred := List.find?_some h
  exact ⟨hmem, List.mem_of_elem_eq_true hpred⟩

theorem inspectCheckpoints_linear_implies_single_head
    (nodes : List CheckpointNode) (head : String)
    (h : inspectCheckpoints nodes = { kind := .linear, headIds := [head], lcaId := none }) :
    dagHeadIds nodes = [head] := by
  unfold inspectCheckpoints at h
  cases hdag : dagHeadIds nodes with
  | nil =>
      rw [hdag] at h
      cases nodes <;> simp at h
  | cons x xs =>
      rw [hdag] at h
      cases xs with
      | nil =>
          simp at h
          subst h
          rfl
      | cons y ys =>
          simp at h

theorem inspectCheckpoints_forked_ge_two_heads
    (nodes : List CheckpointNode) (hs : List String) (lca : Option String)
    (h : inspectCheckpoints nodes = { kind := .forked, headIds := hs, lcaId := lca })
    (hnonempty : dagHeadIds nodes ≠ []) :
    hs.length ≥ 2 := by
  unfold inspectCheckpoints at h
  cases hdag : dagHeadIds nodes with
  | nil => exact absurd hdag hnonempty
  | cons x xs =>
      rw [hdag] at h
      cases xs with
      | nil => simp at h
      | cons y ys =>
          simp at h
          rcases h with ⟨rfl, _⟩
          simp

private def findKv (xs : List KvEntry) (k : String) : Option KvEntry :=
  xs.find? (fun e => e.key == k)

private def findTask (xs : List TaskEntry) (tid : String) : Option TaskEntry :=
  xs.find? (fun t => t.taskId == tid)

private def isTerminalTask (s : TaskStatus) : Bool :=
  match s with
  | .completed | .failed => true
  | .pending | .claimed => false

private def requeueTask (t : TaskEntry) (attempts : Nat) : TaskEntry :=
  { t with
    status := .pending
    holderDid := none
    fencingToken := 0
    leaseExpiresAtTick := 0
    attempts := attempts
    result := "" }

private def reconcileKvKey
    (lcaKv aKv bKv : List KvEntry) (k : String) :
    Option KvEntry × Option KvConflict :=
  let oL := findKv lcaKv k
  let oA := findKv aKv k
  let oB := findKv bKv k
  if oA == oB then
    (oA, none)
  else
    match oL with
    | some _ =>
        if oA == oL then
          (oB, none)
        else if oB == oL then
          (oA, none)
        else
          match oA, oB with
          | some ea, some eb =>
              let chosenVal := if eb.version > ea.version then eb.value else ea.value
              let bumped := Nat.max ea.version eb.version + 1
              ( some { key := k, value := chosenVal, version := bumped }
              , some { key := k, valueA := ea.value, versionA := ea.version, valueB := eb.value, versionB := eb.version } )
          | some ea, none =>
              ( some { ea with version := ea.version + 1 }
              , some { key := k, valueA := ea.value, versionA := ea.version, valueB := "", versionB := 0 } )
          | none, some eb =>
              ( some { eb with version := eb.version + 1 }
              , some { key := k, valueA := "", versionA := 0, valueB := eb.value, versionB := eb.version } )
          | none, none => (none, none)
    | none =>
        match oA, oB with
        | some ea, none => (some ea, none)
        | none, some eb => (some eb, none)
        | some ea, some eb =>
            if ea.value == eb.value then
              (some { key := k, value := ea.value, version := Nat.max ea.version eb.version }, none)
            else
              let chosenVal := if eb.version > ea.version then eb.value else ea.value
              let bumped := Nat.max ea.version eb.version + 1
              ( some { key := k, value := chosenVal, version := bumped }
              , some { key := k, valueA := ea.value, versionA := ea.version, valueB := eb.value, versionB := eb.version } )
        | none, none => (none, none)

private def reconcileTaskPair
    (oA oB : Option TaskEntry) : Option TaskEntry × Option TaskConflict :=
  match oA, oB with
  | none, none => (none, none)
  | some ta, none =>
      if isTerminalTask ta.status then (some ta, none)
      else (some (requeueTask ta ta.attempts), none)
  | none, some tb =>
      if isTerminalTask tb.status then (some tb, none)
      else (some (requeueTask tb tb.attempts), none)
  | some ta, some tb =>
      let maxAtt := Nat.max ta.attempts tb.attempts
      match isTerminalTask ta.status, isTerminalTask tb.status with
      | true, true =>
          if ta.status == tb.status && ta.result == tb.result then
            (some { ta with attempts := maxAtt }, none)
          else
            ( some { ta with attempts := maxAtt }
            , some { taskId := ta.taskId
                   , statusA := ta.status
                   , resultA := ta.result
                   , statusB := tb.status
                   , resultB := tb.result } )
      | true, false => (some { ta with attempts := maxAtt }, none)
      | false, true => (some { tb with attempts := maxAtt }, none)
      | false, false => (some (requeueTask ta maxAtt), none)

private def reconcileKvList
    (lcaKv aKv bKv : List KvEntry) : List KvEntry × List KvConflict :=
  let keys := uniqueSortedStrings (aKv.map (·.key) ++ bKv.map (·.key))
  keys.foldr
    (fun k (accKv, accConf) =>
      let (mEntry, mConf) := reconcileKvKey lcaKv aKv bKv k
      let accKv' := match mEntry with | some e => e :: accKv | none => accKv
      let accConf' := match mConf with | some c => c :: accConf | none => accConf
      (accKv', accConf'))
    ([], [])

private def reconcileTaskList
    (aTasks bTasks : List TaskEntry) : List TaskEntry × List TaskConflict :=
  let tids := uniqueSortedStrings (aTasks.map (·.taskId) ++ bTasks.map (·.taskId))
  tids.foldr
    (fun tid (accTasks, accConf) =>
      let (mTask, mConf) := reconcileTaskPair (findTask aTasks tid) (findTask bTasks tid)
      let accTasks' := match mTask with | some t => t :: accTasks | none => accTasks
      let accConf' := match mConf with | some c => c :: accConf | none => accConf
      (accTasks', accConf'))
    ([], [])

private def ensureValidTuning (t : GroupTuning) : GroupTuning :=
  if validateGroupTuning t then t else GroupTuning.default

private def reconcileTuning
    (lca : Option CoordState) (a b : GroupTuning) : GroupTuning :=
  let chosen :=
    if a == b then a
    else match lca with
      | some l =>
          if a == l.tuning then b
          else if b == l.tuning then a
          else a
      | none => a
  ensureValidTuning chosen

def reconcileForkedState
    (lca : Option CoordState) (branchA branchB : CoordState) : ReconcileResult :=
  let lcaKv := match lca with | some s => s.kv | none => []
  let (mergedKv, kvConflicts) := reconcileKvList lcaKv branchA.kv branchB.kv
  let (mergedTasks, taskConflicts) := reconcileTaskList branchA.tasks branchB.tasks
  let invalidatedLeaseCount :=
    (uniqueSortedStrings (branchA.leases.map (·.name) ++ branchB.leases.map (·.name))).length
  let merged : CoordState :=
    { lastAppliedIndex := 0
    , clockTick := Nat.max branchA.clockTick branchB.clockTick
    , maxFencingToken := Nat.max branchA.maxFencingToken branchB.maxFencingToken + 1
    , tuning := reconcileTuning lca branchA.tuning branchB.tuning
    , kv := mergedKv
    , leases := []
    , barriers := []
    , votes := []
    , tasks := mergedTasks
    , dedup := [] }
  { merged := merged
  , kvConflicts := kvConflicts
  , taskConflicts := taskConflicts
  , invalidatedLeaseCount := invalidatedLeaseCount }

private theorem ensureValidTuning_valid (t : GroupTuning) :
    validateGroupTuning (ensureValidTuning t) = true := by
  unfold ensureValidTuning
  by_cases h : validateGroupTuning t = true
  · simp [h]
  · simp [h, default_tuning_valid]

theorem reconcile_tuning_always_valid
    (lca : Option CoordState) (a b : CoordState) :
    validateGroupTuning (reconcileForkedState lca a b).merged.tuning = true := by
  unfold reconcileForkedState reconcileTuning
  exact ensureValidTuning_valid _

theorem reconcile_strictly_raises_fencing_floor
    (lca : Option CoordState) (a b : CoordState) :
    (reconcileForkedState lca a b).merged.maxFencingToken > a.maxFencingToken ∧
    (reconcileForkedState lca a b).merged.maxFencingToken > b.maxFencingToken := by
  unfold reconcileForkedState
  dsimp
  simp only [Nat.max_def]
  split <;> omega

theorem reconcile_clock_monotonic
    (lca : Option CoordState) (a b : CoordState) :
    (reconcileForkedState lca a b).merged.clockTick ≥ a.clockTick ∧
    (reconcileForkedState lca a b).merged.clockTick ≥ b.clockTick := by
  unfold reconcileForkedState
  dsimp
  simp only [Nat.max_def]
  split <;> omega

theorem reconcile_invalidates_all_pre_fork_leases
    (lca : Option CoordState) (a b : CoordState) :
    (reconcileForkedState lca a b).merged.leases = [] := rfl

private theorem reconcileTaskPair_not_claimed
    (oA oB : Option TaskEntry) (t : TaskEntry) (c : Option TaskConflict)
    (h : reconcileTaskPair oA oB = (some t, c)) :
    t.status ≠ .claimed := by
  cases oA with
  | none =>
      cases oB with
      | none => simp [reconcileTaskPair] at h
      | some tb =>
          unfold reconcileTaskPair at h
          cases hs : tb.status <;> simp [isTerminalTask, requeueTask, hs] at h
          · rcases h with ⟨rfl, _⟩; simp
          · rcases h with ⟨rfl, _⟩; simp
          · rcases h with ⟨rfl, _⟩; simp [hs]
          · rcases h with ⟨rfl, _⟩; simp [hs]
  | some ta =>
      cases oB with
      | none =>
          unfold reconcileTaskPair at h
          cases hs : ta.status <;> simp [isTerminalTask, requeueTask, hs] at h
          · rcases h with ⟨rfl, _⟩; simp
          · rcases h with ⟨rfl, _⟩; simp
          · rcases h with ⟨rfl, _⟩; simp [hs]
          · rcases h with ⟨rfl, _⟩; simp [hs]
      | some tb =>
          unfold reconcileTaskPair at h
          cases hsa : ta.status <;> cases hsb : tb.status <;>
            simp [isTerminalTask, requeueTask, hsa, hsb] at h
          all_goals
            try (rcases h with ⟨rfl, _⟩; simp)
            try (rcases h with ⟨rfl, _⟩; simp [hsa, hsb])
            try (split at h <;> (rcases h with ⟨rfl, _⟩; simp [hsa, hsb]))

private theorem foldr_reconcileTask_not_claimed
    (aTasks bTasks : List TaskEntry) (tids : List String)
    (t : TaskEntry)
    (hmem : t ∈ (tids.foldr
      (fun tid (accTasks, accConf) =>
        let (mTask, mConf) := reconcileTaskPair (findTask aTasks tid) (findTask bTasks tid)
        let accTasks' := match mTask with | some tk => tk :: accTasks | none => accTasks
        let accConf' := match mConf with | some c => c :: accConf | none => accConf
        (accTasks', accConf'))
      ([], [])).1) :
    t.status ≠ .claimed := by
  induction tids with
  | nil => simp at hmem
  | cons tid rest ih =>
      simp only [List.foldr_cons] at hmem
      cases hp : reconcileTaskPair (findTask aTasks tid) (findTask bTasks tid) with
      | mk mTask mConf =>
          rw [hp] at hmem
          cases mTask with
          | none =>
              simp at hmem
              exact ih hmem
          | some tk =>
              simp at hmem
              rcases hmem with rfl | htail
              · exact reconcileTaskPair_not_claimed _ _ _ _ hp
              · exact ih htail

theorem reconcile_no_active_claimed_tasks
    (lca : Option CoordState) (a b : CoordState) (t : TaskEntry)
    (hmem : t ∈ (reconcileForkedState lca a b).merged.tasks) :
    t.status ≠ .claimed := by
  unfold reconcileForkedState reconcileTaskList at hmem
  exact foldr_reconcileTask_not_claimed a.tasks b.tasks _ t hmem

-- Conformance families emitted directly to Rust (`crates/defra-raft-conformance`).

structure InspectCheckpointsInput where
  nodes : List CheckpointNode
  deriving Repr, DecidableEq, BEq, ToJson

private def cp (id : String) (parents : List String) (term idx : Nat) (sha : String) : CheckpointNode :=
  { checkpointId := id, parentIds := parents, term := term, lastIndex := idx, stateSha256 := sha }

@[conformance_family]
def recoveryInspectCheckpointsFamily : Conformance.Family InspectCheckpointsInput LineageReport :=
  { inputs :=
      [ { nodes := [] }
      , { nodes := [cp "cp-1" [] 1 10 "sha1"] }
      , { nodes := [cp "cp-1" [] 1 10 "sha1", cp "cp-2" ["cp-1"] 2 25 "sha2", cp "cp-3" ["cp-2"] 3 40 "sha3"] }
      -- Accidental dual force-recovery sharing LCA cp-2
      , { nodes :=
            [ cp "cp-1" [] 1 10 "sha1"
            , cp "cp-2" ["cp-1"] 2 25 "sha2"
            , cp "cp-3a" ["cp-2"] 3 30 "sha3a"
            , cp "cp-3b" ["cp-2"] 3 32 "sha3b" ] }
      -- Reconciled merge checkpoint joining both fork heads back into a single linear head!
      , { nodes :=
            [ cp "cp-1" [] 1 10 "sha1"
            , cp "cp-2" ["cp-1"] 2 25 "sha2"
            , cp "cp-3a" ["cp-2"] 3 30 "sha3a"
            , cp "cp-3b" ["cp-2"] 3 32 "sha3b"
            , cp "cp-4m" ["cp-3a", "cp-3b"] 4 32 "sha4m" ] }
      -- Deep asymmetric fork sharing LCA cp-1
      , { nodes :=
            [ cp "cp-1" [] 1 10 "sha1"
            , cp "cp-2a" ["cp-1"] 2 20 "sha2a"
            , cp "cp-3a" ["cp-2a"] 3 30 "sha3a"
            , cp "cp-2b" ["cp-1"] 2 18 "sha2b" ] }
      -- Disjoint roots with no common ancestor
      , { nodes := [cp "root-a" [] 1 5 "shaa", cp "root-b" [] 1 6 "shab"] } ]
  , model := fun i => inspectCheckpoints i.nodes }

structure ReconcileForkedStateInput where
  lca : Option CoordState
  branchA : CoordState
  branchB : CoordState
  deriving Repr, DecidableEq, BEq, ToJson

@[conformance_family]
def recoveryReconcileForkedStateFamily : Conformance.Family ReconcileForkedStateInput ReconcileResult :=
  let lcaBase : CoordState :=
    { CoordState.empty with
      clockTick := 100
      maxFencingToken := 4
      kv := [{ key := "cfg", value := "v1", version := 1 }, { key := "shared", value := "base", version := 1 }]
      tasks :=
        [ { taskId := "job-1", queue := "q", payload := "p1", status := .pending, holderDid := none, fencingToken := 0, leaseExpiresAtTick := 0, attempts := 0, result := "" }
        , { taskId := "job-2", queue := "q", payload := "p2", status := .pending, holderDid := none, fencingToken := 0, leaseExpiresAtTick := 0, attempts := 0, result := "" } ] }
  -- Case 1: Clean 3-way merge (branch A updates cfg & completes job-1; branch B updates shared & enqueues job-3; both hold leases)
  let branch1A : CoordState :=
    { lcaBase with
      clockTick := 150
      maxFencingToken := 7
      kv := [{ key := "cfg", value := "v2-a", version := 2 }, { key := "shared", value := "base", version := 1 }]
      leases := [{ name := "leader-lock", holderDid := "did:worker-a", fencingToken := 7, expiresAtTick := 500 }]
      tasks :=
        [ { taskId := "job-1", queue := "q", payload := "p1", status := .completed, holderDid := some "did:worker-a", fencingToken := 6, leaseExpiresAtTick := 400, attempts := 1, result := "ok-a" }
        , { taskId := "job-2", queue := "q", payload := "p2", status := .claimed, holderDid := some "did:worker-a", fencingToken := 7, leaseExpiresAtTick := 500, attempts := 1, result := "" } ] }
  let branch1B : CoordState :=
    { lcaBase with
      clockTick := 130
      maxFencingToken := 9
      kv := [{ key := "cfg", value := "v1", version := 1 }, { key := "shared", value := "updated-b", version := 2 }]
      leases := [{ name := "leader-lock", holderDid := "did:worker-b", fencingToken := 9, expiresAtTick := 600 }]
      tasks :=
        [ { taskId := "job-1", queue := "q", payload := "p1", status := .claimed, holderDid := some "did:worker-b", fencingToken := 8, leaseExpiresAtTick := 550, attempts := 1, result := "" }
        , { taskId := "job-2", queue := "q", payload := "p2", status := .claimed, holderDid := some "did:worker-b", fencingToken := 9, leaseExpiresAtTick := 600, attempts := 2, result := "" }
        , { taskId := "job-3", queue := "q", payload := "p3", status := .pending, holderDid := none, fencingToken := 0, leaseExpiresAtTick := 0, attempts := 0, result := "" } ] }
  -- Case 2: Dual conflict (both updated `cfg` differently AND both completed `job-1` with different results!)
  let branch2A : CoordState :=
    { lcaBase with
      clockTick := 200
      maxFencingToken := 10
      kv := [{ key := "cfg", value := "branch-a-val", version := 2 }]
      tasks :=
        [ { taskId := "job-1", queue := "q", payload := "p1", status := .completed, holderDid := some "did:a", fencingToken := 10, leaseExpiresAtTick := 400, attempts := 1, result := "res-a" } ] }
  let branch2B : CoordState :=
    { lcaBase with
      clockTick := 250
      maxFencingToken := 8
      kv := [{ key := "cfg", value := "branch-b-val", version := 3 }]
      tasks :=
        [ { taskId := "job-1", queue := "q", payload := "p1", status := .completed, holderDid := some "did:b", fencingToken := 8, leaseExpiresAtTick := 400, attempts := 2, result := "res-b" } ] }
  -- Case 3: No LCA, identical terminal outcome on job-1 + disjoint KV + claimed task only in B
  let branch3A : CoordState :=
    { CoordState.empty with
      clockTick := 50
      maxFencingToken := 3
      kv := [{ key := "only-a", value := "1", version := 1 }]
      tasks :=
        [ { taskId := "job-same", queue := "q", payload := "p", status := .completed, holderDid := some "did:a", fencingToken := 2, leaseExpiresAtTick := 100, attempts := 1, result := "same" } ] }
  let branch3B : CoordState :=
    { CoordState.empty with
      clockTick := 60
      maxFencingToken := 5
      kv := [{ key := "only-b", value := "2", version := 1 }]
      tasks :=
        [ { taskId := "job-same", queue := "q", payload := "p", status := .completed, holderDid := some "did:b", fencingToken := 4, leaseExpiresAtTick := 120, attempts := 1, result := "same" }
        , { taskId := "job-b-claimed", queue := "q", payload := "pb", status := .claimed, holderDid := some "did:b", fencingToken := 5, leaseExpiresAtTick := 120, attempts := 1, result := "" } ] }
  { inputs :=
      [ { lca := some lcaBase, branchA := branch1A, branchB := branch1B }
      , { lca := some lcaBase, branchA := branch2A, branchB := branch2B }
      , { lca := none, branchA := branch3A, branchB := branch3B } ]
  , model := fun i => reconcileForkedState i.lca i.branchA i.branchB }

end DefraRaft.Recovery
