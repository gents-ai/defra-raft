---- MODULE RecoverySafety ----
\* lean: none
\* crates: defra-raft-core, defra-raft-node
\* Models quorum-loss recovery & DAG-anchored checkpoint lineage corresponding
\* to Lean owners DefraRaft.Recovery.inspectCheckpoints and
\* DefraRaft.Recovery.reconcileForkedState.
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
  Workers,
  MaxToken,
  BugBlindOverwrite,
  BugKeepOldTokenFloor

VARIABLES
  phase,             \* "normal" | "forked" | "reconciled"
  dagNodes,          \* set of checkpoint IDs synced via DefraDB Merkle-DAG
  dagParent,         \* function cp -> parent cp or "none"
  baseTok,
  tokA,
  tokB,
  wroteA,            \* branch A committed a distinct task ("task-a")
  wroteB,            \* branch B committed a distinct task ("task-b")
  leaseHolderA,      \* "none" or w \in Workers
  leaseTokA,
  leaseHolderB,      \* "none" or w \in Workers
  leaseTokB,
  zombieTokens,      \* set of <<w, tok>> issued before reconciliation (both branches)
  forkDetected,
  preservedTasks,    \* subset of {"task-a", "task-b"} present after reconcile
  postMaxToken,
  postLeaseHolder,
  postLeaseTok,
  zombieSucceeded

vars == <<phase, dagNodes, dagParent, baseTok, tokA, tokB, wroteA, wroteB,
          leaseHolderA, leaseTokA, leaseHolderB, leaseTokB, zombieTokens,
          forkDetected, preservedTasks, postMaxToken, postLeaseHolder,
          postLeaseTok, zombieSucceeded>>

Max2(x, y) == IF x >= y THEN x ELSE y

DagHeads ==
  { id \in dagNodes : ~\E c \in dagNodes : dagParent[c] = id }

Init ==
  /\ phase = "normal"
  /\ dagNodes = {"cp-base"}
  /\ dagParent = [x \in {"cp-base"} |-> "none"]
  /\ baseTok = 1
  /\ tokA = 0
  /\ tokB = 0
  /\ wroteA = FALSE
  /\ wroteB = FALSE
  /\ leaseHolderA = "none"
  /\ leaseTokA = 0
  /\ leaseHolderB = "none"
  /\ leaseTokB = 0
  /\ zombieTokens = {}
  /\ forkDetected = FALSE
  /\ preservedTasks = {}
  /\ postMaxToken = 0
  /\ postLeaseHolder = "none"
  /\ postLeaseTok = 0
  /\ zombieSucceeded = FALSE

\* Pre-partition normal work advancing the base fencing floor before quorum loss.
NormalProgress(w) ==
  /\ phase = "normal"
  /\ baseTok < MaxToken
  /\ baseTok' = baseTok + 1
  /\ zombieTokens' = zombieTokens \cup {<<w, baseTok + 1>>}
  /\ UNCHANGED <<phase, dagNodes, dagParent, tokA, tokB, wroteA, wroteB,
                 leaseHolderA, leaseTokA, leaseHolderB, leaseTokB,
                 forkDetected, preservedTasks, postMaxToken, postLeaseHolder,
                 postLeaseTok, zombieSucceeded>>

\* Catastrophic quorum loss followed by accidental dual force-recovery on two
\* disconnected minorities, each anchoring its own checkpoint child of cp-base.
SplitForceRecover ==
  /\ phase = "normal"
  /\ phase' = "forked"
  /\ tokA' = baseTok
  /\ tokB' = baseTok
  /\ dagNodes' = dagNodes \cup {"cp-a", "cp-b"}
  /\ dagParent' = [x \in (dagNodes \cup {"cp-a", "cp-b"}) |->
                     IF x = "cp-a" \/ x = "cp-b" THEN "cp-base" ELSE dagParent[x]]
  /\ UNCHANGED <<baseTok, wroteA, wroteB, leaseHolderA, leaseTokA,
                 leaseHolderB, leaseTokB, zombieTokens, forkDetected,
                 preservedTasks, postMaxToken, postLeaseHolder, postLeaseTok,
                 zombieSucceeded>>

\* Independent progress on Branch A (acquires lease and enqueues task-a).
BranchAWork(w) ==
  /\ phase = "forked"
  /\ tokA < MaxToken
  /\ tokA' = tokA + 1
  /\ wroteA' = TRUE
  /\ leaseHolderA' = w
  /\ leaseTokA' = tokA + 1
  /\ zombieTokens' = zombieTokens \cup {<<w, tokA + 1>>}
  /\ UNCHANGED <<phase, dagNodes, dagParent, baseTok, tokB, wroteB,
                 leaseHolderB, leaseTokB, forkDetected, preservedTasks,
                 postMaxToken, postLeaseHolder, postLeaseTok, zombieSucceeded>>

\* Independent progress on Branch B (acquires lease and enqueues task-b).
BranchBWork(w) ==
  /\ phase = "forked"
  /\ tokB < MaxToken
  /\ tokB' = tokB + 1
  /\ wroteB' = TRUE
  /\ leaseHolderB' = w
  /\ leaseTokB' = tokB + 1
  /\ zombieTokens' = zombieTokens \cup {<<w, tokB + 1>>}
  /\ UNCHANGED <<phase, dagNodes, dagParent, baseTok, tokA, wroteA,
                 leaseHolderA, leaseTokA, forkDetected, preservedTasks,
                 postMaxToken, postLeaseHolder, postLeaseTok, zombieSucceeded>>

\* Partition heals: DefraDB Merkle-DAG syncs {"cp-base", "cp-a", "cp-b"} and
\* recovery inspects DagHeads and runs fence-safe reconciliation.
ReconcileFromDag ==
  /\ phase = "forked"
  /\ phase' = "reconciled"
  /\ IF BugBlindOverwrite THEN
       \* Blind etcd-style overwrite: picks Branch B without inspecting DAG heads,
       \* silently dropping Branch A's tasks and not marking the fork.
       /\ forkDetected' = FALSE
       /\ preservedTasks' = IF wroteB THEN {"task-b"} ELSE {}
     ELSE
       /\ forkDetected' = (Cardinality(DagHeads) >= 2)
       /\ preservedTasks' =
            (IF wroteA THEN {"task-a"} ELSE {}) \cup
            (IF wroteB THEN {"task-b"} ELSE {})
  /\ IF BugKeepOldTokenFloor THEN
       \* Buggy recovery: forgets to raise token floor strictly above both branches
       \* and carries over Branch B's pre-fork lease holder/token.
       /\ postMaxToken' = tokB
       /\ postLeaseHolder' = leaseHolderB
       /\ postLeaseTok' = leaseTokB
     ELSE
       \* Lean owner `reconcileForkedState`: strictly raises floor above both
       \* branches and invalidates all pre-fork leases.
       /\ postMaxToken' = Max2(tokA, tokB) + 1
       /\ postLeaseHolder' = "none"
       /\ postLeaseTok' = 0
  /\ dagNodes' = dagNodes \cup {"cp-merged"}
  /\ dagParent' = [x \in (dagNodes \cup {"cp-merged"}) |->
                     IF x = "cp-merged" THEN "cp-base" ELSE dagParent[x]]
  /\ UNCHANGED <<baseTok, tokA, tokB, wroteA, wroteB,
                 leaseHolderA, leaseTokA, leaseHolderB, leaseTokB,
                 zombieTokens, zombieSucceeded>>

\* Fresh worker acquires a post-reconcile lease above the new fencing floor.
PostReconcileAcquire(w) ==
  /\ phase = "reconciled"
  /\ postLeaseHolder = "none"
  /\ postMaxToken < MaxToken + 3
  /\ postMaxToken' = postMaxToken + 1
  /\ postLeaseHolder' = w
  /\ postLeaseTok' = postMaxToken + 1
  /\ UNCHANGED <<phase, dagNodes, dagParent, baseTok, tokA, tokB, wroteA, wroteB,
                 leaseHolderA, leaseTokA, leaseHolderB, leaseTokB,
                 zombieTokens, forkDetected, preservedTasks, zombieSucceeded>>

\* A zombie worker from BEFORE reconciliation (either Branch A or Branch B)
\* attempts to renew/write using its pre-recovery fencing token.
ZombieWriteAttempt(w, tok) ==
  /\ phase = "reconciled"
  /\ <<w, tok>> \in zombieTokens
  /\ postLeaseHolder = w
  /\ postLeaseTok = tok
  /\ zombieSucceeded' = TRUE
  /\ UNCHANGED <<phase, dagNodes, dagParent, baseTok, tokA, tokB, wroteA, wroteB,
                 leaseHolderA, leaseTokA, leaseHolderB, leaseTokB,
                 zombieTokens, forkDetected, preservedTasks,
                 postMaxToken, postLeaseHolder, postLeaseTok>>

Next ==
  \/ \E w \in Workers : NormalProgress(w)
  \/ SplitForceRecover
  \/ \E w \in Workers : BranchAWork(w)
  \/ \E w \in Workers : BranchBWork(w)
  \/ ReconcileFromDag
  \/ \E w \in Workers : PostReconcileAcquire(w)
  \/ \E z \in zombieTokens : ZombieWriteAttempt(z[1], z[2])

Spec == Init /\ [][Next]_vars

\* INVARIANT 1: No silent fork loss — whenever dual force-recovery branches
\* reconcile, the DAG fork is detected and every task from both branches survives.
NoSilentForkLoss ==
  phase = "reconciled" =>
    /\ forkDetected = TRUE
    /\ (wroteA => "task-a" \in preservedTasks)
    /\ (wroteB => "task-b" \in preservedTasks)

\* INVARIANT 2: Post-rejoin fencing safety — no pre-recovery zombie from either
\* branch can ever hold or renew a lease after reconciliation, and the fencing
\* floor strictly dominates every pre-recovery token.
PostRejoinFenceSafety ==
  phase = "reconciled" =>
    /\ zombieSucceeded = FALSE
    /\ \A z \in zombieTokens : postMaxToken > z[2]

\* Non-vacuity witness invariant (violated in Red_ReachesReconcile).
NeverReachesReconciled ==
  ~(phase = "reconciled" /\ wroteA /\ wroteB /\ postLeaseHolder # "none")

====
