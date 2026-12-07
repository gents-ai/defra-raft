---- MODULE RaftReconfig ----
\* lean: RaftDecisions.mayProposeConfChange
\* crates: defra-raft-core
EXTENDS Integers, FiniteSets, TLC, LeanDecision_RaftDecisions

CONSTANTS
  AllDids,
  InitVoters,
  BugAllowTwoPending

VARIABLES
  committedVoters,
  committedLearners,
  pendingConf,        \* <<action, did>> or "none"
  pendingCount,
  latestVoters,
  latestLearners

vars == <<committedVoters, committedLearners, pendingConf, pendingCount, latestVoters, latestLearners>>

MemberKindOf(voters, learners, d) ==
  IF d \in voters THEN "voter"
  ELSE IF d \in learners THEN "learner"
  ELSE "absent"

IsQuorumOf(S, V) == 2 * Cardinality(S) > Cardinality(V)

ApplyVoters(voters, learners, action, d) ==
  IF action = "promote_voter" /\ d \in learners THEN voters \cup {d}
  ELSE IF action = "remove_member" /\ d \in voters /\ Cardinality(voters \ {d}) > 0 THEN voters \ {d}
  ELSE voters

ApplyLearners(voters, learners, action, d) ==
  IF action = "add_learner" /\ d \notin voters /\ d \notin learners THEN learners \cup {d}
  ELSE IF action = "promote_voter" /\ d \in learners THEN learners \ {d}
  ELSE IF action = "remove_member" THEN learners \ {d}
  ELSE learners

Init ==
  /\ committedVoters = InitVoters
  /\ committedLearners = {}
  /\ pendingConf = "none"
  /\ pendingCount = 0
  /\ latestVoters = InitVoters
  /\ latestLearners = {}

ProposeChange(action, d) ==
  /\ d \in AllDids
  /\ action \in {"add_learner", "promote_voter", "remove_member"}
  /\ LET hasPending == IF BugAllowTwoPending THEN FALSE ELSE (pendingCount > 0)
         kind == MemberKindOf(latestVoters, latestLearners, d)
         sole == (d \in latestVoters /\ Cardinality(latestVoters) = 1)
     IN
     /\ mayProposeConfChange("leader", TRUE, hasPending, action, kind, sole)
     /\ pendingCount < 2
     /\ latestVoters' = ApplyVoters(latestVoters, latestLearners, action, d)
     /\ latestLearners' = ApplyLearners(latestVoters, latestLearners, action, d)
     /\ pendingConf' = <<action, d>>
     /\ pendingCount' = pendingCount + 1
     /\ UNCHANGED <<committedVoters, committedLearners>>

CommitPending ==
  /\ pendingCount > 0
  /\ committedVoters' = latestVoters
  /\ committedLearners' = latestLearners
  /\ pendingConf' = "none"
  /\ pendingCount' = 0
  /\ UNCHANGED <<latestVoters, latestLearners>>

Next ==
  \/ \E action \in {"add_learner", "promote_voter", "remove_member"}, d \in AllDids :
       ProposeChange(action, d)
  \/ CommitPending

Spec == Init /\ [][Next]_vars

\* ============================================================================
\* Safety Invariants
\* ============================================================================

NonEmptyVoters ==
  Cardinality(committedVoters) > 0 /\ Cardinality(latestVoters) > 0

DisjointRoles ==
  committedVoters \cap committedLearners = {} /\ latestVoters \cap latestLearners = {}

AtMostOnePending ==
  pendingCount <= 1

\* Ongaro §4.1 guarantee: every quorum of `committedVoters` intersects every
\* quorum of `latestVoters`, preventing disjoint split-brain elections during
\* single-server membership transitions!
ConfigQuorumOverlap ==
  \A Q1 \in SUBSET committedVoters, Q2 \in SUBSET latestVoters :
    (IsQuorumOf(Q1, committedVoters) /\ IsQuorumOf(Q2, latestVoters)) =>
      (Q1 \cap Q2 # {})

\* Used only by a negative reachability check to prove full DID migration
\* away from InitVoters is genuinely reachable.
NeverMigratedOffInit ==
  ~(latestVoters \cap InitVoters = {} /\ pendingCount = 0)

====
