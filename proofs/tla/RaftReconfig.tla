---- MODULE RaftReconfig ----
\* lean: RaftDecisions.mayProposeConfChange
\* crates: defra-raft-core
EXTENDS Integers, Sequences, FiniteSets, TLC, LeanDecision_RaftDecisions

CONSTANTS
  AllDids,
  InitVoters,
  BugAllowTwoPending,
  BugSkipCurrentTermGuard

VARIABLES
  committedVoters,
  committedLearners,
  pendingCount,
  latestVoters,
  latestLearners,
  \* Per-node Raft log & election state for Ongaro's 2015 single-server reconfiguration check
  nodeTerm,
  nodeRole,
  nodeVotedFor,
  nodeLog,
  nodeCommit,
  leadersInTerm

vars == <<committedVoters, committedLearners, pendingCount, latestVoters, latestLearners,
          nodeTerm, nodeRole, nodeVotedFor, nodeLog, nodeCommit, leadersInTerm>>

MemberKindOf(voters, learners, d) ==
  IF d \in voters THEN "voter"
  ELSE IF d \in learners THEN "learner"
  ELSE "absent"

IsQuorumOf(S, V) == 2 * Cardinality(S) > Cardinality(V)

Min(a, b) == IF a < b THEN a ELSE b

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
  /\ pendingCount = 0
  /\ latestVoters = InitVoters
  /\ latestLearners = {}
  /\ nodeTerm = [d \in AllDids |-> 0]
  /\ nodeRole = [d \in AllDids |-> "follower"]
  /\ nodeVotedFor = [d \in AllDids |-> "none"]
  /\ nodeLog = [d \in AllDids |-> << [term |-> 0, kind |-> "conf", voters |-> InitVoters] >>]
  /\ nodeCommit = [d \in AllDids |-> 1]
  /\ leadersInTerm = {}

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
     /\ pendingCount' = pendingCount + 1
     /\ UNCHANGED <<committedVoters, committedLearners, nodeTerm, nodeRole,
                    nodeVotedFor, nodeLog, nodeCommit, leadersInTerm>>

CommitPending ==
  /\ pendingCount > 0
  /\ committedVoters' = latestVoters
  /\ committedLearners' = latestLearners
  /\ pendingCount' = 0
  /\ UNCHANGED <<latestVoters, latestLearners, nodeTerm, nodeRole,
                 nodeVotedFor, nodeLog, nodeCommit, leadersInTerm>>

Next ==
  \/ \E action \in {"add_learner", "promote_voter", "remove_member"}, d \in AllDids :
       ProposeChange(action, d)
  \/ CommitPending

Spec == Init /\ [][Next]_vars

\* ============================================================================
\* Ongaro 2015 Single-Server Reconfiguration Sub-Spec (genuine 4-node Raft logs)
\* ============================================================================
\* Models full per-node terms, votedFor, replicated config/noop logs, commitIndex,
\* log up-to-date voting, AppendEntries conflict overwrite, and Lean's
\* `mayProposeConfChange(..., committedInCurrentTerm, ...)`.
\*
\* Without `committedInCurrentTerm` (`BugSkipCurrentTermGuard = TRUE`), TLC discovers
\* Diego Ongaro's 2015 split-brain counterexample on 4 servers:
\*   Term 1: leader appends C1 (3 voters) locally (uncommitted).
\*   Term 2: another server elected in C0 skips committing a term-2 no-op and appends C2
\*           (different 3 voters), replicating C2 to 1 peer.
\*   Term 3: two disjoint 2-of-3 quorums (C1 and C2) simultaneously elect TWO leaders!
\* With Lean's `mayProposeConfChange` (`BugSkipCurrentTermGuard = FALSE`), committing a
\* current-term entry on a majority of C0 before proposing C2 blocks the split brain.

LastTerm(log) == log[Len(log)].term

LatestVotersOf(log) == log[Len(log)].voters

LastConfIndexOf(log) ==
  CHOOSE i \in 1..Len(log) :
    /\ log[i].kind = "conf"
    /\ \A j \in (i + 1)..Len(log) : log[j].kind # "conf"

LogUpToDate(candLog, voterLog) ==
  \/ LastTerm(candLog) > LastTerm(voterLog)
  \/ (LastTerm(candLog) = LastTerm(voterLog) /\ Len(candLog) >= Len(voterLog))

InitOngaro2015 ==
  /\ committedVoters = InitVoters
  /\ committedLearners = {}
  /\ pendingCount = 0
  /\ latestVoters = InitVoters
  /\ latestLearners = {}
  /\ nodeTerm = [d \in AllDids |-> 0]
  /\ nodeRole = [d \in AllDids |-> "follower"]
  /\ nodeVotedFor = [d \in AllDids |-> "none"]
  /\ nodeLog = [d \in AllDids |-> << [term |-> 0, kind |-> "conf", voters |-> InitVoters] >>]
  /\ nodeCommit = [d \in AllDids |-> 1]
  /\ leadersInTerm = {}

Symmetry == Permutations(AllDids)

\* Candidate `c` runs an election in term `t` (1..3) and wins votes from a quorum `Q`
\* of its own latest voter configuration (using Raft's §5.4.1 log up-to-date rule).
ElectLeader(c, t, Q) ==
  /\ c \in AllDids
  /\ t \in 1..3
  /\ t > nodeTerm[c]
  /\ LET voters == LatestVotersOf(nodeLog[c]) IN
     /\ c \in voters
     /\ Q \in SUBSET voters
     /\ c \in Q
     /\ IsQuorumOf(Q, voters)
     /\ \A v \in Q :
          /\ (nodeTerm[v] < t \/ (nodeTerm[v] = t /\ nodeVotedFor[v] \in {"none", c}))
          /\ LogUpToDate(nodeLog[c], nodeLog[v])
     /\ nodeTerm' = [d \in AllDids |-> IF d \in Q THEN t ELSE nodeTerm[d]]
     /\ nodeVotedFor' = [d \in AllDids |-> IF d \in Q THEN c ELSE nodeVotedFor[d]]
     /\ nodeRole' = [d \in AllDids |-> IF d = c THEN "leader"
                                       ELSE IF d \in Q THEN "follower"
                                       ELSE nodeRole[d]]
     /\ leadersInTerm' = leadersInTerm \cup {<<c, t>>}
     /\ UNCHANGED <<committedVoters, committedLearners, pendingCount, latestVoters,
                    latestLearners, nodeLog, nodeCommit>>

\* Leader appends its current-term no-op barrier (Ongaro §5.4.2 / §6.4).
AppendNoop(l) ==
  /\ l \in AllDids
  /\ nodeRole[l] = "leader"
  /\ Len(nodeLog[l]) < 4
  /\ LastTerm(nodeLog[l]) < nodeTerm[l]
  /\ nodeLog' = [nodeLog EXCEPT ![l] = Append(@, [term |-> nodeTerm[l], kind |-> "noop", voters |-> LatestVotersOf(@)])]
  /\ UNCHANGED <<committedVoters, committedLearners, pendingCount, latestVoters,
                 latestLearners, nodeTerm, nodeRole, nodeVotedFor, nodeCommit, leadersInTerm>>

\* Leader proposes removing a single voter using Lean's `mayProposeConfChange`.
ProposeRemove(l, target) ==
  /\ l \in AllDids
  /\ nodeRole[l] = "leader"
  /\ Len(nodeLog[l]) < 4
  /\ LET voters == LatestVotersOf(nodeLog[l])
         hasPending == LastConfIndexOf(nodeLog[l]) > nodeCommit[l]
         committedInTerm == IF BugSkipCurrentTermGuard THEN TRUE
                            ELSE (nodeLog[l][nodeCommit[l]].term = nodeTerm[l])
         sole == Cardinality(voters) = 1
     IN
     /\ target \in voters
     /\ mayProposeConfChange("leader", committedInTerm, hasPending, "remove_member", "voter", sole)
     /\ nodeLog' = [nodeLog EXCEPT ![l] = Append(@, [term |-> nodeTerm[l], kind |-> "conf", voters |-> voters \ {target}])]
     /\ UNCHANGED <<committedVoters, committedLearners, pendingCount, latestVoters,
                    latestLearners, nodeTerm, nodeRole, nodeVotedFor, nodeCommit, leadersInTerm>>

\* Leader replicates its log to follower `f` (never truncating a longer matching suffix).
Replicate(l, f) ==
  /\ l \in AllDids
  /\ f \in AllDids \ {l}
  /\ nodeRole[l] = "leader"
  /\ nodeTerm[f] <= nodeTerm[l]
  /\ LET minLen == Min(Len(nodeLog[l]), Len(nodeLog[f]))
         hasConflict == \E k \in 1..minLen : nodeLog[f][k].term # nodeLog[l][k].term
         newLog == IF hasConflict \/ Len(nodeLog[l]) > Len(nodeLog[f]) THEN nodeLog[l] ELSE nodeLog[f]
         newCommit == IF Min(nodeCommit[l], Len(nodeLog[l])) > nodeCommit[f]
                      THEN Min(nodeCommit[l], Len(nodeLog[l])) ELSE nodeCommit[f]
     IN
     /\ (newLog # nodeLog[f] \/ nodeTerm[f] < nodeTerm[l] \/ newCommit # nodeCommit[f])
     /\ nodeLog' = [nodeLog EXCEPT ![f] = newLog]
     /\ nodeTerm' = [nodeTerm EXCEPT ![f] = nodeTerm[l]]
     /\ nodeRole' = [nodeRole EXCEPT ![f] = "follower"]
     /\ nodeVotedFor' = [nodeVotedFor EXCEPT ![f] = IF nodeTerm[f] < nodeTerm[l] THEN "none" ELSE @]
     /\ nodeCommit' = [nodeCommit EXCEPT ![f] = newCommit]
     /\ UNCHANGED <<committedVoters, committedLearners, pendingCount, latestVoters,
                    latestLearners, leadersInTerm>>

\* Leader advances commitIndex on a current-term entry replicated to a majority of its latest voters,
\* stepping down once its own removal commits (matching Rust `node.rs`).
LeaderAdvanceCommit(l, idx) ==
  /\ l \in AllDids
  /\ nodeRole[l] = "leader"
  /\ idx \in (nodeCommit[l] + 1)..Len(nodeLog[l])
  /\ nodeLog[l][idx].term = nodeTerm[l]
  /\ LET voters == LatestVotersOf(nodeLog[l])
         acked == {d \in voters : Len(nodeLog[d]) >= idx /\ nodeLog[d][idx] = nodeLog[l][idx]}
         stepDown == (idx >= LastConfIndexOf(nodeLog[l])) /\ (l \notin voters)
     IN
     /\ IsQuorumOf(acked, voters)
     /\ nodeCommit' = [nodeCommit EXCEPT ![l] = idx]
     /\ nodeRole' = IF stepDown THEN [nodeRole EXCEPT ![l] = "follower"] ELSE nodeRole
     /\ UNCHANGED <<committedVoters, committedLearners, pendingCount, latestVoters,
                    latestLearners, nodeTerm, nodeVotedFor, nodeLog, leadersInTerm>>

NextOngaro2015 ==
  \/ \E c \in AllDids, t \in 1..3, Q \in SUBSET AllDids : ElectLeader(c, t, Q)
  \/ \E l \in AllDids : AppendNoop(l)
  \/ \E l \in AllDids, target \in AllDids : ProposeRemove(l, target)
  \/ \E l \in AllDids, f \in AllDids : Replicate(l, f)
  \/ \E l \in AllDids, idx \in 1..4 : LeaderAdvanceCommit(l, idx)

SpecOngaro2015 == InitOngaro2015 /\ [][NextOngaro2015]_vars

\* ============================================================================
\* Safety Invariants
\* ============================================================================

NonEmptyVoters ==
  Cardinality(committedVoters) > 0 /\ Cardinality(latestVoters) > 0

NodeVotersNonEmpty ==
  \A d \in AllDids : Cardinality(LatestVotersOf(nodeLog[d])) > 0

DisjointRoles ==
  committedVoters \cap committedLearners = {} /\ latestVoters \cap latestLearners = {}

AtMostOnePending ==
  pendingCount <= 1

ConfigQuorumOverlap ==
  \A Q1 \in SUBSET committedVoters, Q2 \in SUBSET latestVoters :
    (IsQuorumOf(Q1, committedVoters) /\ IsQuorumOf(Q2, latestVoters)) =>
      (Q1 \cap Q2 # {})

ReconfigElectionSafety ==
  \A x, y \in leadersInTerm : (x[2] = y[2]) => (x[1] = y[1])

NeverMigratedOffInit ==
  ~(latestVoters \cap InitVoters = {} /\ pendingCount = 0)

====
