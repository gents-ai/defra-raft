---- MODULE ReadIndexSafety ----
\* lean: RaftDecisions.mayServeReadIndex
\* crates: defra-raft-core
EXTENDS Integers, Sequences, FiniteSets, TLC, LeanDecision_RaftDecisions

CONSTANTS
  Nodes,
  MaxTerm,
  MaxWrites,
  MaxReads,
  BugSkipNoopBarrier,
  BugSkipHeartbeatQuorum

VARIABLES
  currentTerm,
  role,
  logLen,
  commitIndex,
  noopCommitted,
  latestCommitted,
  reads

vars == <<currentTerm, role, logLen, commitIndex, noopCommitted, latestCommitted, reads>>

IsQuorum(S) == 2 * Cardinality(S) > Cardinality(Nodes)

Init ==
  /\ currentTerm = [n \in Nodes |-> 0]
  /\ role = [n \in Nodes |-> "follower"]
  /\ logLen = [n \in Nodes |-> 0]
  /\ commitIndex = [n \in Nodes |-> 0]
  /\ noopCommitted = [n \in Nodes |-> FALSE]
  /\ latestCommitted = 0
  /\ reads = <<>>

\* Elect `l` in `currentTerm[l] + 1` with quorum `Q`.
\* By Leader Completeness (verified in RaftSafety.tla), any elected leader holds all
\* previously committed writes in its log (`logLen[l] >= latestCommitted`), though its
\* volatile `commitIndex[l]` may still lag until it commits a current-term Noop barrier.
\* Nodes outside `Q` (such as a partitioned old leader) remain unaware of the new term.
ElectLeader(l, Q) ==
  /\ l \in Q
  /\ IsQuorum(Q)
  /\ currentTerm[l] < MaxTerm
  /\ LET newTerm == currentTerm[l] + 1 IN
     /\ \A p \in Q : currentTerm[p] < newTerm
     /\ logLen[l] >= latestCommitted
     /\ currentTerm' = [p \in Nodes |-> IF p \in Q THEN newTerm ELSE currentTerm[p]]
     /\ role' = [p \in Nodes |->
          IF p = l THEN "leader"
          ELSE IF p \in Q THEN "follower"
          ELSE role[p]]
     /\ noopCommitted' = [p \in Nodes |-> IF p \in Q THEN FALSE ELSE noopCommitted[p]]
     /\ UNCHANGED <<logLen, commitIndex, latestCommitted, reads>>

\* Current-term Noop barrier commit (Ongaro §6.4):
\* A quorum `Q` in term <= currentTerm[l] acknowledges `l`'s Noop, advancing `commitIndex[l]`
\* to `logLen[l]` (>= latestCommitted) and setting `noopCommitted[l] = TRUE`.
CommitNoop(l, Q) ==
  /\ role[l] = "leader"
  /\ ~noopCommitted[l]
  /\ l \in Q
  /\ IsQuorum(Q)
  /\ \A p \in Q : currentTerm[p] <= currentTerm[l]
  /\ currentTerm' = [p \in Nodes |-> IF p \in Q THEN currentTerm[l] ELSE currentTerm[p]]
  /\ role' = [p \in Nodes |-> IF p \in Q \ {l} THEN "follower" ELSE role[p]]
  /\ logLen' = [p \in Nodes |->
       IF p \in Q /\ logLen[p] < logLen[l] THEN logLen[l] ELSE logLen[p]]
  /\ commitIndex' = [commitIndex EXCEPT ![l] = logLen[l]]
  /\ noopCommitted' = [p \in Nodes |->
       IF p = l THEN TRUE
       ELSE IF p \in Q THEN FALSE
       ELSE noopCommitted[p]]
  /\ latestCommitted' = IF logLen[l] > latestCommitted THEN logLen[l] ELSE latestCommitted
  /\ UNCHANGED <<reads>>

\* Leader `l` appends and commits a new write across quorum `Q`.
\* Followers in `Q \ {l}` store the entry in `logLen` immediately, while their volatile
\* `commitIndex` may remain behind `latestCommitted` until a later AppendEntries.
CommitWrite(l, Q) ==
  /\ role[l] = "leader"
  /\ logLen[l] < MaxWrites
  /\ l \in Q
  /\ IsQuorum(Q)
  /\ \A p \in Q : currentTerm[p] <= currentTerm[l]
  /\ LET w == logLen[l] + 1 IN
     /\ currentTerm' = [p \in Nodes |-> IF p \in Q THEN currentTerm[l] ELSE currentTerm[p]]
     /\ role' = [p \in Nodes |-> IF p \in Q \ {l} THEN "follower" ELSE role[p]]
     /\ logLen' = [p \in Nodes |-> IF p \in Q THEN w ELSE logLen[p]]
     /\ commitIndex' = [commitIndex EXCEPT ![l] = w]
     /\ noopCommitted' = [p \in Nodes |->
          IF p = l THEN TRUE
          ELSE IF p \in Q THEN FALSE
          ELSE noopCommitted[p]]
     /\ latestCommitted' = IF w > latestCommitted THEN w ELSE latestCommitted
     /\ UNCHANGED <<reads>>

\* Client invokes linearizable ReadIndex on node `l` (matches `RaftNode::request_read_index`).
\* Captures real-time lower bound `minRequired = latestCommitted` and local `readIdx = commitIndex[l]`.
StartRead(l) ==
  /\ role[l] = "leader"
  /\ Len(reads) < MaxReads
  /\ IF BugSkipNoopBarrier THEN TRUE ELSE noopCommitted[l]
  /\ reads' = Append(reads,
       [leader |-> l, term |-> currentTerm[l], minRequired |-> latestCommitted,
        readIdx |-> commitIndex[l], acks |-> {l}, served |-> FALSE])
  /\ UNCHANGED <<currentTerm, role, logLen, commitIndex, noopCommitted, latestCommitted>>

\* Peer `p` confirms leader `r.leader`'s heartbeat for read round `i` iff `currentTerm[p] <= r.term`.
HeartbeatAck(i, p) ==
  /\ i \in 1..Len(reads)
  /\ LET r == reads[i] IN
     /\ ~r.served
     /\ role[r.leader] = "leader"
     /\ currentTerm[r.leader] = r.term
     /\ p \in Nodes \ r.acks
     /\ currentTerm[p] <= r.term
     /\ currentTerm' = [currentTerm EXCEPT ![p] = r.term]
     /\ role' = IF currentTerm[p] < r.term THEN [role EXCEPT ![p] = "follower"] ELSE role
     /\ noopCommitted' = IF currentTerm[p] < r.term THEN [noopCommitted EXCEPT ![p] = FALSE] ELSE noopCommitted
     /\ reads' = [reads EXCEPT ![i].acks = r.acks \cup {p}]
     /\ UNCHANGED <<logLen, commitIndex, latestCommitted>>

\* Leader `l` serves ReadIndex round `i` via Lean `RaftDecisions.mayServeReadIndex`.
ServeRead(i) ==
  /\ i \in 1..Len(reads)
  /\ LET r == reads[i]
         l == r.leader
         noopOk == IF BugSkipNoopBarrier THEN TRUE ELSE noopCommitted[l]
         quorumOk == IF BugSkipHeartbeatQuorum THEN TRUE ELSE IsQuorum(r.acks)
     IN
     /\ ~r.served
     /\ currentTerm[l] = r.term
     /\ mayServeReadIndex(role[l], noopOk, quorumOk)
     /\ reads' = [reads EXCEPT ![i].served = TRUE]
     /\ UNCHANGED <<currentTerm, role, logLen, commitIndex, noopCommitted, latestCommitted>>

Next ==
  \/ \E l \in Nodes, Q \in SUBSET Nodes : ElectLeader(l, Q)
  \/ \E l \in Nodes, Q \in SUBSET Nodes : CommitNoop(l, Q)
  \/ \E l \in Nodes, Q \in SUBSET Nodes : CommitWrite(l, Q)
  \/ \E l \in Nodes : StartRead(l)
  \/ \E i \in 1..MaxReads, p \in Nodes : HeartbeatAck(i, p)
  \/ \E i \in 1..MaxReads : ServeRead(i)

Spec == Init /\ [][Next]_vars

\* Linearizable ReadIndex safety (Ongaro §6.4):
\* Every served ReadIndex reflects at least every write that had already committed
\* when the read was invoked.
ReadIndexLinearizable ==
  \A i \in 1..Len(reads) :
    reads[i].served => reads[i].readIdx >= reads[i].minRequired

====
