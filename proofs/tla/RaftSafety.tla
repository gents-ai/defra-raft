---- MODULE RaftSafety ----
\* lean: RaftDecisions.termAction, RaftDecisions.voteDecision, RaftDecisions.appendDecision, RaftDecisions.mayAdvanceCommit
\* crates: defra-raft-core
EXTENDS Integers, Sequences, FiniteSets, TLC, LeanDecision_RaftDecisions

CONSTANTS
  Nodes,
  Values,
  MaxTerm,
  MaxLogLen,
  MaxMsgs,
  EnablePreVote,
  BugCommitPrevTerm,
  BugVoteTwice,
  BugSkipLogCheck,
  BugLoseVoteOnCrash,
  BugIgnoreLeaderFresh,
  BugKeepLeaderFreshOnTimeoutNow

VARIABLES
  \* Durable state (persisted to Regolith WAL before replying)
  currentTerm,
  votedFor,
  log,
  \* Volatile state (wiped on CrashRestart)
  role,
  commitIndex,
  votesGranted,
  preVotesGranted,
  matchIndex,
  leaderFresh,
  \* Network bag (message duplication, reorder, drop modeled by never removing)
  messages,
  \* Auxiliary history variables (NEVER wiped on CrashRestart)
  leadersInTerm,
  committedHistory

vars == <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
          preVotesGranted, matchIndex, leaderFresh, messages, leadersInTerm,
          committedHistory>>

Nil == "nil"

CmpNat(a, b) ==
  IF a < b THEN "lt"
  ELSE IF a = b THEN "eq"
  ELSE "gt"

LastTerm(l) == IF Len(l) = 0 THEN 0 ELSE l[Len(l)].term
LastIndex(l) == Len(l)

CompareLog(cTerm, cIdx, vTerm, vIdx) ==
  IF cTerm < vTerm THEN "behind"
  ELSE IF cTerm > vTerm THEN "ahead"
  ELSE IF cIdx < vIdx THEN "behind"
  ELSE IF cIdx = vIdx THEN "equal"
  ELSE "ahead"

VoteStateOf(vf, cand) ==
  IF vf = Nil THEN "none"
  ELSE IF vf = cand THEN "same_candidate"
  ELSE "other_candidate"

IsQuorum(S) == 2 * Cardinality(S) > Cardinality(Nodes)

Init ==
  /\ currentTerm = [n \in Nodes |-> 0]
  /\ votedFor = [n \in Nodes |-> Nil]
  /\ log = [n \in Nodes |-> <<>>]
  /\ role = [n \in Nodes |-> "follower"]
  /\ commitIndex = [n \in Nodes |-> 0]
  /\ votesGranted = [n \in Nodes |-> {}]
  /\ preVotesGranted = [n \in Nodes |-> {}]
  /\ matchIndex = [n \in Nodes |-> [m \in Nodes |-> 0]]
  /\ leaderFresh = [n \in Nodes |-> FALSE]
  /\ messages = {}
  /\ leadersInTerm = {}
  /\ committedHistory = {}

StartPreVote(n) ==
  /\ EnablePreVote
  /\ role[n] \in {"follower", "pre_candidate"}
  /\ currentTerm[n] < MaxTerm
  /\ role' = [role EXCEPT ![n] = "pre_candidate"]
  /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {n}]
  /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
  /\ messages' = messages \cup
       {[type |-> "PreVoteReq", term |-> currentTerm[n] + 1,
         from |-> n, to |-> dst,
         lastTerm |-> LastTerm(log[n]), lastIndex |-> LastIndex(log[n])]
        : dst \in Nodes \ {n}}
  /\ UNCHANGED <<currentTerm, votedFor, log, commitIndex, votesGranted,
                 matchIndex, leadersInTerm, committedHistory>>

HandlePreVoteReq(m) ==
  /\ m.type = "PreVoteReq"
  /\ LET n == m.to
         tCmp == CmpNat(m.term, currentTerm[n])
         lCmp == IF BugSkipLogCheck THEN "equal"
                 ELSE CompareLog(m.lastTerm, m.lastIndex, LastTerm(log[n]), LastIndex(log[n]))
         verdict == voteDecision(tCmp, VoteStateOf(votedFor[n], m.from), lCmp, TRUE, leaderFresh[n], FALSE)
         granted == (verdict = "grant_pre_vote")
         respTerm == IF granted THEN m.term
                     ELSE IF currentTerm[n] > m.term THEN currentTerm[n] ELSE m.term
     IN
     /\ messages' = messages \cup
          {[type |-> "PreVoteResp", term |-> respTerm, from |-> n, to |-> m.from, granted |-> granted]}
     /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                    preVotesGranted, matchIndex, leaderFresh, leadersInTerm, committedHistory>>

HandlePreVoteResp(m) ==
  /\ m.type = "PreVoteResp"
  /\ LET n == m.to IN
     /\ role[n] = "pre_candidate"
     /\ m.term = currentTerm[n] + 1
     /\ m.granted
     /\ LET newPre == preVotesGranted[n] \cup {m.from} IN
        IF IsQuorum(newPre) /\ currentTerm[n] < MaxTerm THEN
          /\ currentTerm' = [currentTerm EXCEPT ![n] = currentTerm[n] + 1]
          /\ votedFor' = [votedFor EXCEPT ![n] = n]
          /\ role' = [role EXCEPT ![n] = "candidate"]
          /\ votesGranted' = [votesGranted EXCEPT ![n] = {n}]
          /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = newPre]
          /\ messages' = messages \cup
               {[type |-> "RequestVoteReq", term |-> currentTerm[n] + 1,
                 from |-> n, to |-> dst,
                 lastTerm |-> LastTerm(log[n]), lastIndex |-> LastIndex(log[n])]
                : dst \in Nodes \ {n}}
          /\ UNCHANGED <<log, commitIndex, matchIndex, leaderFresh, leadersInTerm, committedHistory>>
        ELSE
          /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = newPre]
          /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                         matchIndex, leaderFresh, messages, leadersInTerm, committedHistory>>

StartElectionDirect(n) ==
  /\ ~EnablePreVote
  /\ role[n] \in {"follower", "candidate"}
  /\ currentTerm[n] < MaxTerm
  /\ currentTerm' = [currentTerm EXCEPT ![n] = currentTerm[n] + 1]
  /\ votedFor' = [votedFor EXCEPT ![n] = n]
  /\ role' = [role EXCEPT ![n] = "candidate"]
  /\ votesGranted' = [votesGranted EXCEPT ![n] = {n}]
  /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
  /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
  /\ messages' = messages \cup
       {[type |-> "RequestVoteReq", term |-> currentTerm[n] + 1,
         from |-> n, to |-> dst,
         lastTerm |-> LastTerm(log[n]), lastIndex |-> LastIndex(log[n])]
        : dst \in Nodes \ {n}}
  /\ UNCHANGED <<log, commitIndex, matchIndex, leadersInTerm, committedHistory>>

\* Forced TimeoutNow campaign (Ongaro §3.10):
\* A healthy follower with `leaderFresh[n] = TRUE` receives TimeoutNow and starts a forced
\* RequestVote campaign (`force |-> TRUE`). Must clear `leaderFresh` so the new Candidate
\* does not reject valid future higher-term elections if this transfer races or splits.
StartForcedTransfer(n) ==
  /\ role[n] = "follower"
  /\ currentTerm[n] < MaxTerm
  /\ currentTerm' = [currentTerm EXCEPT ![n] = currentTerm[n] + 1]
  /\ votedFor' = [votedFor EXCEPT ![n] = n]
  /\ role' = [role EXCEPT ![n] = "candidate"]
  /\ votesGranted' = [votesGranted EXCEPT ![n] = {n}]
  /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
  /\ leaderFresh' = IF BugKeepLeaderFreshOnTimeoutNow
                    THEN leaderFresh
                    ELSE [leaderFresh EXCEPT ![n] = FALSE]
  /\ messages' = messages \cup
       {[type |-> "RequestVoteReq", term |-> currentTerm[n] + 1,
         from |-> n, to |-> dst, force |-> TRUE,
         lastTerm |-> LastTerm(log[n]), lastIndex |-> LastIndex(log[n])]
        : dst \in Nodes \ {n}}
  /\ UNCHANGED <<log, commitIndex, matchIndex, leadersInTerm, committedHistory>>

HandleRequestVoteReq(m) ==
  /\ m.type = "RequestVoteReq"
  /\ LET n == m.to
         tCmp == CmpNat(m.term, currentTerm[n])
         vState == IF BugVoteTwice THEN "none" ELSE VoteStateOf(votedFor[n], m.from)
         lCmp == IF BugSkipLogCheck THEN "equal"
                 ELSE CompareLog(m.lastTerm, m.lastIndex, LastTerm(log[n]), LastIndex(log[n]))
         effFresh == IF BugIgnoreLeaderFresh THEN FALSE ELSE leaderFresh[n]
         isForced == ("force" \in DOMAIN m) /\ m.force
         verdict == voteDecision(tCmp, vState, lCmp, FALSE, effFresh, isForced)
     IN
     /\ CASE verdict = "grant_and_step_down" ->
             /\ currentTerm' = [currentTerm EXCEPT ![n] = m.term]
             /\ votedFor' = [votedFor EXCEPT ![n] = m.from]
             /\ role' = [role EXCEPT ![n] = "follower"]
             /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
             /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
             /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
             /\ messages' = messages \cup
                  {[type |-> "RequestVoteResp", term |-> m.term, from |-> n, to |-> m.from, granted |-> TRUE]}
          [] verdict = "step_down_reject" ->
             /\ currentTerm' = [currentTerm EXCEPT ![n] = m.term]
             /\ votedFor' = [votedFor EXCEPT ![n] = Nil]
             /\ role' = [role EXCEPT ![n] = "follower"]
             /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
             /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
             /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
             /\ messages' = messages \cup
                  {[type |-> "RequestVoteResp", term |-> m.term, from |-> n, to |-> m.from, granted |-> FALSE]}
          [] verdict = "grant" ->
             /\ currentTerm' = currentTerm
             /\ votedFor' = [votedFor EXCEPT ![n] = m.from]
             /\ role' = role
             /\ votesGranted' = votesGranted
             /\ preVotesGranted' = preVotesGranted
             /\ leaderFresh' = leaderFresh
             /\ messages' = messages \cup
                  {[type |-> "RequestVoteResp", term |-> currentTerm[n], from |-> n, to |-> m.from, granted |-> TRUE]}
          [] OTHER ->
             /\ UNCHANGED <<currentTerm, votedFor, role, votesGranted, preVotesGranted, leaderFresh>>
             /\ messages' = messages \cup
                  {[type |-> "RequestVoteResp", term |-> currentTerm[n], from |-> n, to |-> m.from, granted |-> FALSE]}
     /\ UNCHANGED <<log, commitIndex, matchIndex, leadersInTerm, committedHistory>>

HandleRequestVoteResp(m) ==
  /\ m.type = "RequestVoteResp"
  /\ LET n == m.to
         tAct == termAction(CmpNat(m.term, currentTerm[n]), role[n])
     IN
     IF tAct = "step_down" THEN
       /\ currentTerm' = [currentTerm EXCEPT ![n] = m.term]
       /\ votedFor' = [votedFor EXCEPT ![n] = Nil]
       /\ role' = [role EXCEPT ![n] = "follower"]
       /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
       /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
       /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
       /\ UNCHANGED <<log, commitIndex, matchIndex, messages, leadersInTerm, committedHistory>>
     ELSE IF tAct = "keep_role" /\ role[n] = "candidate" /\ m.granted THEN
       LET newVotes == votesGranted[n] \cup {m.from} IN
       IF IsQuorum(newVotes) THEN
         /\ role' = [role EXCEPT ![n] = "leader"]
         /\ votesGranted' = [votesGranted EXCEPT ![n] = newVotes]
         /\ matchIndex' = [matchIndex EXCEPT ![n] = [p \in Nodes |-> IF p = n THEN Len(log[n]) ELSE 0]]
         /\ leadersInTerm' = leadersInTerm \cup {<<n, currentTerm[n]>>}
         /\ UNCHANGED <<currentTerm, votedFor, log, commitIndex, preVotesGranted, leaderFresh, messages, committedHistory>>
       ELSE
         /\ votesGranted' = [votesGranted EXCEPT ![n] = newVotes]
         /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, preVotesGranted,
                        matchIndex, leaderFresh, messages, leadersInTerm, committedHistory>>
     ELSE
       UNCHANGED vars

ClientRequest(n, v) ==
  /\ role[n] = "leader"
  /\ Len(log[n]) < MaxLogLen
  /\ LET newLog == Append(log[n], [term |-> currentTerm[n], val |-> v]) IN
     /\ log' = [log EXCEPT ![n] = newLog]
     /\ matchIndex' = [matchIndex EXCEPT ![n][n] = Len(newLog)]
     /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, votesGranted,
                    preVotesGranted, leaderFresh, messages, leadersInTerm, committedHistory>>

SendAppendEntries(n, dst, prevIdx) ==
  /\ role[n] = "leader"
  /\ dst \in Nodes \ {n}
  /\ prevIdx \in 0..Len(log[n])
  /\ LET prevTerm == IF prevIdx = 0 THEN 0 ELSE log[n][prevIdx].term
         entries == SubSeq(log[n], prevIdx + 1, Len(log[n]))
     IN
     /\ messages' = messages \cup
          {[type |-> "AppendEntriesReq", term |-> currentTerm[n], from |-> n, to |-> dst,
            prevIndex |-> prevIdx, prevTerm |-> prevTerm,
            entries |-> entries, leaderCommit |-> commitIndex[n]]}
     /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                    preVotesGranted, matchIndex, leaderFresh, leadersInTerm, committedHistory>>

ApplyEntries(curLog, prevIdx, entries) ==
  IF Len(entries) = 0 THEN curLog
  ELSE
    LET matchesExisting ==
          \A k \in 1..Len(entries) :
            (prevIdx + k <= Len(curLog)) => (curLog[prevIdx + k].term = entries[k].term)
    IN
    IF matchesExisting /\ (prevIdx + Len(entries) <= Len(curLog)) THEN
      curLog
    ELSE
      SubSeq(curLog, 1, prevIdx) \o entries

HandleAppendEntriesReq(m) ==
  /\ m.type = "AppendEntriesReq"
  /\ LET n == m.to
         tCmp == CmpNat(m.term, currentTerm[n])
         prevOk == (m.prevIndex = 0)
                   \/ (m.prevIndex <= Len(log[n]) /\ log[n][m.prevIndex].term = m.prevTerm)
         verdict == appendDecision(tCmp, role[n], prevOk)
     IN
     /\ CASE verdict = "reject_stale" ->
             /\ messages' = messages \cup
                  {[type |-> "AppendEntriesResp", term |-> currentTerm[n], from |-> n, to |-> m.from,
                    success |-> FALSE, matchIdx |-> 0]}
             /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                            preVotesGranted, matchIndex, leaderFresh, leadersInTerm, committedHistory>>
          [] verdict \in {"accept", "accept_and_step_down"} ->
             LET newLog == ApplyEntries(log[n], m.prevIndex, m.entries)
                 newTerm == IF m.term > currentTerm[n] THEN m.term ELSE currentTerm[n]
                 newVote == IF m.term > currentTerm[n] THEN Nil ELSE votedFor[n]
                 newMatch == m.prevIndex + Len(m.entries)
                 \* Ongaro Fig. 2 rule 5: cap follower commit at min(leaderCommit, index of last NEW entry)
                 \* and never decrease existing commitIndex.
                 cappedCommit == IF m.leaderCommit < newMatch THEN m.leaderCommit ELSE newMatch
                 newCommit == IF cappedCommit > commitIndex[n] THEN cappedCommit ELSE commitIndex[n]
             IN
             /\ currentTerm' = [currentTerm EXCEPT ![n] = newTerm]
             /\ votedFor' = [votedFor EXCEPT ![n] = newVote]
             /\ role' = [role EXCEPT ![n] = "follower"]
             /\ log' = [log EXCEPT ![n] = newLog]
             /\ commitIndex' = [commitIndex EXCEPT ![n] = newCommit]
             /\ committedHistory' = committedHistory \cup
                  {<<i, newLog[i].term, newLog[i].val, m.term>> : i \in (commitIndex[n] + 1)..newCommit}
             /\ leaderFresh' = [leaderFresh EXCEPT ![n] = TRUE]
             /\ votesGranted' = IF verdict = "accept_and_step_down" THEN [votesGranted EXCEPT ![n] = {}] ELSE votesGranted
             /\ preVotesGranted' = IF verdict = "accept_and_step_down" THEN [preVotesGranted EXCEPT ![n] = {}] ELSE preVotesGranted
             /\ messages' = messages \cup
                  {[type |-> "AppendEntriesResp", term |-> newTerm, from |-> n, to |-> m.from,
                    success |-> TRUE, matchIdx |-> newMatch]}
             /\ UNCHANGED <<matchIndex, leadersInTerm>>
          [] OTHER ->
             LET newTerm == IF m.term > currentTerm[n] THEN m.term ELSE currentTerm[n]
                 newVote == IF m.term > currentTerm[n] THEN Nil ELSE votedFor[n]
             IN
             /\ currentTerm' = [currentTerm EXCEPT ![n] = newTerm]
             /\ votedFor' = [votedFor EXCEPT ![n] = newVote]
             /\ role' = [role EXCEPT ![n] = "follower"]
             /\ leaderFresh' = [leaderFresh EXCEPT ![n] = TRUE]
             /\ votesGranted' = IF verdict = "conflict_and_step_down" THEN [votesGranted EXCEPT ![n] = {}] ELSE votesGranted
             /\ preVotesGranted' = IF verdict = "conflict_and_step_down" THEN [preVotesGranted EXCEPT ![n] = {}] ELSE preVotesGranted
             /\ messages' = messages \cup
                  {[type |-> "AppendEntriesResp", term |-> newTerm, from |-> n, to |-> m.from,
                    success |-> FALSE, matchIdx |-> 0]}
             /\ UNCHANGED <<log, commitIndex, matchIndex, leadersInTerm, committedHistory>>

HandleAppendEntriesResp(m) ==
  /\ m.type = "AppendEntriesResp"
  /\ LET n == m.to
         tAct == termAction(CmpNat(m.term, currentTerm[n]), role[n])
     IN
     IF tAct = "step_down" THEN
       /\ currentTerm' = [currentTerm EXCEPT ![n] = m.term]
       /\ votedFor' = [votedFor EXCEPT ![n] = Nil]
       /\ role' = [role EXCEPT ![n] = "follower"]
       /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
       /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
       /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
       /\ UNCHANGED <<log, commitIndex, matchIndex, messages, leadersInTerm, committedHistory>>
     ELSE IF tAct = "keep_role" /\ role[n] = "leader" /\ m.success THEN
       /\ matchIndex' = [matchIndex EXCEPT ![n][m.from] =
            IF m.matchIdx > matchIndex[n][m.from] THEN m.matchIdx ELSE matchIndex[n][m.from]]
       /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                      preVotesGranted, leaderFresh, messages, leadersInTerm, committedHistory>>
     ELSE
       UNCHANGED vars

AdvanceCommitIndex(n, idx) ==
  /\ role[n] = "leader"
  /\ idx \in 1..Len(log[n])
  /\ LET agree == {p \in Nodes : matchIndex[n][p] >= idx}
         termOk == IF BugCommitPrevTerm THEN TRUE ELSE (log[n][idx].term = currentTerm[n])
     IN
     /\ mayAdvanceCommit(termOk, IsQuorum(agree), idx > commitIndex[n])
     /\ commitIndex' = [commitIndex EXCEPT ![n] = idx]
     /\ committedHistory' = committedHistory \cup
          {<<i, log[n][i].term, log[n][i].val, currentTerm[n]>> : i \in (commitIndex[n] + 1)..idx}
     /\ UNCHANGED <<currentTerm, votedFor, log, role, votesGranted,
                    preVotesGranted, matchIndex, leaderFresh, messages, leadersInTerm>>

ExpireLeaderFresh(n) ==
  /\ leaderFresh[n] = TRUE
  /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
  /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                 preVotesGranted, matchIndex, messages, leadersInTerm, committedHistory>>

CrashRestart(n) ==
  /\ role' = [role EXCEPT ![n] = "follower"]
  /\ commitIndex' = [commitIndex EXCEPT ![n] = 0]
  /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
  /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
  /\ matchIndex' = [matchIndex EXCEPT ![n] = [p \in Nodes |-> 0]]
  /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
  /\ votedFor' = IF BugLoseVoteOnCrash THEN [votedFor EXCEPT ![n] = Nil] ELSE votedFor
  /\ UNCHANGED <<currentTerm, log, messages, leadersInTerm, committedHistory>>

Next ==
  \/ \E n \in Nodes : StartPreVote(n)
  \/ \E n \in Nodes : StartElectionDirect(n)
  \/ \E n \in Nodes, v \in Values : ClientRequest(n, v)
  \/ \E n \in Nodes, dst \in Nodes, idx \in 0..MaxLogLen : SendAppendEntries(n, dst, idx)
  \/ \E n \in Nodes, idx \in 1..MaxLogLen : AdvanceCommitIndex(n, idx)
  \/ \E n \in Nodes : ExpireLeaderFresh(n)
  \/ \E n \in Nodes : CrashRestart(n)
  \/ \E m \in messages :
       \/ HandlePreVoteReq(m)
       \/ HandlePreVoteResp(m)
       \/ HandleRequestVoteReq(m)
       \/ HandleRequestVoteResp(m)
       \/ HandleAppendEntriesReq(m)
       \/ HandleAppendEntriesResp(m)

Spec == Init /\ [][Next]_vars

InitFig8 ==
  /\ currentTerm = [n \in Nodes |-> 4]
  /\ votedFor = [n \in Nodes |-> IF n \in {"n1", "n2", "n3"} THEN "n1" ELSE Nil]
  /\ log = [n \in Nodes |->
       IF n \in {"n1", "n2", "n3"} THEN <<[term |-> 1, val |-> "v1"]>>
       ELSE IF n = "n5" THEN <<[term |-> 2, val |-> "v1"]>>
       ELSE <<>>]
  /\ role = [n \in Nodes |-> IF n = "n1" THEN "leader" ELSE "follower"]
  /\ commitIndex = [n \in Nodes |-> 0]
  /\ votesGranted = [n \in Nodes |-> IF n = "n1" THEN {"n1", "n2", "n3"} ELSE {}]
  /\ preVotesGranted = [n \in Nodes |-> {}]
  /\ matchIndex = [n \in Nodes |->
       IF n = "n1" THEN [p \in Nodes |-> IF p \in {"n1", "n2", "n3"} THEN 1 ELSE 0]
       ELSE [p \in Nodes |-> 0]]
  /\ leaderFresh = [n \in Nodes |-> FALSE]
  /\ messages = {}
  /\ leadersInTerm = {<<"n1", 4>>}
  /\ committedHistory = {}

SpecFig8 == InitFig8 /\ [][Next]_vars

\* Disruptive removed/partitioned server scenario (Ongaro §4.2.3 & §6.2):
\* n1 is a healthy Leader in term 1 with majority {"n1", "n2"} holding leaderFresh = TRUE,
\* while partitioned n3 repeatedly campaigns with higher terms (unforced RequestVoteReq).
InitDisruptive ==
  /\ currentTerm = [n \in Nodes |-> 1]
  /\ votedFor = [n \in Nodes |-> IF n \in {"n1", "n2"} THEN "n1" ELSE Nil]
  /\ log = [n \in Nodes |-> <<[term |-> 1, val |-> "v1"]>>]
  /\ role = [n \in Nodes |-> IF n = "n1" THEN "leader" ELSE "follower"]
  /\ commitIndex = [n \in Nodes |-> 1]
  /\ votesGranted = [n \in Nodes |-> IF n = "n1" THEN {"n1", "n2"} ELSE {}]
  /\ preVotesGranted = [n \in Nodes |-> {}]
  /\ matchIndex = [n \in Nodes |-> [p \in Nodes |-> IF n = "n1" /\ p \in {"n1", "n2"} THEN 1 ELSE 0]]
  /\ leaderFresh = [n \in Nodes |-> n \in {"n1", "n2"}]
  /\ messages = {}
  /\ leadersInTerm = {<<"n1", 1>>}
  /\ committedHistory = {<<1, 1, "v1", 1>>}

NextDisruptive ==
  \/ StartElectionDirect("n3")
  \/ \E m \in messages :
       \/ HandleRequestVoteReq(m)
       \/ HandleRequestVoteResp(m)

SpecDisruptive == InitDisruptive /\ [][NextDisruptive]_vars

HealthyLeaderNotDisrupted ==
  role["n1"] = "leader" /\ currentTerm["n1"] = 1

NextTransfer ==
  \/ StartForcedTransfer("n2")
  \/ StartElectionDirect("n3")
  \/ \E m \in messages :
       \/ HandleRequestVoteReq(m)
       \/ HandleRequestVoteResp(m)

SpecTransfer == InitDisruptive /\ [][NextTransfer]_vars

\* A PreCandidate or Candidate has no known leader and MUST NEVER keep leaderFresh = TRUE.
LeaderFreshImpliesKnownLeader ==
  \A n \in Nodes : leaderFresh[n] => role[n] \in {"follower", "leader"}

Symmetry == Permutations(Nodes)
StateConstraint == Cardinality(messages) <= MaxMsgs

\* ============================================================================
\* Safety Invariants
\* ============================================================================

ElectionSafety ==
  \A x, y \in leadersInTerm : (x[2] = y[2]) => (x[1] = y[1])

LogMatching ==
  \A a, b \in Nodes :
    \A i \in 1..Len(log[a]) :
      (i <= Len(log[b]) /\ log[a][i].term = log[b][i].term) =>
        \A j \in 1..i : log[a][j] = log[b][j]

\* Checks both live commit prefixes AND immutable committedHistory across CrashRestart.
StateMachineSafety ==
  /\ \A a, b \in committedHistory : (a[1] = b[1]) => (a[2] = b[2] /\ a[3] = b[3])
  /\ \A a, b \in Nodes :
       \A i \in 1..MaxLogLen :
         (i <= commitIndex[a] /\ i <= commitIndex[b]) =>
           (i <= Len(log[a]) /\ i <= Len(log[b]) /\ log[a][i] = log[b][i])

\* Checks durable committedHistory (surviving CrashRestart!) against every leader in
\* terms >= the term in which the entry was committed (Ongaro §5.4.2).
LeaderCompleteness ==
  /\ \A c \in committedHistory, l \in Nodes :
       (role[l] = "leader" /\ currentTerm[l] >= c[4]) =>
         (c[1] <= Len(log[l]) /\ log[l][c[1]].term = c[2] /\ log[l][c[1]].val = c[3])
  /\ \A a, l \in Nodes :
       (role[l] = "leader") =>
         \A i \in 1..commitIndex[a] :
           (i <= Len(log[a]) /\ currentTerm[l] >= currentTerm[a]) =>
             (i <= Len(log[l]) /\ log[l][i] = log[a][i])

====
