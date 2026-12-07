---- MODULE RaftTrace ----
\* lean: RaftDecisions.termAction, RaftDecisions.voteDecision, RaftDecisions.appendDecision, RaftDecisions.mayAdvanceCommit
\* crates: defra-raft-core
\*
\* Refinement-based TLA+ Trace Validator for real Rust `RaftNode` execution traces.
\* Every step in `Trace` (captured directly from live `defra-raft-core` runs) must be
\* justified by an enabled transition of `RaftSafety` (with every delivered RPC already
\* present in `messages`, every decision governed by the Lean decision tables, and every
\* resulting node state matching Rust's concrete `currentTerm`, `votedFor`, `log`, `role`,
\* `commitIndex`, and `leaderFresh`).
\*
\* Because `CHECK_DEADLOCK TRUE` is enabled and only the final trace index (`l = Len(Trace)`)
\* allows stuttering, ANY illegal Rust transition causes TLC to deadlock at the exact
\* diverging step `l`!
EXTENDS RaftSafety, LeanDecision_RaftDecisions

CONSTANT Trace

VARIABLE l

traceVars == <<vars, l>>

StateMatches(idx) ==
  LET s == Trace[idx].state IN
  /\ currentTerm = s.currentTerm
  /\ votedFor = s.votedFor
  /\ log = s.log
  /\ role = s.role
  /\ commitIndex = s.commitIndex
  /\ leaderFresh = s.leaderFresh

StateMatchesPrime(idx) ==
  LET s == Trace[idx].state IN
  /\ currentTerm' = s.currentTerm
  /\ votedFor' = s.votedFor
  /\ log' = s.log
  /\ role' = s.role
  /\ commitIndex' = s.commitIndex
  /\ leaderFresh' = s.leaderFresh

TraceInit ==
  /\ Init
  /\ l = 1
  /\ StateMatches(1)

\* Broadcast helper: add leader `n`'s AppendEntriesReq for every peer `dst` matching
\* the prevIndex recorded in the trace (or full tail from any valid prefix).
BroadcastAppendMsgs(n, newLog, newTerm, newCommit, prevMap) ==
  {[type |-> "AppendEntriesReq", term |-> newTerm, from |-> n, to |-> dst,
    prevIndex |-> prevMap[dst],
    prevTerm |-> IF prevMap[dst] = 0 THEN 0 ELSE newLog[prevMap[dst]].term,
    entries |-> SubSeq(newLog, prevMap[dst] + 1, Len(newLog)),
    leaderCommit |-> newCommit]
   : dst \in Nodes \ {n}}

\* Rust `tick()` -> `StartPreVote`
TraceStartPreVote(ev) ==
  /\ ev.kind = "StartPreVote"
  /\ StartPreVote(ev.node)

\* Rust `tick()` -> `StartElectionDirect`
TraceStartElectionDirect(ev) ==
  /\ ev.kind = "StartElectionDirect"
  /\ StartElectionDirect(ev.node)

\* Rust `step_message(PreVoteReq)` -> `RaftSafety!HandlePreVoteReq`
TraceHandlePreVoteReq(ev) ==
  /\ ev.kind = "HandlePreVoteReq"
  /\ \E m \in messages :
       /\ m.type = "PreVoteReq"
       /\ m.from = ev.from /\ m.to = ev.node /\ m.term = ev.term
       /\ HandlePreVoteReq(m)

\* Rust `step_message(PreVoteResp)` -> `RaftSafety!HandlePreVoteResp` (or rejected/ignored)
TraceHandlePreVoteResp(ev) ==
  /\ ev.kind = "HandlePreVoteResp"
  /\ \E m \in messages :
       /\ m.type = "PreVoteResp"
       /\ m.from = ev.from /\ m.to = ev.node /\ m.term = ev.term /\ m.granted = ev.granted
       /\ IF role[ev.node] = "pre_candidate" /\ m.term = currentTerm[ev.node] + 1 /\ m.granted THEN
            HandlePreVoteResp(m)
          ELSE IF role[ev.node] = "pre_candidate" /\ ~m.granted /\ m.term > currentTerm[ev.node] + 1 THEN
            /\ currentTerm' = [currentTerm EXCEPT ![ev.node] = m.term]
            /\ votedFor' = [votedFor EXCEPT ![ev.node] = Nil]
            /\ role' = [role EXCEPT ![ev.node] = "follower"]
            /\ votesGranted' = [votesGranted EXCEPT ![ev.node] = {}]
            /\ preVotesGranted' = [preVotesGranted EXCEPT ![ev.node] = {}]
            /\ leaderFresh' = [leaderFresh EXCEPT ![ev.node] = FALSE]
            /\ UNCHANGED <<log, commitIndex, matchIndex, messages, leadersInTerm, committedHistory>>
          ELSE
            UNCHANGED vars

\* Rust `step_message(RequestVoteReq)` -> `RaftSafety!HandleRequestVoteReq`
TraceHandleRequestVoteReq(ev) ==
  /\ ev.kind = "HandleRequestVoteReq"
  /\ \E m \in messages :
       /\ m.type = "RequestVoteReq"
       /\ m.from = ev.from /\ m.to = ev.node /\ m.term = ev.term
       /\ HandleRequestVoteReq(m)

\* Rust `step_message(RequestVoteResp)`:
\* Either delegates directly to `HandleRequestVoteResp` (step-down / non-quorum / ignored),
\* OR (when quorum is reached) atomically executes `become_leader`: transitions to leader,
\* sets `leaderFresh = TRUE`, appends the current-term `noop` barrier, and broadcasts AppendEntries.
TraceHandleRequestVoteResp(ev) ==
  /\ ev.kind = "HandleRequestVoteResp"
  /\ \E m \in messages :
       /\ m.type = "RequestVoteResp"
       /\ m.from = ev.from /\ m.to = ev.node /\ m.term = ev.term /\ m.granted = ev.granted
       /\ LET n == m.to
              tAct == termAction(CmpNat(m.term, currentTerm[n]), role[n])
          IN
          IF tAct = "keep_role" /\ role[n] = "candidate" /\ m.granted /\ IsQuorum(votesGranted[n] \cup {m.from}) THEN
            LET newVotes == votesGranted[n] \cup {m.from}
                newLog == Append(log[n], [term |-> currentTerm[n], val |-> "noop"])
            IN
            /\ role' = [role EXCEPT ![n] = "leader"]
            /\ votesGranted' = [votesGranted EXCEPT ![n] = newVotes]
            /\ log' = [log EXCEPT ![n] = newLog]
            /\ matchIndex' = [matchIndex EXCEPT ![n] = [p \in Nodes |-> IF p = n THEN Len(newLog) ELSE 0]]
            /\ leaderFresh' = [leaderFresh EXCEPT ![n] = TRUE]
            /\ leadersInTerm' = leadersInTerm \cup {<<n, currentTerm[n]>>}
            /\ messages' = messages \cup BroadcastAppendMsgs(n, newLog, currentTerm[n], commitIndex[n], ev.prevMap)
            /\ UNCHANGED <<currentTerm, votedFor, commitIndex, preVotesGranted, committedHistory>>
          ELSE
            HandleRequestVoteResp(m)

\* Rust `propose_command`: appends command on leader and broadcasts AppendEntriesReq.
TraceClientRequest(ev) ==
  /\ ev.kind = "ClientRequest"
  /\ LET n == ev.node
         newLog == Append(log[n], [term |-> currentTerm[n], val |-> ev.val])
     IN
     /\ role[n] = "leader"
     /\ log' = [log EXCEPT ![n] = newLog]
     /\ matchIndex' = [matchIndex EXCEPT ![n][n] = Len(newLog)]
     /\ messages' = messages \cup BroadcastAppendMsgs(n, newLog, currentTerm[n], commitIndex[n], ev.prevMap)
     /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, votesGranted,
                    preVotesGranted, leaderFresh, leadersInTerm, committedHistory>>

\* Rust leader heartbeat `tick()` -> broadcasts AppendEntriesReq without mutating node state.
TraceLeaderHeartbeat(ev) ==
  /\ ev.kind = "LeaderHeartbeat"
  /\ LET n == ev.node IN
     /\ role[n] = "leader"
     /\ messages' = messages \cup BroadcastAppendMsgs(n, log[n], currentTerm[n], commitIndex[n], ev.prevMap)
     /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                    preVotesGranted, matchIndex, leaderFresh, leadersInTerm, committedHistory>>

\* Rust leader `CheckQuorum` timeout -> steps down to follower in current term.
TraceCheckQuorumStepDown(ev) ==
  /\ ev.kind = "CheckQuorumStepDown"
  /\ LET n == ev.node IN
     /\ role[n] = "leader"
     /\ role' = [role EXCEPT ![n] = "follower"]
     /\ votesGranted' = [votesGranted EXCEPT ![n] = {}]
     /\ preVotesGranted' = [preVotesGranted EXCEPT ![n] = {}]
     /\ leaderFresh' = [leaderFresh EXCEPT ![n] = FALSE]
     /\ UNCHANGED <<currentTerm, votedFor, log, commitIndex, matchIndex, messages,
                    leadersInTerm, committedHistory>>

\* Rust `step_message(AppendEntriesReq)` -> `RaftSafety!HandleAppendEntriesReq`
TraceHandleAppendEntriesReq(ev) ==
  /\ ev.kind = "HandleAppendEntriesReq"
  /\ \E m \in messages :
       /\ m.type = "AppendEntriesReq"
       /\ m.from = ev.from /\ m.to = ev.node /\ m.term = ev.term
       /\ m.prevIndex = ev.prevIndex /\ m.leaderCommit = ev.leaderCommit
       /\ Len(m.entries) = ev.entriesLen
       /\ HandleAppendEntriesReq(m)

\* Rust `step_message(AppendEntriesResp)`:
\* Updates `matchIndex` (or steps down on higher term), optionally advances `commitIndex`
\* via Lean `mayAdvanceCommit`, and optionally sends a follow-up `AppendEntriesReq` on conflict/catchup.
TraceHandleAppendEntriesResp(ev) ==
  /\ ev.kind = "HandleAppendEntriesResp"
  /\ \E m \in messages :
       /\ m.type = "AppendEntriesResp"
       /\ m.from = ev.from /\ m.to = ev.node /\ m.term = ev.term
       /\ m.success = ev.success /\ m.matchIdx = ev.matchIdx
       /\ LET n == m.to
              tAct == termAction(CmpNat(m.term, currentTerm[n]), role[n])
          IN
          IF tAct = "step_down" THEN
            HandleAppendEntriesResp(m)
          ELSE IF tAct = "keep_role" /\ role[n] = "leader" /\ m.success THEN
            LET newPeerMatch == IF m.matchIdx > matchIndex[n][m.from] THEN m.matchIdx ELSE matchIndex[n][m.from]
                newMatch == [matchIndex EXCEPT ![n][m.from] = newPeerMatch]
                targetCommit == ev.newCommit
                commitAdvances == targetCommit > commitIndex[n]
                agree == {p \in Nodes : newMatch[n][p] >= targetCommit}
                followup == IF ev.hasFollowup THEN
                              {[type |-> "AppendEntriesReq", term |-> currentTerm[n], from |-> n, to |-> m.from,
                                prevIndex |-> ev.followupPrev,
                                prevTerm |-> IF ev.followupPrev = 0 THEN 0 ELSE log[n][ev.followupPrev].term,
                                entries |-> SubSeq(log[n], ev.followupPrev + 1, Len(log[n])),
                                leaderCommit |-> targetCommit]}
                            ELSE {}
            IN
            /\ IF commitAdvances THEN
                 /\ targetCommit \in 1..Len(log[n])
                 /\ mayAdvanceCommit(log[n][targetCommit].term = currentTerm[n], IsQuorum(agree), TRUE)
                 /\ commitIndex' = [commitIndex EXCEPT ![n] = targetCommit]
                 /\ committedHistory' = committedHistory \cup
                      {<<i, log[n][i].term, log[n][i].val, currentTerm[n]>> : i \in (commitIndex[n] + 1)..targetCommit}
               ELSE
                 /\ targetCommit = commitIndex[n]
                 /\ UNCHANGED <<commitIndex, committedHistory>>
            /\ matchIndex' = newMatch
            /\ messages' = messages \cup followup
            /\ UNCHANGED <<currentTerm, votedFor, log, role, votesGranted, preVotesGranted,
                           leaderFresh, leadersInTerm>>
          ELSE IF tAct = "keep_role" /\ role[n] = "leader" /\ ~m.success THEN
            LET followup == IF ev.hasFollowup THEN
                              {[type |-> "AppendEntriesReq", term |-> currentTerm[n], from |-> n, to |-> m.from,
                                prevIndex |-> ev.followupPrev,
                                prevTerm |-> IF ev.followupPrev = 0 THEN 0 ELSE log[n][ev.followupPrev].term,
                                entries |-> SubSeq(log[n], ev.followupPrev + 1, Len(log[n])),
                                leaderCommit |-> commitIndex[n]]}
                            ELSE {}
            IN
            /\ messages' = messages \cup followup
            /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                           preVotesGranted, matchIndex, leaderFresh, leadersInTerm, committedHistory>>
          ELSE
            UNCHANGED vars

\* Rust `CrashRestart`: wipes volatile state, preserves durable `(currentTerm, votedFor, log)`.
TraceCrashRestart(ev) ==
  /\ ev.kind = "CrashRestart"
  /\ CrashRestart(ev.node)

TraceNext ==
  \/ /\ l < Len(Trace)
     /\ l' = l + 1
     /\ LET ev == Trace[l + 1].event IN
        \/ TraceStartPreVote(ev)
        \/ TraceStartElectionDirect(ev)
        \/ TraceHandlePreVoteReq(ev)
        \/ TraceHandlePreVoteResp(ev)
        \/ TraceHandleRequestVoteReq(ev)
        \/ TraceHandleRequestVoteResp(ev)
        \/ TraceClientRequest(ev)
        \/ TraceLeaderHeartbeat(ev)
        \/ TraceCheckQuorumStepDown(ev)
        \/ TraceHandleAppendEntriesReq(ev)
        \/ TraceHandleAppendEntriesResp(ev)
        \/ TraceCrashRestart(ev)
     /\ StateMatchesPrime(l')
  \/ /\ l = Len(Trace)
     /\ UNCHANGED traceVars

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

====
