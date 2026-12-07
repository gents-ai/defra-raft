---- MODULE CoordinationSafety ----
\* lean: none
\* crates: defra-raft-core
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
  Holders,
  MaxTick,
  MaxCommit,
  BugSkipExpiryCheck,
  BugSkipTokenCheck

VARIABLES
  commitIndex,
  nowTick,
  maxFencingToken,
  holder,            \* "none" or h \in Holders
  leaseToken,
  expiresAt,
  activeTokens,      \* set of <<h, tok, exp>> granted (for lease mutual exclusion)
  \* Durable Task Queue state (reclaimed across lease expiry + regressed leader clocks)
  taskStatus,        \* "pending" | "claimed" | "completed" | "failed"
  taskHolder,        \* "none" or h \in Holders
  taskToken,
  taskExpiresAt,
  activeTaskClaims,  \* set of <<w, tok, exp>> granted (for task lease mutual exclusion)
  issuedTaskTokens,  \* set of <<w, tok>> ever handed to workers (including zombies)
  completedBy        \* set of <<w, tok, expiredAtAck>> that completed/failed the task

vars == <<commitIndex, nowTick, maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
          taskStatus, taskHolder, taskToken, taskExpiresAt, activeTaskClaims, issuedTaskTokens, completedBy>>

AdvanceClock(cur, stamped) == IF stamped >= cur THEN stamped ELSE cur

NextToken(idx, maxTok) == IF idx > maxTok THEN idx ELSE maxTok + 1

Init ==
  /\ commitIndex = 0
  /\ nowTick = 0
  /\ maxFencingToken = 0
  /\ holder = "none"
  /\ leaseToken = 0
  /\ expiresAt = 0
  /\ activeTokens = {}
  /\ taskStatus = "pending"
  /\ taskHolder = "none"
  /\ taskToken = 0
  /\ taskExpiresAt = 0
  /\ activeTaskClaims = {}
  /\ issuedTaskTokens = {}
  /\ completedBy = {}

AdvanceTick ==
  /\ nowTick < MaxTick
  /\ nowTick' = nowTick + 1
  /\ UNCHANGED <<commitIndex, maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                 taskStatus, taskHolder, taskToken, taskExpiresAt, activeTaskClaims, issuedTaskTokens, completedBy>>

Acquire(h, ttl, stamped) ==
  /\ h \in Holders
  /\ ttl \in 1..2
  /\ stamped \in 0..MaxTick
  /\ commitIndex < MaxCommit
  /\ LET effTick == AdvanceClock(nowTick, stamped)
         blocked == IF BugSkipExpiryCheck THEN FALSE ELSE (holder # "none" /\ expiresAt > effTick)
         nextIdx == commitIndex + 1
         newTok == NextToken(nextIdx, maxFencingToken)
     IN
     /\ ~blocked
     /\ commitIndex' = nextIdx
     /\ nowTick' = effTick
     /\ maxFencingToken' = newTok
     /\ holder' = h
     /\ leaseToken' = newTok
     /\ expiresAt' = effTick + ttl
     /\ activeTokens' = activeTokens \cup {<<h, newTok, effTick + ttl>>}
     /\ UNCHANGED <<taskStatus, taskHolder, taskToken, taskExpiresAt, activeTaskClaims, issuedTaskTokens, completedBy>>

Renew(h, tok, ttl, stamped) ==
  /\ h \in Holders
  /\ ttl \in 1..2
  /\ stamped \in 0..MaxTick
  /\ commitIndex < MaxCommit
  /\ LET effTick == AdvanceClock(nowTick, stamped) IN
     /\ holder = h
     /\ leaseToken = tok
     /\ expiresAt > effTick
     /\ commitIndex' = commitIndex + 1
     /\ nowTick' = effTick
     /\ expiresAt' = effTick + ttl
     /\ activeTokens' = (activeTokens \ {<<h, tok, expiresAt>>}) \cup {<<h, tok, effTick + ttl>>}
     /\ UNCHANGED <<maxFencingToken, holder, leaseToken,
                    taskStatus, taskHolder, taskToken, taskExpiresAt, activeTaskClaims, issuedTaskTokens, completedBy>>

Release(h, tok) ==
  /\ h \in Holders
  /\ commitIndex < MaxCommit
  /\ holder = h
  /\ leaseToken = tok
  /\ commitIndex' = commitIndex + 1
  /\ holder' = "none"
  /\ leaseToken' = 0
  /\ expiresAt' = 0
  /\ activeTokens' = activeTokens \ {<<h, tok, expiresAt>>}
  /\ UNCHANGED <<nowTick, maxFencingToken,
                 taskStatus, taskHolder, taskToken, taskExpiresAt, activeTaskClaims, issuedTaskTokens, completedBy>>

Next ==
  \/ AdvanceTick
  \/ \E h \in Holders, ttl \in 1..2, stamped \in 0..MaxTick : Acquire(h, ttl, stamped)
  \/ \E h \in Holders, ttl \in 1..2, stamped \in 0..MaxTick : Renew(h, leaseToken, ttl, stamped)
  \/ \E h \in Holders : Release(h, leaseToken)

Spec == Init /\ [][Next]_vars

\* ============================================================================
\* Durable Task Queue Sub-Spec (fencing tokens, lease reclaim, heartbeat, ack,
\* nack, fail, zombie workers, and regressed leader clocks via `AdvanceClock`).
\* ============================================================================

TaskClaim(w, ttl, stamped) ==
  /\ w \in Holders
  /\ ttl \in 1..2
  /\ stamped \in 0..MaxTick
  /\ commitIndex < MaxCommit
  /\ LET effTick == AdvanceClock(nowTick, stamped)
         claimable == IF BugSkipExpiryCheck
                      THEN taskStatus \in {"pending", "claimed"}
                      ELSE (taskStatus = "pending" \/ (taskStatus = "claimed" /\ taskExpiresAt <= effTick))
         nextIdx == commitIndex + 1
         newTok == NextToken(nextIdx, maxFencingToken)
     IN
     /\ claimable
     /\ commitIndex' = nextIdx
     /\ nowTick' = effTick
     /\ maxFencingToken' = newTok
     /\ taskStatus' = "claimed"
     /\ taskHolder' = w
     /\ taskToken' = newTok
     /\ taskExpiresAt' = effTick + ttl
     /\ activeTaskClaims' = activeTaskClaims \cup {<<w, newTok, effTick + ttl>>}
     /\ issuedTaskTokens' = issuedTaskTokens \cup {<<w, newTok>>}
     /\ UNCHANGED <<holder, leaseToken, expiresAt, activeTokens, completedBy>>

TaskHeartbeat(w, tok, ttl, stamped) ==
  /\ <<w, tok>> \in issuedTaskTokens
  /\ ttl \in 1..2
  /\ stamped \in 0..MaxTick
  /\ commitIndex < MaxCommit
  /\ taskStatus = "claimed"
  /\ LET effTick == AdvanceClock(nowTick, stamped) IN
     /\ taskExpiresAt > effTick
     /\ taskHolder = w
     /\ taskToken = tok
     /\ commitIndex' = commitIndex + 1
     /\ nowTick' = effTick
     /\ taskExpiresAt' = effTick + ttl
     /\ activeTaskClaims' = (activeTaskClaims \ {<<w, tok, taskExpiresAt>>}) \cup {<<w, tok, effTick + ttl>>}
     /\ UNCHANGED <<maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                    taskStatus, taskHolder, taskToken, issuedTaskTokens, completedBy>>

\* Any worker holding a previously issued (w, tok) — including a stale zombie worker! —
\* attempts to acknowledge or fail the task at monotonic `AdvanceClock(nowTick, stamped)`.
\* `BugSkipTokenCheck` skips ONLY holder/token equality (preserving expiry check) so
\* `MCCoord_Red_SkipTokenCheck` genuinely detects stale-token zombie acks!
TaskTerminate(w, tok, stamped, newStatus) ==
  /\ <<w, tok>> \in issuedTaskTokens
  /\ stamped \in 0..MaxTick
  /\ newStatus \in {"completed", "failed"}
  /\ commitIndex < MaxCommit
  /\ taskStatus = "claimed"
  /\ LET effTick == AdvanceClock(nowTick, stamped)
         expired == taskExpiresAt <= effTick
         tokenOk == IF BugSkipTokenCheck THEN TRUE ELSE (taskHolder = w /\ taskToken = tok)
     IN
     /\ ~expired
     /\ tokenOk
     /\ commitIndex' = commitIndex + 1
     /\ nowTick' = effTick
     /\ taskStatus' = newStatus
     /\ taskExpiresAt' = 0
     /\ activeTaskClaims' = activeTaskClaims \ {<<taskHolder, taskToken, taskExpiresAt>>}
     /\ completedBy' = completedBy \cup {<<w, tok, expired>>}
     /\ UNCHANGED <<maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                    taskHolder, taskToken, issuedTaskTokens>>

TaskNack(w, tok, stamped) ==
  /\ <<w, tok>> \in issuedTaskTokens
  /\ stamped \in 0..MaxTick
  /\ commitIndex < MaxCommit
  /\ taskStatus = "claimed"
  /\ LET effTick == AdvanceClock(nowTick, stamped) IN
     /\ taskExpiresAt > effTick
     /\ taskHolder = w
     /\ taskToken = tok
     /\ commitIndex' = commitIndex + 1
     /\ nowTick' = effTick
     /\ taskStatus' = "pending"
     /\ taskHolder' = "none"
     /\ taskExpiresAt' = 0
     /\ activeTaskClaims' = activeTaskClaims \ {<<w, tok, taskExpiresAt>>}
     /\ UNCHANGED <<maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                    taskToken, issuedTaskTokens, completedBy>>

NextTaskQueue ==
  \/ AdvanceTick
  \/ \E w \in Holders, ttl \in 1..2, stamped \in 0..MaxTick : TaskClaim(w, ttl, stamped)
  \/ \E claim \in issuedTaskTokens, ttl \in 1..2, stamped \in 0..MaxTick : TaskHeartbeat(claim[1], claim[2], ttl, stamped)
  \/ \E claim \in issuedTaskTokens, stamped \in 0..MaxTick, st \in {"completed", "failed"} : TaskTerminate(claim[1], claim[2], stamped, st)
  \/ \E claim \in issuedTaskTokens, stamped \in 0..MaxTick : TaskNack(claim[1], claim[2], stamped)

SpecTaskQueue == Init /\ [][NextTaskQueue]_vars

\* ============================================================================
\* Safety Invariants
\* ============================================================================

\* No two distinct unexpired leases exist simultaneously at `nowTick`.
LeaseMutualExclusion ==
  \A a, b \in activeTokens :
    (a[3] > nowTick /\ b[3] > nowTick) => (a = b)

\* No two distinct unexpired task claims exist simultaneously at `nowTick`.
TaskLeaseMutualExclusion ==
  \A a, b \in activeTaskClaims :
    (a[3] > nowTick /\ b[3] > nowTick) => (a = b)

\* Active lease token never exceeds maxFencingToken, and maxFencingToken is monotone.
FencingTokenBounded ==
  (holder # "none") => (leaseToken > 0 /\ leaseToken <= maxFencingToken)

\* A completed/failed task has at most one winner, holding the latest fencing token and an unexpired lease.
TaskSingleWinner ==
  /\ Cardinality(completedBy) <= 1
  /\ \A c \in completedBy :
       /\ c[1] = taskHolder
       /\ c[2] = taskToken
       /\ c[2] = maxFencingToken
       /\ ~c[3]

====
