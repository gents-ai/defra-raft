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
  holder,           \* "none" or h \in Holders
  leaseToken,
  expiresAt,
  activeTokens,     \* set of <<h, tok, exp>> granted (for exclusion check)
  \* Durable Task Queue state (reclaimed across lease expiry + regressed leader clocks)
  taskStatus,       \* "pending" | "claimed" | "completed"
  taskHolder,       \* "none" or h \in Holders
  taskToken,
  taskExpiresAt,
  issuedTaskTokens, \* set of <<h, tok>> ever handed to workers (including zombies)
  completedBy       \* set of <<h, tok, expiredAtAck>> that acknowledged the task

vars == <<commitIndex, nowTick, maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
          taskStatus, taskHolder, taskToken, taskExpiresAt, issuedTaskTokens, completedBy>>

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
  /\ issuedTaskTokens = {}
  /\ completedBy = {}

AdvanceTick ==
  /\ nowTick < MaxTick
  /\ nowTick' = nowTick + 1
  /\ UNCHANGED <<commitIndex, maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                 taskStatus, taskHolder, taskToken, taskExpiresAt, issuedTaskTokens, completedBy>>

Acquire(h, ttl) ==
  /\ h \in Holders
  /\ ttl \in 1..2
  /\ commitIndex < MaxCommit
  /\ LET blocked == IF BugSkipExpiryCheck THEN FALSE ELSE (holder # "none" /\ expiresAt > nowTick)
         nextIdx == commitIndex + 1
         newTok == NextToken(nextIdx, maxFencingToken)
     IN
     /\ ~blocked
     /\ commitIndex' = nextIdx
     /\ maxFencingToken' = newTok
     /\ holder' = h
     /\ leaseToken' = newTok
     /\ expiresAt' = nowTick + ttl
     /\ activeTokens' = activeTokens \cup {<<h, newTok, nowTick + ttl>>}
     /\ UNCHANGED <<nowTick, taskStatus, taskHolder, taskToken, taskExpiresAt, issuedTaskTokens, completedBy>>

Renew(h, tok, ttl) ==
  /\ h \in Holders
  /\ ttl \in 1..2
  /\ commitIndex < MaxCommit
  /\ holder = h
  /\ leaseToken = tok
  /\ expiresAt > nowTick
  /\ commitIndex' = commitIndex + 1
  /\ expiresAt' = nowTick + ttl
  /\ activeTokens' = (activeTokens \ {<<h, tok, expiresAt>>}) \cup {<<h, tok, nowTick + ttl>>}
  /\ UNCHANGED <<nowTick, maxFencingToken, holder, leaseToken,
                 taskStatus, taskHolder, taskToken, taskExpiresAt, issuedTaskTokens, completedBy>>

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
                 taskStatus, taskHolder, taskToken, taskExpiresAt, issuedTaskTokens, completedBy>>

Next ==
  \/ AdvanceTick
  \/ \E h \in Holders, ttl \in 1..2 : Acquire(h, ttl)
  \/ \E h \in Holders, ttl \in 1..2 : Renew(h, leaseToken, ttl)
  \/ \E h \in Holders : Release(h, leaseToken)

Spec == Init /\ [][Next]_vars

\* ============================================================================
\* Durable Task Queue Sub-Spec (fencing tokens, lease reclaim, zombie workers,
\* and regressed leader wall clocks clamped by `AdvanceClock`).
\* ============================================================================

TaskClaim(w, ttl, stamped) ==
  /\ w \in Holders
  /\ ttl \in 1..2
  /\ stamped \in 0..MaxTick   \* includes regressed leader clocks stamped < nowTick!
  /\ commitIndex < MaxCommit
  /\ LET effTick == AdvanceClock(nowTick, stamped)
         claimable == taskStatus = "pending" \/ (taskStatus = "claimed" /\ taskExpiresAt <= effTick)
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
     /\ issuedTaskTokens' = issuedTaskTokens \cup {<<w, newTok>>}
     /\ UNCHANGED <<holder, leaseToken, expiresAt, activeTokens, completedBy>>

\* Any worker holding a previously issued (w, tok) — including a stale zombie worker! —
\* attempts to acknowledge completion.
TaskAck(w, tok) ==
  /\ <<w, tok>> \in issuedTaskTokens
  /\ commitIndex < MaxCommit
  /\ taskStatus = "claimed"
  /\ LET expired == taskExpiresAt <= nowTick
         valid == IF BugSkipTokenCheck THEN TRUE
                  ELSE (~expired /\ taskHolder = w /\ taskToken = tok)
     IN
     /\ valid
     /\ commitIndex' = commitIndex + 1
     /\ taskStatus' = "completed"
     /\ completedBy' = completedBy \cup {<<w, tok, expired>>}
     /\ UNCHANGED <<nowTick, maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                    taskHolder, taskToken, taskExpiresAt, issuedTaskTokens>>

TaskNack(w, tok) ==
  /\ <<w, tok>> \in issuedTaskTokens
  /\ commitIndex < MaxCommit
  /\ taskStatus = "claimed"
  /\ taskExpiresAt > nowTick
  /\ taskHolder = w
  /\ taskToken = tok
  /\ commitIndex' = commitIndex + 1
  /\ taskStatus' = "pending"
  /\ taskHolder' = "none"
  /\ taskExpiresAt' = 0
  /\ UNCHANGED <<nowTick, maxFencingToken, holder, leaseToken, expiresAt, activeTokens,
                 taskToken, issuedTaskTokens, completedBy>>

NextTaskQueue ==
  \/ AdvanceTick
  \/ \E w \in Holders, ttl \in 1..2, stamped \in 0..MaxTick : TaskClaim(w, ttl, stamped)
  \/ \E claim \in issuedTaskTokens : TaskAck(claim[1], claim[2])
  \/ \E claim \in issuedTaskTokens : TaskNack(claim[1], claim[2])

SpecTaskQueue == Init /\ [][NextTaskQueue]_vars

\* ============================================================================
\* Safety Invariants
\* ============================================================================

\* No two distinct unexpired leases exist simultaneously at `nowTick`.
LeaseMutualExclusion ==
  \A a, b \in activeTokens :
    (a[3] > nowTick /\ b[3] > nowTick) => (a = b)

\* Active lease token never exceeds maxFencingToken, and maxFencingToken is monotone.
FencingTokenBounded ==
  (holder # "none") => (leaseToken > 0 /\ leaseToken <= maxFencingToken)

\* A completed task has at most one winner, holding the latest fencing token and an unexpired lease.
TaskSingleWinner ==
  /\ Cardinality(completedBy) <= 1
  /\ \A c \in completedBy :
       /\ c[1] = taskHolder
       /\ c[2] = taskToken
       /\ c[2] = maxFencingToken
       /\ ~c[3]

====
