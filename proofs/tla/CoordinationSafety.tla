---- MODULE CoordinationSafety ----
\* lean: none
\* crates: defra-raft-core
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
  Holders,
  MaxTick,
  MaxCommit,
  BugSkipExpiryCheck

VARIABLES
  commitIndex,
  nowTick,
  maxFencingToken,
  holder,           \* "none" or h \in Holders
  leaseToken,
  expiresAt,
  activeTokens      \* set of <<h, tok, exp>> granted (for exclusion check)

vars == <<commitIndex, nowTick, maxFencingToken, holder, leaseToken, expiresAt, activeTokens>>

Init ==
  /\ commitIndex = 0
  /\ nowTick = 0
  /\ maxFencingToken = 0
  /\ holder = "none"
  /\ leaseToken = 0
  /\ expiresAt = 0
  /\ activeTokens = {}

AdvanceTick ==
  /\ nowTick < MaxTick
  /\ nowTick' = nowTick + 1
  /\ UNCHANGED <<commitIndex, maxFencingToken, holder, leaseToken, expiresAt, activeTokens>>

Acquire(h, ttl) ==
  /\ h \in Holders
  /\ ttl \in 1..2
  /\ commitIndex < MaxCommit
  /\ LET blocked == IF BugSkipExpiryCheck THEN FALSE ELSE (holder # "none" /\ expiresAt > nowTick)
         nextIdx == commitIndex + 1
         newTok == IF nextIdx > maxFencingToken THEN nextIdx ELSE maxFencingToken + 1
     IN
     /\ ~blocked
     /\ commitIndex' = nextIdx
     /\ maxFencingToken' = newTok
     /\ holder' = h
     /\ leaseToken' = newTok
     /\ expiresAt' = nowTick + ttl
     /\ activeTokens' = activeTokens \cup {<<h, newTok, nowTick + ttl>>}
     /\ UNCHANGED nowTick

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
  /\ UNCHANGED <<nowTick, maxFencingToken, holder, leaseToken>>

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
  /\ UNCHANGED <<nowTick, maxFencingToken>>

Next ==
  \/ AdvanceTick
  \/ \E h \in Holders, ttl \in 1..2 : Acquire(h, ttl)
  \/ \E h \in Holders, ttl \in 1..2 : Renew(h, leaseToken, ttl)
  \/ \E h \in Holders : Release(h, leaseToken)

Spec == Init /\ [][Next]_vars

\* No two distinct unexpired leases exist simultaneously at `nowTick`.
LeaseMutualExclusion ==
  \A a, b \in activeTokens :
    (a[3] > nowTick /\ b[3] > nowTick) => (a = b)

\* Active lease token never exceeds maxFencingToken, and maxFencingToken is monotone.
FencingTokenBounded ==
  (holder # "none") => (leaseToken > 0 /\ leaseToken <= maxFencingToken)

====
