---- MODULE MCRaftTrace_Green ----
EXTENDS RaftTrace

LiveTrace == <<
  [event |-> [kind |-> "Init"],
   state |-> [currentTerm |-> ("n1" :> 0 @@ "n2" :> 0 @@ "n3" :> 0),
              votedFor |-> ("n1" :> "nil" @@ "n2" :> "nil" @@ "n3" :> "nil"),
              log |-> ("n1" :> <<>> @@ "n2" :> <<>> @@ "n3" :> <<>>),
              role |-> ("n1" :> "follower" @@ "n2" :> "follower" @@ "n3" :> "follower"),
              commitIndex |-> ("n1" :> 0 @@ "n2" :> 0 @@ "n3" :> 0),
              leaderFresh |-> ("n1" :> FALSE @@ "n2" :> FALSE @@ "n3" :> FALSE)]],
  [event |-> [kind |-> "StartPreVote", node |-> "n1"],
   state |-> [currentTerm |-> ("n1" :> 0 @@ "n2" :> 0 @@ "n3" :> 0),
              votedFor |-> ("n1" :> "nil" @@ "n2" :> "nil" @@ "n3" :> "nil"),
              log |-> ("n1" :> <<>> @@ "n2" :> <<>> @@ "n3" :> <<>>),
              role |-> ("n1" :> "pre_candidate" @@ "n2" :> "follower" @@ "n3" :> "follower"),
              commitIndex |-> ("n1" :> 0 @@ "n2" :> 0 @@ "n3" :> 0),
              leaderFresh |-> ("n1" :> FALSE @@ "n2" :> FALSE @@ "n3" :> FALSE)]]
>>
====
