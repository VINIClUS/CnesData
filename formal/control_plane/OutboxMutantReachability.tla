---- MODULE OutboxMutantReachability ----
EXTENDS Outbox

RedeliveryNotReached == \A e \in Events : ~(appends[e] = 2 /\ mark[e] /= Pending)
====
