---- MODULE RunLifecycleMutantReachability ----
EXTENDS RunLifecycle

TakeoverNotReached ==
    ~(st = "SUCCEEDED" /\ fence = 2 /\ staleRejected /\ run = "PUBLISHED")
====
