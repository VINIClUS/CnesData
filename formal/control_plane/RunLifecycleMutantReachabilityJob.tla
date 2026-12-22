---- MODULE RunLifecycleMutantReachabilityJob ----
EXTENDS RunLifecycle

RenewNotReached ==
    ~(kind = "job" /\ st = "SUCCEEDED" /\ renewed /\ staleRejected)
====
