---- MODULE DispatchBindMutantReachabilityRetry ----
EXTENDS DispatchBind

RetryNotReached == ~(pc = "bound" /\ conflicted /\ runVersion = 1)
====
