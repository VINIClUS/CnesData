---- MODULE DispatchBindMutantReachabilityCancel ----
EXTENDS DispatchBind

CompensationNotReached == ~(pc = "raised" /\ dispatch = "CANCELED" /\ run = "PROCESSING")
====
