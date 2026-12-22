---- MODULE DispatchBindMutantReachabilityPublishing ----
EXTENDS DispatchBind

PublishingAcceptNotReached == ~(pc = "accepted" /\ run = "PUBLISHING")
====
