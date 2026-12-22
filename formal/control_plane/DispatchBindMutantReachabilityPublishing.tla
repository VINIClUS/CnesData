---- MODULE DispatchBindMutantReachabilityPublishing ----
EXTENDS DispatchBind

PublishingBindNotReached == ~(pc = "bound" /\ run = "PUBLISHING")
====
