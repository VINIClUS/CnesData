---- MODULE DispatchBindMutantReachability ----
EXTENDS DispatchBind

LateBindNotReached == ~(pc = "bound" /\ finishedBeforeBind /\ run = "PUBLISHED")
====
