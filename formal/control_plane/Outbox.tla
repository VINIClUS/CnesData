--------------------------------- MODULE Outbox ---------------------------------
\* A page is any subset of events (stale index included), so cursor position is left out.
\* The sink is one create-only put keyed by event_id; event creation is left out.
EXTENDS Naturals

CONSTANTS Events, Dispatchers

Pending == "pending"

VARIABLES mark, effects, appends, pc, page, event

vars == <<mark, effects, appends, pc, page, event>>

Capped(n) == IF n < 2 THEN n + 1 ELSE n
SinkEffect(e) == IF effects[e] = 0 THEN 1 ELSE effects[e]
MarkReady(d) == pc[d] = "appended"
MarkAllowed(d, e) == mark[e] = Pending

Init ==
    /\ mark = [e \in Events |-> Pending]
    /\ effects = [e \in Events |-> 0]
    /\ appends = [e \in Events |-> 0]
    /\ pc = [d \in Dispatchers |-> "idle"]
    /\ page = [d \in Dispatchers |-> {}]
    /\ event \in [Dispatchers -> Events]

ReadPage(d) ==
    /\ pc[d] = "idle"
    /\ \E candidates \in SUBSET Events \ {{}} : page' = [page EXCEPT ![d] = candidates]
    /\ pc' = [pc EXCEPT ![d] = "paged"]
    /\ UNCHANGED <<mark, effects, appends, event>>

Done(d) ==
    /\ page' = [page EXCEPT ![d] = @ \ {event[d]}]
    /\ pc' = [pc EXCEPT ![d] = "paged"]

Revalidate(d, e) ==
    /\ pc[d] = "paged" /\ e \in page[d]
    /\ event' = [event EXCEPT ![d] = e]
    /\ IF mark[e] = Pending
       THEN pc' = [pc EXCEPT ![d] = "checked"] /\ UNCHANGED page
       ELSE page' = [page EXCEPT ![d] = @ \ {e}] /\ UNCHANGED pc
    /\ UNCHANGED <<mark, effects, appends>>

Append(d) ==
    /\ pc[d] = "checked"
    /\ effects' = [effects EXCEPT ![event[d]] = SinkEffect(event[d])]
    /\ appends' = [appends EXCEPT ![event[d]] = Capped(@)]
    /\ pc' = [pc EXCEPT ![d] = "appended"]
    /\ UNCHANGED <<mark, page, event>>

Fail(d) ==
    /\ pc[d] \in {"checked", "appended"}
    /\ Done(d)
    /\ UNCHANGED <<mark, effects, appends, event>>

Mark(d) ==
    /\ MarkReady(d)
    /\ IF MarkAllowed(d, event[d])
       THEN mark' = [mark EXCEPT ![event[d]] = d]
       ELSE UNCHANGED mark
    /\ Done(d)
    /\ UNCHANGED <<effects, appends, event>>

Stop(d) ==
    /\ pc[d] /= "idle"
    /\ pc' = [pc EXCEPT ![d] = "idle"]
    /\ page' = [page EXCEPT ![d] = {}]
    /\ UNCHANGED <<mark, effects, appends, event>>

Next ==
    \E d \in Dispatchers :
        \/ ReadPage(d) \/ Append(d) \/ Fail(d) \/ Mark(d) \/ Stop(d)
        \/ \E e \in Events : Revalidate(d, e)

Spec == Init /\ [][Next]_vars

DeliveredHasEffect == \A e \in Events : mark[e] /= Pending => effects[e] >= 1
NoEffectTwice == \A e \in Events : effects[e] <= 1
DeliveryIsFinal == [][\A e \in Events : mark[e] /= Pending => mark'[e] = mark[e]]_vars

=============================================================================
