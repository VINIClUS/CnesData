---- MODULE OutboxMutantMarkBeforeAppend ----
EXTENDS Outbox

ReadyBeforeAppend(d) == pc[d] \in {"checked", "appended"}
====
