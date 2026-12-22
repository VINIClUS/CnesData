---- MODULE OutboxMutantSinkNotIdempotent ----
EXTENDS Outbox

EveryAppend(e) == Capped(effects[e])
====
