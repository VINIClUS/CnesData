---- MODULE RunLifecycleMutantReclaimTerminal ----
EXTENDS RunLifecycle

ClaimsTerminal == st /= "LEASED" \/ lease = 0
====
