------------------------------ MODULE RunLifecycle ------------------------------
\* One job or one unit per behaviour. Clock is a lease countdown. Dispatch and billing checks,
\* outbox writes and run fan-in are left out; claim and renew are one atomic step each.
EXTENDS Naturals

CONSTANTS Owners, Attempts, MaxFence

JobTransitions == {
    <<"PENDING", "LEASED">>,
    <<"LEASED", "SUCCEEDED">>,
    <<"LEASED", "FAILED_RETRYABLE">>,
    <<"LEASED", "FAILED_FINAL">>,
    <<"LEASED", "CANCEL_REQUESTED">>,
    <<"FAILED_RETRYABLE", "LEASED">>,
    <<"CANCEL_REQUESTED", "CANCELED">> }

RunTransitions == {
    <<"PLANNED", "WAITING_INPUTS">>,
    <<"PLANNED", "PROCESSING">>,
    <<"PLANNED", "CANCEL_REQUESTED">>,
    <<"WAITING_INPUTS", "PROCESSING">>,
    <<"WAITING_INPUTS", "FAILED">>,
    <<"WAITING_INPUTS", "CANCEL_REQUESTED">>,
    <<"PROCESSING", "PUBLISHING">>,
    <<"PROCESSING", "FAILED">>,
    <<"PROCESSING", "CANCEL_REQUESTED">>,
    <<"PUBLISHING", "PUBLISHED">>,
    <<"PUBLISHING", "PUBLISHED_DEGRADED">>,
    <<"PUBLISHING", "FAILED">>,
    <<"CANCEL_REQUESTED", "CANCELED">> }

UnitTransitions == {
    <<"PENDING", "LEASED">>,
    <<"LEASED", "SUCCEEDED">>,
    <<"LEASED", "SUCCEEDED_DEGRADED">>,
    <<"LEASED", "FAILED_RETRYABLE">>,
    <<"LEASED", "FAILED_FINAL">>,
    <<"FAILED_RETRYABLE", "LEASED">> }

UnitCancelFrom == {"PENDING", "LEASED", "FAILED_RETRYABLE"}

JobTerminal == {"SUCCEEDED", "FAILED_FINAL", "CANCELED"}
UnitTerminal == {"SUCCEEDED", "SUCCEEDED_DEGRADED", "FAILED_FINAL", "CANCELED"}
RunTerminal == {"PUBLISHED", "PUBLISHED_DEGRADED", "FAILED", "CANCELED"}
NoOwner == "none"
LeaseTicks == 2

VARIABLES kind, run, st, fence, owner, lease, att,
          staleCommit, liveTakeover, revived, lateCommit, staleRejected, renewed

history == <<staleCommit, liveTakeover, revived, lateCommit, staleRejected, renewed>>
vars == <<kind, run, st, fence, owner, lease, att, history>>

Table == IF kind = "job" THEN JobTransitions ELSE UnitTransitions
Terminal == IF kind = "job" THEN JobTerminal ELSE UnitTerminal
Record == <<st, fence, owner>>
Idle == [pc |-> "idle", fence |-> 0, owner |-> NoOwner, snap |-> <<"PENDING", 0, NoOwner>>]

FenceOk(a) == att[a].fence = fence
CasOk(a) == att[a].snap = Record
LeaseClaimable == lease = 0
Claimable == IF st = "LEASED" THEN LeaseClaimable ELSE <<st, "LEASED">> \in Table
RenewAllowed == lease > 0
NextFence == fence + 1
RunAllowsClaim == kind = "job" \/ run = "PROCESSING"
RunAllowsCommit == kind = "job" \/ run = "PROCESSING"
Holds(a) == st = "LEASED" /\ FenceOk(a) /\ att[a].owner = owner /\ lease > 0

Init ==
    /\ kind \in {"job", "unit"}
    /\ run = IF kind = "job" THEN "PROCESSING" ELSE "PLANNED"
    /\ st = "PENDING" /\ fence = 0 /\ owner = NoOwner /\ lease = 0
    /\ att = [a \in Attempts |-> Idle]
    /\ staleCommit = FALSE /\ liveTakeover = FALSE /\ revived = FALSE
    /\ lateCommit = FALSE /\ staleRejected = FALSE /\ renewed = FALSE

Claim(a, o) ==
    /\ att[a].pc = "idle" /\ fence < MaxFence /\ RunAllowsClaim /\ Claimable
    /\ liveTakeover' = (liveTakeover \/ (st = "LEASED" /\ lease > 0))
    /\ st' = "LEASED" /\ fence' = NextFence /\ owner' = o /\ lease' = LeaseTicks
    /\ att' = [att EXCEPT ![a] = [Idle EXCEPT !.pc = "holding", !.fence = NextFence,
                                              !.owner = o]]
    /\ UNCHANGED <<kind, run, staleCommit, revived, lateCommit, staleRejected, renewed>>

Tick ==
    /\ lease > 0
    /\ lease' = lease - 1
    /\ UNCHANGED <<kind, run, st, fence, owner, att, history>>

Renew(a) ==
    /\ kind = "job" /\ att[a].pc = "holding" /\ lease < LeaseTicks
    /\ st = "LEASED" /\ FenceOk(a) /\ att[a].owner = owner /\ RenewAllowed
    /\ lease' = LeaseTicks
    /\ revived' = (revived \/ lease = 0)
    /\ renewed' = TRUE
    /\ UNCHANGED <<kind, run, st, fence, owner, att, staleCommit, liveTakeover, lateCommit,
                   staleRejected>>

Read(a) ==
    /\ att[a].pc = "holding" /\ Holds(a) /\ RunAllowsCommit
    /\ att' = [att EXCEPT ![a].pc = "read", ![a].snap = Record]
    /\ UNCHANGED <<kind, run, st, fence, owner, lease, history>>

Reject(a) ==
    /\ \/ att[a].pc = "holding" /\ ~(Holds(a) /\ RunAllowsCommit)
       \/ att[a].pc = "read" /\ ~(CasOk(a) /\ RunAllowsCommit)
    /\ att' = [att EXCEPT ![a] = Idle]
    /\ staleRejected' = (staleRejected \/ att[a].fence < fence)
    /\ UNCHANGED <<kind, run, st, fence, owner, lease, staleCommit, liveTakeover, revived,
                   lateCommit, renewed>>

Write(a, target) ==
    /\ att[a].pc = "read" /\ CasOk(a) /\ RunAllowsCommit
    /\ <<"LEASED", target>> \in Table /\ target /= "CANCEL_REQUESTED"
    /\ st' = target /\ owner' = NoOwner /\ lease' = 0
    /\ att' = [att EXCEPT ![a] = Idle]
    /\ staleCommit' = (staleCommit \/ att[a].fence /= fence)
    /\ lateCommit' = (lateCommit \/ (kind = "unit" /\ run /= "PROCESSING"))
    /\ UNCHANGED <<kind, run, fence, liveTakeover, revived, staleRejected, renewed>>

JobCancel ==
    /\ kind = "job"
    /\ \E target \in {"CANCEL_REQUESTED", "CANCELED"} :
        <<st, target>> \in JobTransitions /\ st' = target
    /\ UNCHANGED <<kind, run, fence, owner, lease, att, history>>

RunStep ==
    /\ kind = "unit"
    /\ \E edge \in RunTransitions :
        edge[1] = run /\ edge[2] /= "CANCELED" /\ run' = edge[2]
    /\ UNCHANGED <<kind, st, fence, owner, lease, att, history>>

FinalizeCancel ==
    /\ kind = "unit" /\ <<run, "CANCELED">> \in RunTransitions
    /\ run' = "CANCELED"
    /\ IF st \in UnitCancelFrom
       THEN st' = "CANCELED" /\ owner' = NoOwner /\ lease' = 0
       ELSE UNCHANGED <<st, owner, lease>>
    /\ UNCHANGED <<kind, fence, att, history>>

Next ==
    \/ \E a \in Attempts, o \in Owners : Claim(a, o)
    \/ \E a \in Attempts : Renew(a) \/ Read(a) \/ Reject(a)
    \/ \E a \in Attempts, target \in UnitTerminal \cup {"FAILED_RETRYABLE"} : Write(a, target)
    \/ Tick \/ JobCancel \/ RunStep \/ FinalizeCancel

Spec == Init /\ [][Next]_vars

NoStaleFenceCommit == ~staleCommit
OneHolderPerFence ==
    \A a, b \in Attempts :
        a /= b /\ att[a].pc /= "idle" /\ att[b].pc /= "idle" => att[a].fence /= att[b].fence
NoTakeoverOfLiveLease == ~liveTakeover
NoRenewOfExpiredLease == ~revived
NoCommitOutsideProcessing == ~lateCommit

CanceledByParent ==
    kind = "unit" /\ st' = "CANCELED" /\ st \in UnitCancelFrom /\ run = "CANCEL_REQUESTED"
LegalTransitions ==
    [][/\ st' /= st => <<st, st'>> \in Table \/ CanceledByParent
       /\ run' /= run => <<run, run'>> \in RunTransitions]_vars
TerminalStatesFinal ==
    [][/\ st \in Terminal => UNCHANGED Record
       /\ run \in RunTerminal => run' = run]_vars

=============================================================================
