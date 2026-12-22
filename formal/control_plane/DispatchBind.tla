------------------------------ MODULE DispatchBind ------------------------------
\* One wave and one coordinator. Lease expiry, start claim and permit are left out. A failure of
\* confirm or of the started callback after the bind is only modelled with the wave unfinished.
\* A bind that loses the write race reads again. The code stops at 5 attempts and then treats the
\* conflict as a bind error; the model retries without bound and does not cover that exhaustion.
\* A Run in CANCEL_REQUESTED refuses the bind and is compensated even with the wave done; a
\* CANCELED Run accepts a late bind like any other finished Run. Units that finish after the
\* completed check of a refused bind can still be recorded as CANCELED.
EXTENDS Naturals

CONSTANTS Units, OptionalUnits

Done == {"SUCCEEDED", "DEGRADED", "FAILED"}
RunFinished == {"PUBLISHED", "PUBLISHED_DEGRADED", "FAILED", "CANCELED"}
RunSettled == RunFinished \cup {"PUBLISHING"}

VARIABLES run, runVersion, unit, dispatch, pc, snapshot,
          doneBeforeBind, finishedBeforeBind, lateEligible, lateCommit, conflicted,
          canceledAtCheck, healthyCanceled

bindSeen == <<doneBeforeBind, finishedBeforeBind, lateEligible>>
history == <<bindSeen, lateCommit, conflicted, canceledAtCheck, healthyCanceled>>
vars == <<run, runVersion, unit, dispatch, pc, snapshot, history>>

AllDone == \A u \in Units : unit[u] \in Done
DispatchLive == dispatch \in {"OPEN", "STARTED"}
CommitAllowed == run = "PROCESSING" /\ DispatchLive
LateBind == run \in RunFinished /\ AllDone
BindAccepts == run = "PROCESSING" \/ LateBind
CompletedObserved == run \in RunSettled /\ DispatchLive /\ AllDone
AfterStaleWrite == "bind_read"
RefusedButCompleted == "accepted"

Init ==
    /\ run = "PROCESSING" /\ runVersion = 0
    /\ unit = [u \in Units |-> "PENDING"]
    /\ dispatch = "OPEN" /\ pc = "start" /\ snapshot = <<"PROCESSING", 0>>
    /\ doneBeforeBind = FALSE /\ finishedBeforeBind = FALSE /\ lateEligible = FALSE
    /\ lateCommit = FALSE /\ conflicted = FALSE
    /\ canceledAtCheck = FALSE /\ healthyCanceled = FALSE

Start ==
    /\ pc = "start" /\ pc' = "bind_read"
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, history>>

Commit(u, result) ==
    /\ pc /= "start" /\ unit[u] = "PENDING" /\ CommitAllowed
    /\ result = "DEGRADED" => u \in OptionalUnits
    /\ unit' = [unit EXCEPT ![u] = result]
    /\ runVersion' = IF result = "DEGRADED" THEN runVersion + 1 ELSE runVersion
    /\ lateCommit' = (lateCommit \/ dispatch = "CANCELED")
    /\ UNCHANGED <<run, dispatch, pc, snapshot, bindSeen, conflicted, canceledAtCheck,
                   healthyCanceled>>

FanIn ==
    /\ run = "PROCESSING"
    /\ \/ /\ \E u \in Units : unit[u] = "FAILED"
          /\ run' = "FAILED"
       \/ /\ \A u \in Units : unit[u] \in {"SUCCEEDED", "DEGRADED"}
          /\ run' = "PUBLISHING"
    /\ UNCHANGED <<runVersion, unit, dispatch, pc, snapshot, history>>

RequestCancel ==
    /\ run = "PROCESSING" /\ run' = "CANCEL_REQUESTED"
    /\ UNCHANGED <<runVersion, unit, dispatch, pc, snapshot, history>>

FinalizeCancel ==
    /\ run = "CANCEL_REQUESTED" /\ run' = "CANCELED"
    /\ unit' = [u \in Units |-> IF unit[u] = "PENDING" THEN "CANCELED" ELSE unit[u]]
    /\ UNCHANGED <<runVersion, dispatch, pc, snapshot, history>>

Publish ==
    /\ run = "PUBLISHING"
    /\ run' = IF \E u \in Units : unit[u] = "DEGRADED"
              THEN "PUBLISHED_DEGRADED" ELSE "PUBLISHED"
    /\ UNCHANGED <<runVersion, unit, dispatch, pc, snapshot, history>>

BindRead ==
    /\ pc = "bind_read"
    /\ pc' = IF BindAccepts THEN "bind_write" ELSE "check_refused"
    /\ snapshot' = <<run, runVersion>>
    /\ doneBeforeBind' = AllDone
    /\ finishedBeforeBind' = (run \in RunSettled /\ AllDone)
    /\ lateEligible' = (run \in RunFinished /\ AllDone)
    /\ UNCHANGED <<run, runVersion, unit, dispatch, lateCommit, conflicted, canceledAtCheck,
                   healthyCanceled>>

BindWrite ==
    /\ pc = "bind_write"
    /\ IF snapshot = <<run, runVersion>>
       THEN dispatch' = "STARTED" /\ pc' = "bound" /\ UNCHANGED conflicted
       ELSE UNCHANGED dispatch /\ pc' = AfterStaleWrite /\ conflicted' = TRUE
    /\ UNCHANGED <<run, runVersion, unit, snapshot, bindSeen, lateCommit, canceledAtCheck,
                   healthyCanceled>>

Check ==
    /\ pc \in {"check_refused", "check_conflict"}
    /\ pc' = IF ~CompletedObserved THEN "cancel"
             ELSE IF pc = "check_refused" THEN RefusedButCompleted ELSE "raised"
    /\ canceledAtCheck' = (run = "CANCEL_REQUESTED")
    /\ healthyCanceled' =
         (~CompletedObserved /\ run \notin {"FAILED", "CANCEL_REQUESTED", "CANCELED"})
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, bindSeen, lateCommit, conflicted>>

ConfirmFails ==
    /\ pc = "bound" /\ run = "PROCESSING" /\ ~AllDone /\ pc' = "cancel"
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, history>>

StopExecution ==
    /\ pc = "cancel" /\ pc' = "finish"
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, history>>

FinishCanceled ==
    /\ pc = "finish" /\ pc' = "raised" /\ dispatch' = "CANCELED"
    /\ UNCHANGED <<run, runVersion, unit, snapshot, history>>

Next ==
    \/ Start \/ FanIn \/ Publish \/ RequestCancel \/ FinalizeCancel
    \/ BindRead \/ BindWrite \/ Check \/ ConfirmFails \/ StopExecution \/ FinishCanceled
    \/ \E u \in Units, result \in Done : Commit(u, result)

Spec == Init /\ [][Next]_vars

CompletedBeforeBindNotCanceled ==
    doneBeforeBind /\ ~canceledAtCheck => dispatch /= "CANCELED"
FinishedRunBindsWithoutError == finishedBeforeBind => pc /= "raised"
FinishedRunRecordsBind == lateEligible => pc /= "accepted"
HealthyRunNeverCompensated == ~healthyCanceled
NoCommitAfterCancel == ~lateCommit
FinishedRunFinal == [][(run \in RunFinished) => (run' = run)]_vars

=============================================================================
