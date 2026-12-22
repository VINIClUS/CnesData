------------------------------ MODULE DispatchBind ------------------------------
\* One wave and one coordinator. Lease expiry, start claim and permit are left out, as is a
\* failure of confirm or of the started callback after the bind, which also compensates.
\* FinishedRunBindsWithoutError only covers a finished Run: a bind read while the Run is PUBLISHING
\* raises today. CompletedBeforeBindNotCanceled excludes a canceled Run, where bind refuses and
\* the coordinator compensates, and units that finish after the bind read, which the compensation
\* can still record as CANCELED.
EXTENDS Naturals

CONSTANTS Units, OptionalUnits

Done == {"SUCCEEDED", "DEGRADED", "FAILED"}
RunFinished == {"PUBLISHED", "FAILED"}

VARIABLES run, runVersion, unit, dispatch, pc, snapshot,
          doneBeforeBind, finishedBeforeBind, lateCommit

history == <<doneBeforeBind, finishedBeforeBind, lateCommit>>
vars == <<run, runVersion, unit, dispatch, pc, snapshot, history>>

AllDone == \A u \in Units : unit[u] \in Done
DispatchLive == dispatch \in {"OPEN", "STARTED"}
CommitAllowed == run = "PROCESSING" /\ DispatchLive
LateBind == run \in RunFinished /\ AllDone
BindAccepts == run = "PROCESSING" \/ LateBind
CompletedObserved == run \in RunFinished \cup {"PUBLISHING"} /\ DispatchLive /\ AllDone

Init ==
    /\ run = "PROCESSING" /\ runVersion = 0
    /\ unit = [u \in Units |-> "PENDING"]
    /\ dispatch = "OPEN" /\ pc = "start" /\ snapshot = <<"PROCESSING", 0>>
    /\ doneBeforeBind = FALSE /\ finishedBeforeBind = FALSE /\ lateCommit = FALSE

Start ==
    /\ pc = "start" /\ pc' = "bind_read"
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, history>>

Commit(u, result) ==
    /\ pc /= "start" /\ unit[u] = "PENDING" /\ CommitAllowed
    /\ result = "DEGRADED" => u \in OptionalUnits
    /\ unit' = [unit EXCEPT ![u] = result]
    /\ runVersion' = IF result = "DEGRADED" THEN runVersion + 1 ELSE runVersion
    /\ lateCommit' = (lateCommit \/ dispatch = "CANCELED")
    /\ UNCHANGED <<run, dispatch, pc, snapshot, doneBeforeBind, finishedBeforeBind>>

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

Publish ==
    /\ run = "PUBLISHING" /\ run' = "PUBLISHED"
    /\ UNCHANGED <<runVersion, unit, dispatch, pc, snapshot, history>>

BindRead ==
    /\ pc = "bind_read"
    /\ pc' = IF BindAccepts THEN "bind_write" ELSE "check"
    /\ snapshot' = <<run, runVersion>>
    /\ doneBeforeBind' = AllDone
    /\ finishedBeforeBind' = (run \in RunFinished /\ AllDone)
    /\ UNCHANGED <<run, runVersion, unit, dispatch, lateCommit>>

BindWrite ==
    /\ pc = "bind_write"
    /\ IF snapshot = <<run, runVersion>>
       THEN dispatch' = "STARTED" /\ pc' = "bound"
       ELSE UNCHANGED dispatch /\ pc' = "check"
    /\ UNCHANGED <<run, runVersion, unit, snapshot, history>>

Check ==
    /\ pc = "check"
    /\ pc' = IF CompletedObserved THEN "raised" ELSE "cancel"
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, history>>

StopExecution ==
    /\ pc = "cancel" /\ pc' = "finish"
    /\ UNCHANGED <<run, runVersion, unit, dispatch, snapshot, history>>

FinishCanceled ==
    /\ pc = "finish" /\ pc' = "raised" /\ dispatch' = "CANCELED"
    /\ UNCHANGED <<run, runVersion, unit, snapshot, history>>

Next ==
    \/ Start \/ FanIn \/ RequestCancel \/ Publish \/ BindRead \/ BindWrite \/ Check \/ StopExecution
    \/ FinishCanceled
    \/ \E u \in Units, result \in Done : Commit(u, result)

Spec == Init /\ [][Next]_vars

CompletedBeforeBindNotCanceled ==
    doneBeforeBind /\ run /= "CANCEL_REQUESTED" => dispatch /= "CANCELED"
FinishedRunBindsWithoutError == finishedBeforeBind => pc /= "raised"
NoCommitAfterCancel == ~lateCommit
FinishedRunFinal == [][(run \in RunFinished) => (run' = run)]_vars

=============================================================================
