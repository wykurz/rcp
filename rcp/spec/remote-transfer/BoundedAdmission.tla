--------------------------- MODULE BoundedAdmission --------------------------
EXTENDS Naturals, FiniteSets

(* Source file-job and stream ownership for successful regular payloads. Every
   checked-out stream belongs to one admitted job. Returning a stream leaves
   the file permit with the job until its worker returns. The three wait
   actions represent an actual pending poll, so an available resource can
   also be acquired directly. One scanner submits jobs and registers
   directories. The pool's E streams are connected before discovery and
   become available for checkout as soon as their previous owner returns them. *)
CONSTANTS Files, FileParent, PendingLimit, StreamLimit, ScanLimit
VARIABLE jobPhase

ASSUME /\ PendingLimit \in Nat \ {0}
       /\ StreamLimit \in Nat \ {0}
       /\ ScanLimit = 1

ActivePhases == {"queued", "waitReady", "waitStream", "usingStream", "finishing"}
InPhase(phases) == {e \in Files : jobPhase[e] \in phases}
PendingJobs == InPhase(ActivePhases)
PermitWaiters == InPhase({"waitPermit"})
StreamHolders == InPhase({"usingStream"})
UsedStream(e) == jobPhase[e] \in {"usingStream", "finishing", "done"}
ParentReady(e, ready) == FileParent[e] = "NONE" \/ FileParent[e] \in ready
CanRegister(unanswered) == PermitWaiters = {} /\ Cardinality(unanswered) < PendingLimit

JobsInit == jobPhase = [e \in Files |-> "new"]
Enter(e, phase) == jobPhase' = [jobPhase EXCEPT ![e] = phase]

WaitPermit(e) ==
  /\ jobPhase[e] = "new"
  /\ PermitWaiters = {}
  /\ Cardinality(PendingJobs) = PendingLimit
  /\ Enter(e, "waitPermit")

Admit(e) ==
  /\ jobPhase[e] \in {"new", "waitPermit"}
  /\ PermitWaiters \subseteq {e}
  /\ Cardinality(PendingJobs) < PendingLimit
  /\ Enter(e, "queued")

WaitReady(e, ready) ==
  /\ jobPhase[e] = "queued" /\ ~ParentReady(e, ready)
  /\ Enter(e, "waitReady")

WaitStream(e, ready) ==
  /\ jobPhase[e] \in {"queued", "waitReady"} /\ ParentReady(e, ready)
  /\ Cardinality(StreamHolders) = StreamLimit
  /\ Enter(e, "waitStream")

AcquireStream(e, ready) ==
  /\ jobPhase[e] \in {"queued", "waitReady", "waitStream"} /\ ParentReady(e, ready)
  /\ Cardinality(StreamHolders) < StreamLimit
  /\ Enter(e, "usingStream")

ReleaseStream(e) == jobPhase[e] = "usingStream" /\ Enter(e, "finishing")
FinishJob(e) == jobPhase[e] = "finishing" /\ Enter(e, "done")

(* A job submitted before its parent's manifest was ready can return without a stream. *)
FinishUnchangedJob(e, ready) ==
  /\ jobPhase[e] \in {"queued", "waitReady"} /\ FileParent[e] \in ready
  /\ Enter(e, "unchanged")

JobBounds(ready) ==
  /\ jobPhase \in [Files -> ActivePhases \cup {"new", "waitPermit", "done", "unchanged"}]
  /\ Cardinality(PendingJobs) <= PendingLimit
  /\ Cardinality(StreamHolders) <= StreamLimit
  /\ Cardinality(PermitWaiters) <= ScanLimit
  /\ \A e \in Files : (jobPhase[e] = "waitStream" \/ UsedStream(e)) => ParentReady(e, ready)

HasParentIn(entries, dirs) == \E e \in entries : FileParent[e] \in dirs
AdmissionBlockedIn(dirs) == HasParentIn(PermitWaiters, dirs) /\ Cardinality(PendingJobs) = PendingLimit

AllWaitingForReady(ready, dirs) ==
  /\ AdmissionBlockedIn(dirs) /\ HasParentIn(PendingJobs, dirs)
  /\ \A e \in PendingJobs : jobPhase[e] = "waitReady" /\ ~ParentReady(e, ready)

WaitingForHeldStream(dirs) ==
  /\ AdmissionBlockedIn(dirs)
  /\ Cardinality(StreamHolders) = StreamLimit
  /\ HasParentIn(InPhase({"waitStream"}), dirs)

=============================================================================
