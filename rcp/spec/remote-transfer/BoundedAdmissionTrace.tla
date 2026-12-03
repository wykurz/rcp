------------------------ MODULE BoundedAdmissionTrace ------------------------
EXTENDS BoundedAdmission, Sequences

(* Replays the source ownership projection of the same successful transfer
   checked by RemoteTransferTrace. All registrations, Ready receipts, jobs,
   checkouts and returns are observed. A scanner can admit a child before
   its parent Begin arrives. A receiver can decode a header after the sender
   returns its stream. With one stream, each payload still precedes the next
   header in checkout order. *)
CONSTANTS Dirs, Trace, RequiredPressure
VARIABLES pc, begins, preparing, replies, ready, doneReceived, streamOrder, headers, payloads, witnessed

ASSUME RequiredPressure \in {"none", "ready", "stream"}

dirVars == <<begins, preparing, replies, ready>>
dataVars == <<streamOrder, headers, payloads>>
traceVars == <<pc, dirVars, doneReceived, dataVars, witnessed, jobPhase>>
Members(q) == {q[i] : i \in 1..Len(q)}
Unanswered == Members(begins) \cup preparing \cup Members(replies)
Registered == Unanswered \cup ready

(* Registration and even a blocked submission can precede the receiver's
   Begin observation. Its class is fixed at registration and appears on that
   later wire frame. The waits themselves must coincide in the current state. *)
ReservedDirs ==
  {Trace[i].dir : i \in {j \in 1..Len(Trace) :
    Trace[j].op = "DestRecvBegin" /\ Trace[j].class = "Reserve"}}
ReadyPressure == AllWaitingForReady(ready, ReservedDirs)
StreamPressure == WaitingForHeldStream(ReservedDirs)
RequestedPressure ==
  CASE RequiredPressure = "ready" -> ReadyPressure
    [] RequiredPressure = "stream" -> StreamPressure
    [] OTHER -> TRUE

TraceInit ==
  /\ JobsInit
  /\ pc = 0 /\ begins = <<>> /\ preparing = {} /\ replies = <<>> /\ ready = {}
  /\ doneReceived = FALSE /\ streamOrder = <<>> /\ headers = {} /\ payloads = {}
  /\ witnessed = FALSE

FileStep(ev) ==
  /\ ev.file \in Files
  /\ (ev.op \in {"SourceWaitPermit", "SourceJobAdmit"} =>
        FileParent[ev.file] \in Registered \cup {"NONE"})
  /\ CASE ev.op = "SourceWaitPermit" -> WaitPermit(ev.file)
       [] ev.op = "SourceJobAdmit" -> Admit(ev.file)
       [] ev.op = "SourceWaitReady" -> WaitReady(ev.file, ready)
       [] ev.op = "SourceWaitStream" -> WaitStream(ev.file, ready)
       [] ev.op = "SourceAcquireStream" -> AcquireStream(ev.file, ready)
       [] ev.op = "SourceReleaseStream" -> ReleaseStream(ev.file)
       [] ev.op = "SourceJobResult" -> ev.ok /\ FinishJob(ev.file)
       [] OTHER -> FALSE

DirectoryStep(ev) ==
  CASE ev.op = "SourceRegisterBegin" ->
         /\ ev.dir \in Dirs \ Registered /\ CanRegister(Unanswered)
         /\ begins' = Append(begins, ev.dir) /\ UNCHANGED <<preparing, replies, ready>>
    [] ev.op = "DestRecvBegin" ->
         /\ Len(begins) > 0 /\ Head(begins) = ev.dir /\ begins' = Tail(begins)
         /\ preparing' = preparing \cup {ev.dir} /\ UNCHANGED <<replies, ready>>
    [] ev.op = "DestSendReady" ->
         /\ ev.dir \in preparing /\ preparing' = preparing \ {ev.dir}
         /\ replies' = Append(replies, ev.dir)
         /\ UNCHANGED <<begins, ready>>
    [] ev.op = "SourceRecvReady" ->
         /\ Len(replies) > 0 /\ Head(replies) = ev.dir /\ replies' = Tail(replies)
         /\ ready' = ready \cup {ev.dir}
         /\ UNCHANGED <<begins, preparing>>
    [] OTHER -> FALSE

TraceStep(ev) ==
  CASE ev.op \in {"SourceRegisterBegin", "DestRecvBegin", "DestSendReady", "SourceRecvReady"} ->
         DirectoryStep(ev) /\ UNCHANGED <<doneReceived, jobPhase, dataVars>>
    [] ev.op = "SourceRecvDone" ->
         /\ ~doneReceived /\ ready = Dirs /\ doneReceived' = TRUE
         /\ UNCHANGED <<dirVars, jobPhase, dataVars>>
    [] ev.op = "SourceSendFile" ->
         /\ ev.file \in Files \ headers /\ UsedStream(ev.file)
         /\ (StreamLimit = 1 => Len(streamOrder) > 0 /\ Head(streamOrder) = ev.file)
         /\ headers' = headers \cup {ev.file}
         /\ UNCHANGED <<dirVars, doneReceived, jobPhase, streamOrder, payloads>>
    [] ev.op = "DestRecvFilePayload" ->
         /\ ev.file \in headers \ payloads
         /\ payloads' = payloads \cup {ev.file}
         /\ streamOrder' = IF StreamLimit = 1 THEN Tail(streamOrder) ELSE streamOrder
         /\ UNCHANGED <<dirVars, doneReceived, jobPhase, headers>>
    [] OTHER ->
         /\ FileStep(ev)
         /\ streamOrder' = IF StreamLimit = 1 /\ ev.op = "SourceAcquireStream"
                           THEN Append(streamOrder, ev.file) ELSE streamOrder
         /\ UNCHANGED <<dirVars, doneReceived, headers, payloads>>

Complete ==
  /\ doneReceived /\ payloads = Files /\ InPhase({"done"}) = Files
  /\ witnessed

TraceNext ==
  IF pc < Len(Trace) THEN
    /\ LET ev == Trace[pc + 1] IN
       IF ev.op = "DestSendLimits" THEN
         pc = 0 /\ UNCHANGED <<dirVars, doneReceived, dataVars, jobPhase>>
       ELSE pc > 0 /\ TraceStep(ev)
    /\ witnessed' = (witnessed \/ RequestedPressure)
    /\ pc' = pc + 1
  ELSE Complete /\ UNCHANGED traceVars

AdmissionBounds == JobBounds(ready) /\ Cardinality(Unanswered) <= PendingLimit
TraceAccepted == pc = Len(Trace) => Complete

=============================================================================
