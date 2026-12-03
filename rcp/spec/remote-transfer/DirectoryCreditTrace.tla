------------------------ MODULE DirectoryCreditTrace -------------------------
EXTENDS DirectoryCredit, Sequences

(* The same history supplies the wire, file-admission and directory
   projections. Only the source observes acquisition, the last local descriptor
   and the actual permit return. The shared control stream delivers Ready and
   Released in send order. Done can precede local closure and permit return. *)
CONSTANTS Files, Trace, RequiredPressure
VARIABLES discarded, pc, dirPhase, replies, ready, jobs, source, normalWasFull, blockers, resumed

ASSUME RequiredPressure \in {"none", "local", "peer", "path", "disconnect"}

observations == <<dirPhase, replies, ready, jobs, source>>
traceVars == <<discarded, pc, creditVars, observations, normalWasFull, blockers, resumed>>
Registered == {d \in Dirs : dirPhase[d] # "new"}
Ended == {d \in Dirs : dirPhase[d] = "ended"}
ActiveJobs == {e \in Files : jobs[e] = "active"}
FileWaiters == {e \in Files : jobs[e] = "waiting"}
Queued(message) == \E i \in 1..Len(replies) : replies[i] = message

TraceInit ==
  /\ CreditInit /\ discarded = {} /\ pc = 0
  /\ dirPhase = [d \in Dirs |-> "new"] /\ replies = <<>> /\ ready = {}
  /\ jobs = [e \in Files |-> "new"] /\ source = "running"
  /\ normalWasFull = FALSE /\ blockers = {} /\ resumed = FALSE

(* W=1. Once the scanner has taken a credit, its next directory cannot
   start opening until the first one's Begin is registered. *)
CanStart(d) ==
  /\ d \in Dirs /\ Acquired = Registered /\ FileWaiters = {}
  /\ IF d = RootDir THEN TRUE ELSE Parent[d] \in Registered

OwnershipStep(ev) ==
  CASE ev.op = "SourceAcquireDirectory" ->
         /\ CanStart(ev.dir) /\ AcquireDirectory(ev.dir, ev.class)
         /\ (ev.class = "Reserve" /\ ~InReserve(ev.dir) => normalWasFull)
    [] ev.op = "SourceWaitDirectory" -> CanStart(ev.dir) /\ WaitDirectory(ev.dir)
    [] ev.op = "SourceDropDirectoryDescriptors" ->
         ev.dir \in Registered /\ DropDescriptors(ev.dir, ActiveJobs)
    [] ev.op = "SourceReturnDirectory" -> ReturnDirectory(ev.dir)

DirectoryStep(ev) ==
  /\ ev.dir \in Acquired
  /\ CASE ev.op = "SourceRegisterBegin" ->
            dirPhase[ev.dir] = "new" /\ dirPhase' = [dirPhase EXCEPT ![ev.dir] = "registered"]
       [] ev.op = "DestRecvBegin" ->
            /\ dirPhase[ev.dir] = "registered" /\ ev.class = acquiredAs[ev.dir]
            /\ dirPhase' = [dirPhase EXCEPT ![ev.dir] = "begun"]
       [] ev.op = "DestRecvEnd" ->
            dirPhase[ev.dir] = "begun" /\ dirPhase' = [dirPhase EXCEPT ![ev.dir] = "ended"]

ReplyStep(ev) ==
  LET d == ev.dir
      msg == IF ev.op \in {"DestSendReady", "SourceRecvReady"} THEN <<"ready", d>>
             ELSE <<"release", d>>
  IN
  /\ d \in Registered
  /\ CASE ev.op \in {"DestSendReady", "DestSendRelease"} ->
            /\ ~Queued(msg)
            /\ IF ev.op = "DestSendReady"
               THEN dirPhase[d] \in {"begun", "ended"} /\ d \notin ready
               ELSE d \in Ended \ releaseReceived /\ (d \in ready \/ Queued(<<"ready", d>>))
            /\ replies' = Append(replies, msg) /\ UNCHANGED <<ready, creditVars>>
       [] OTHER ->
            /\ Len(replies) > 0 /\ Head(replies) = msg /\ replies' = Tail(replies)
            /\ IF ev.op = "SourceRecvReady"
               THEN ready' = ready \cup {d} /\ UNCHANGED creditVars
               ELSE ReceiveRelease(d) /\ UNCHANGED ready

FileStep(ev) ==
  /\ ev.file \in Files
  /\ IF ev.op \in {"SourceWaitPermit", "SourceJobAdmit"}
     THEN /\ waiter = {} /\ Acquired = Registered /\ CanAdmitFile(ev.file)
          /\ FileParent[ev.file] \in Registered \cup {"NONE"}
          /\ IF ev.op = "SourceWaitPermit"
             THEN /\ jobs[ev.file] = "new" /\ FileWaiters = {}
                  /\ jobs' = [jobs EXCEPT ![ev.file] = "waiting"]
             ELSE /\ jobs[ev.file] \in {"new", "waiting"} /\ FileWaiters \subseteq {ev.file}
                  /\ jobs' = [jobs EXCEPT ![ev.file] = "active"]
     ELSE /\ ev.ok /\ jobs[ev.file] = "active" /\ jobs' = [jobs EXCEPT ![ev.file] = "done"]

Settled == returned = Dirs /\ \A e \in Files : jobs[e] = "done"

LostSiblingRelease ==
  \E b \in SiblingBlockers("peer", Ended, ActiveJobs) :
    /\ Len(replies) > 0 /\ Head(replies) = <<"release", b>>
    /\ {FileParent[e] : e \in {f \in Files : jobs[f] = "done"}} = {b}
    /\ {FileParent[e] : e \in {f \in Files : jobs[f] = "new"}} = waiter

RunningStep(ev) ==
  CASE ev.op \in {"SourceAcquireDirectory", "SourceWaitDirectory",
                  "SourceDropDirectoryDescriptors", "SourceReturnDirectory"} ->
         OwnershipStep(ev) /\ UNCHANGED observations
    [] ev.op \in {"SourceRegisterBegin", "DestRecvBegin", "DestRecvEnd"} ->
         DirectoryStep(ev) /\ UNCHANGED <<creditVars, replies, ready, jobs, source>>
    [] ev.op \in {"DestSendReady", "SourceRecvReady", "DestSendRelease", "SourceRecvRelease"} ->
         ReplyStep(ev) /\ UNCHANGED <<dirPhase, jobs, source>>
    [] ev.op \in {"SourceWaitPermit", "SourceJobAdmit", "SourceJobResult"} ->
         FileStep(ev) /\ UNCHANGED <<creditVars, dirPhase, replies, ready, source>>
    [] ev.op = "SourceRecvDone" ->
         /\ source = "running" /\ ready = Dirs /\ releaseReceived = Dirs /\ replies = <<>>
         /\ source' = "done" /\ UNCHANGED <<creditVars, dirPhase, replies, ready, jobs>>
    [] ev.op = "SourceOutcome" ->
         /\ source = "done" /\ ev.ok /\ Settled
         /\ source' = "ok" /\ UNCHANGED <<creditVars, dirPhase, replies, ready, jobs>>
    [] OTHER -> FALSE

(* In the disconnect workload the peer's release was written but never
   delivered. Terminal cleanup drops every remaining local permit. *)
TraceStep(ev) ==
  IF source = "cancelled" THEN
    CASE ev.op = "SourceReturnDirectory" ->
           DiscardDirectory(ev.dir, discarded) /\ UNCHANGED observations
      [] ev.op = "SourceDropDirectoryDescriptors" ->
           DropDescriptors(ev.dir, ActiveJobs) /\ UNCHANGED <<observations, discarded>>
      [] ev.op = "SourceOutcome" ->
           /\ ~ev.ok /\ Acquired = returned \cup discarded
           /\ source' = "error"
           /\ UNCHANGED <<creditVars, dirPhase, replies, ready, jobs, discarded>>
      [] OTHER -> FALSE
  ELSE IF ev.op = "ControlDestEOF" THEN
    /\ RequiredPressure \in {"none", "disconnect"} /\ source = "running"
    /\ LostSiblingRelease
    /\ CancelDirectoryWait /\ source' = "cancelled"
    /\ UNCHANGED <<discarded, dirPhase, replies, ready, jobs>>
  ELSE RunningStep(ev) /\ UNCHANGED discarded

Complete ==
  \/ source = "ok" /\ RequiredPressure # "disconnect" /\ (RequiredPressure = "none" \/ resumed)
  \/ source = "error" /\ RequiredPressure \in {"none", "disconnect"}
DisconnectSafety ==
  SafeAfterDisconnect(discarded, source \in {"cancelled", "error"}, Files,
    {e \in Files : jobs[e] = "done"},
    {e \in Files : jobs[e] = "new" /\ FileParent[e] \notin Registered},
    \E i \in 1..pc : Trace[i].op = "SourceRecvDone")

TraceAccepted == pc = Len(Trace) => Complete

TraceNext ==
  IF pc < Len(Trace) THEN
    /\ source \notin {"ok", "error"}
    /\ LET ev == Trace[pc + 1] IN
       /\ IF pc = 0 THEN ev.op = "DestSendLimits" /\ UNCHANGED <<creditVars, observations, discarded>>
          ELSE TraceStep(ev)
       \* Only this scanner can spend a Normal credit. During its next biased
       \* select a worker can return one between the Normal poll and the
       \* observation of a Reserve acquisition. The pool must have been full
       \* at the preceding scanner step for that race to be possible.
       /\ IF ev.op \in {"SourceAcquireDirectory", "SourceWaitDirectory", "SourceRegisterBegin",
                        "SourceWaitPermit", "SourceJobAdmit"}
          THEN normalWasFull' = (Cardinality(Held("Normal")') = NormalLimit)
          ELSE UNCHANGED normalWasFull
       /\ IF ev.op = "SourceAcquireDirectory" THEN
            /\ resumed' = (resumed \/ (waiter = {ev.dir} /\ ev.class = "Reserve" /\
                 \E b \in blockers \cap returned : RequiredPressure # "path" \/ HasFileIn(b, ActiveJobs)))
            /\ blockers' = {}
          ELSE /\ blockers' = blockers \cup SiblingBlockers(RequiredPressure, Ended, ActiveJobs)
               /\ UNCHANGED resumed
    /\ pc' = pc + 1
  ELSE Complete /\ UNCHANGED traceVars

=============================================================================
