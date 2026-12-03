------------------------- MODULE RejectedDrainTrace -------------------------
EXTENDS RemoteTransferTrace
CONSTANT Drain

(* Both workloads present a colliding destination file followed by a distinct
   sibling on one data stream. The reader pauses inside the rejected payload.
   The source's control stream can seal discovery on either side of that pause,
   but the harness releases or cuts the data stream only after both seals. *)
DrainProgress(e) ==
  /\ ~DryRun /\ ~FailEarly /\ Drain.data_streams = 1
  /\ Drain.drain_file # Drain.sibling_file /\ Drain.drain_size # Drain.sibling_size
  /\ Files = {Drain.drain_file, Drain.sibling_file}
  /\ \A f \in Files : FileKind[f] = "file" /\ FileParent[f] = RootDir
  /\ Drain.sibling_size > 0 /\ e.consumed \in 1..(Drain.drain_size - 1)
  /\ e.file = Drain.drain_file /\ HeadersThrough(pc) = {e.file}
  /\ DrainProgressThrough(pc) = {} /\ PayloadsThrough(pc) = {}
  /\ ~dstFatal /\ ~doneSent /\ dstFileOutcome[e.file] = "none"

DiscoverySealed ==
  /\ RootDir \in Dirs /\ dstDirEndRecv[RootDir] /\ dstDirExpected[RootDir] = 2
  /\ discoveryRecv /\ hasRootItem

StreamAllows(e) ==
  CASE e.op = "SourceSendFile" ->
         /\ ~dstFatal
         /\ e.file = Drain.drain_file
            \/ (e.file = Drain.sibling_file /\ Drain.drain_file \in PayloadsThrough(pc))
    [] e.op \in {"DestRecvFilePayload", "DestShortData"} ->
         e.file = Drain.drain_file => DrainProgressThrough(pc) = {e.file} /\ DiscoverySealed
    [] e.op = "ControlDestEOF" ->
         Drain.mode = "interrupted" /\ dstFileOutcome[Drain.drain_file] = "short_data"
    [] e.op = "SourceOutcome" /\ Drain.mode = "interrupted" ->
         \E i \in 1..pc : Trace[i].op = "ControlDestEOF"
    [] OTHER -> TRUE

(* Tie the master's return value and counters to the terminal protocol state
   and independent reads of both destination paths. A clean Done may carry a
   collected failure, but only the successfully written sibling counts. *)
DrainCopyResult(e) ==
  /\ pc + 1 = Len(Trace) /\ BothTerminated
  /\ ~e.ok /\ dstOutcome = "err" /\ e.rejected_unchanged
  /\ IF Drain.mode = "interrupted" THEN
       /\ srcOutcome = "err" /\ dstFileOutcome[Drain.drain_file] = "short_data" /\ ~doneSent
       /\ HeadersThrough(pc) = {Drain.drain_file}
       /\ ~e.sibling_exists /\ ~e.sibling_matches /\ e.files_copied = 0 /\ e.bytes_copied = 0
     ELSE
       /\ srcOutcome = "ok" /\ doneSent /\ dstFileOutcome[Drain.drain_file] = "recoverable_err"
       /\ PayloadsThrough(pc) = {Drain.drain_file, Drain.sibling_file}
       /\ dstFileOutcome[Drain.sibling_file] = "ok"
       /\ e.sibling_exists /\ e.sibling_matches /\ e.files_copied = 1 /\ e.bytes_copied = Drain.sibling_size

DrainTraceNext ==
  IF pc = Len(Trace) THEN BothTerminated /\ UNCHANGED traceVars
  ELSE LET e == Trace[pc + 1] IN
    CASE e.op = "DestDrainProgress" -> DrainProgress(e) /\ UNCHANGED vars /\ pc' = pc + 1
      [] e.op = "DrainCopyResult" -> DrainCopyResult(e) /\ UNCHANGED vars /\ pc' = pc + 1
      [] OTHER -> StreamAllows(e) /\ ReplayStep(e)

DrainAccepted == pc = Len(Trace) => Trace[pc].op = "DrainCopyResult"

=============================================================================
