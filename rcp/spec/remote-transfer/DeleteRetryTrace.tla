-------------------------- MODULE DeleteRetryTrace --------------------------
EXTENDS DeleteRetry, Sequences
CONSTANTS Trace, RequirePartial
VARIABLE pc

TraceInit == Init /\ pc = 0

(* Unlink records the filesystem result. RunResult carries the master's
   summary and a separate listing of the backing tree after the session. *)
Step(e) ==
  CASE e.op = "Unlink" ->
         /\ Unlink(e.file, e.ok)
         /\ RequirePartial /\ ~e.ok =>
              e.file \in ChildExtras /\ Cardinality(ChildExtras \ present) = 1
    [] e.op = "RunResult" ->
         /\ FinishRun
         /\ e.present = present /\ e.ok = (failed = {})
         /\ e.files_removed = summary.files_removed /\ e.bytes_removed = summary.bytes_removed
         /\ RequirePartial /\ runsFinished = 0 => failed \cap ChildExtras # {}
    [] OTHER -> FALSE

TraceNext ==
  IF pc < Len(Trace) THEN Step(Trace[pc + 1]) /\ pc' = pc + 1
  ELSE runsFinished = 2 /\ UNCHANGED <<pc, vars>>

TraceAccepted == pc = Len(Trace) => runsFinished = 2

=============================================================================
