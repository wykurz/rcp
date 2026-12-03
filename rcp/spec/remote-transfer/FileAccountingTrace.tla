------------------------- MODULE FileAccountingTrace ------------------------
EXTENDS FileAccounting, Sequences
CONSTANTS Trace, RequiredFault, FaultFile
VARIABLE pc

(* FileResult comes from the native filesystem workload after comparing its
   backing contents with the input and observing metadata and writable flush.
   CopyResult carries the status and counters returned by the master. *)
TraceInit == Init /\ pc = 0
TraceNext ==
  IF pc < Len(Trace) THEN
    /\ LET e == Trace[pc + 1] IN
       CASE e.op = "FileResult" -> FileResult(e.file, e.metadata_ok, e.close_ok)
         [] e.op = "CopyResult" ->
              /\ FinishCopy /\ e.ok = summary.ok
              /\ e.files_copied = summary.files_copied /\ e.bytes_copied = summary.bytes_copied
         [] OTHER -> FALSE
    /\ pc' = pc + 1
  ELSE finished /\ UNCHANGED <<pc, vars>>

(* All three named runs change only the fault on bad.bin. Distinct lengths
   make substituting either file for its sibling visible in the byte count. *)
FaultWitness ==
  /\ FaultFile = "bad.bin" /\ Files = {FaultFile, "good.txt"}
  /\ FileSizes[FaultFile] > 0 /\ FileSizes["good.txt"] > 0 /\ FileSizes[FaultFile] # FileSizes["good.txt"]
  /\ metadataFailures = (IF RequiredFault = "close_failure" THEN {} ELSE {FaultFile})
  /\ closeFailures = (IF RequiredFault = "metadata_failure" THEN {} ELSE {FaultFile})

TraceAccepted == pc = Len(Trace) => finished /\ (RequiredFault = "none" \/ FaultWitness)

=============================================================================
