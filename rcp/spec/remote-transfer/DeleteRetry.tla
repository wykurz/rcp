---------------------------- MODULE DeleteRetry -----------------------------
EXTENDS FiniteSets, Naturals, Bags

(* RemoteDelete models Prune(d, ok) as a single finalizer action. Here the
   child and its ancestor are reused, sealed and authorized. Each regular
   file unlink has its own outcome, and the backing tree outlives a session. *)
ChildExtras == {"child/a", "child/b"}
AncestorExtra == "ancestor"
Protected == "child/protected"
Files == ChildExtras \cup {AncestorExtra, Protected}
CONSTANT FileSizes
ASSUME /\ FileSizes \in [Files -> Nat]
       /\ \A f \in Files : FileSizes[f] > 0
       /\ Cardinality({FileSizes[f] : f \in Files}) = Cardinality(Files)

VARIABLES runsFinished, runStart, present, failed, summary
vars == <<runsFinished, runStart, present, failed, summary>>
Zero == [files_removed |-> 0, bytes_removed |-> 0]

Init ==
  /\ runsFinished = 0 /\ runStart = Files /\ present = Files
  /\ failed = {} /\ summary = Zero

(* Collect-errors attempts each child extra once. A failed child stays on
   disk and blocks the ancestor, even after all its siblings were attempted. *)
Candidates ==
  LET children == ChildExtras \cap present IN
    IF children # {} THEN children \ failed ELSE ({AncestorExtra} \cap present) \ failed

Unlink(f, ok) ==
  /\ runsFinished < 2 /\ f \in Candidates /\ ok \in BOOLEAN
  /\ runsFinished = 0 \/ ok  \* the fault is disarmed for the retry
  /\ IF ok THEN
       /\ present' = present \ {f}
       /\ summary' = [summary EXCEPT !.files_removed = @ + 1, !.bytes_removed = @ + FileSizes[f]]
       /\ UNCHANGED failed
     ELSE
       /\ failed' = failed \cup {f}
       /\ UNCHANGED <<present, summary>>
  /\ UNCHANGED <<runsFinished, runStart>>

FinishRun ==
  /\ runsFinished < 2 /\ Candidates = {}
  /\ runsFinished' = runsFinished + 1 /\ UNCHANGED present
  /\ IF runsFinished = 0 THEN
       /\ runStart' = present /\ failed' = {} /\ summary' = Zero
     ELSE UNCHANGED <<runStart, failed, summary>>

DeleteRetrySafety ==
  /\ runsFinished \in 0..2 /\ present \subseteq runStart /\ runStart \subseteq Files
  /\ failed \subseteq present /\ Protected \in present \ failed
  /\ ChildExtras \cap present # {} => AncestorExtra \in present \ failed
  /\ LET removed == runStart \ present IN
       /\ summary.files_removed = Cardinality(removed)
       /\ summary.bytes_removed = BagCardinality([f \in removed |-> FileSizes[f]])
  /\ runsFinished = 2 => present = {Protected}

=============================================================================
