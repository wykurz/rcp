--------------------------- MODULE FileAccounting ---------------------------
EXTENDS FileOutcomes, FiniteSets, Naturals

(* A collect-errors copy of regular files whose payload writes succeeded.
   Each file can finish in any order. Accumulate the destination's counters
   as each one settles, independently recording the filesystem results that
   the safety invariant uses to reconstruct the totals. *)
CONSTANT FileSizes
VARIABLES settled, metadataFailures, closeFailures, summary, finished
vars == <<settled, metadataFailures, closeFailures, summary, finished>>
Files == DOMAIN FileSizes
ASSUME FileSizes \in [Files -> Nat]

Init ==
  /\ settled = {} /\ metadataFailures = {} /\ closeFailures = {}
  /\ summary = [ok |-> TRUE, files_copied |-> 0, bytes_copied |-> 0]
  /\ finished = FALSE

FileResult(f, metadataOK, closeOK) ==
  /\ ~finished /\ f \in Files \ settled
  /\ metadataOK \in BOOLEAN /\ closeOK \in BOOLEAN
  /\ settled' = settled \cup {f}
  /\ metadataFailures' = IF metadataOK THEN metadataFailures ELSE metadataFailures \cup {f}
  /\ closeFailures' = IF closeOK THEN closeFailures ELSE closeFailures \cup {f}
  /\ LET result == WrittenFileResult(metadataOK, closeOK)
     IN summary' = [ok |-> summary.ok /\ result.leaf = "ok",
                    files_copied |-> summary.files_copied + (IF result.copied THEN 1 ELSE 0),
                    bytes_copied |-> summary.bytes_copied + (IF result.copied THEN FileSizes[f] ELSE 0)]
  /\ UNCHANGED finished

FinishCopy ==
  /\ ~finished /\ settled = Files
  /\ finished' = TRUE /\ UNCHANGED <<settled, metadataFailures, closeFailures, summary>>

RECURSIVE TotalBytes(_)
TotalBytes(files) ==
  IF files = {} THEN 0 ELSE
    LET f == CHOOSE f \in files : TRUE IN FileSizes[f] + TotalBytes(files \ {f})

AccountingSafety ==
  /\ settled \subseteq Files /\ metadataFailures \subseteq settled /\ closeFailures \subseteq settled
  /\ finished \in BOOLEAN /\ (finished => settled = Files)
  /\ summary.ok = (metadataFailures = {} /\ closeFailures = {})
  /\ summary.files_copied = Cardinality(settled \ closeFailures)
  /\ summary.bytes_copied = TotalBytes(settled \ closeFailures)

=============================================================================
