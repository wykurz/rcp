-------------------------- MODULE RemoteDeleteTrace ---------------------------
(*
 * Replay recorded Rust destination `--delete` tracker traces against RemoteDelete.
 *
 * Each event names one transition (`Admit`, `ChildDirSkipped`, `Secure`, `Ready`,
 * `ExtraKeep`, `End`, `Leaf`, `Reject`, `Claim`, `EmptyRemove`, `Prune`,
 * `SkipPrune`, `Metadata`, `Commit`, `Discover`, `Cancel`) and carries the actual
 * Rust post-state sampled immediately after it (`phase`, `has_error`, `prune_state`,
 * `metadata_state`, `closing`, `done`, plus `keep_set`/`parent_keep_set`,
 * `was_created`, `expected`, and `parent_has_error` where applicable). Any protocol
 * mismatch or invariant violation deadlocks TLC.
 *)
EXTENDS RemoteDelete, Sequences

CONSTANTS Trace
VARIABLE pc

TraceInit == Init /\ pc = 0

StepEvent(e) ==
  CASE e.op = "Admit" -> Admit(e.dir)
    [] e.op = "ChildDirSkipped" -> ChildDirSkipped(e.dir)
    [] e.op = "Secure" -> Secure(e.dir)
    [] e.op = "Ready" -> Ready(e.dir)
    [] e.op = "ExtraKeep" -> ExtraKeep(e.dir, e.name)
    [] e.op = "End" -> End(e.dir, e.delete_authorized)
    [] e.op = "Leaf" -> LeafOutcome(e.file, e.ok)
    [] e.op = "Reject" -> Reject(e.dir)
    [] e.op = "Claim" -> Claim(e.dir)
    [] e.op = "EmptyRemove" -> EmptyRemove(e.dir)
    [] e.op = "Prune" -> Prune(e.dir, e.ok)
    [] e.op = "SkipPrune" -> SkipPrune(e.dir)
    [] e.op = "Metadata" -> Metadata(e.dir, e.ok)
    [] e.op = "Commit" -> Commit(e.dir)
    [] e.op = "Discover" -> Discover
    [] e.op = "Cancel" -> Cancel(e.dir)
    [] OTHER -> FALSE

TraceNext ==
  IF pc < Len(Trace) THEN
    /\ StepEvent(Trace[pc + 1])
    /\ pc' = pc + 1
  ELSE
    /\ (Done \/ closing)
    /\ UNCHANGED <<pc, vars>>

PhaseMatches(d, observed) ==
  CASE phase[d] = "abandoned" /\ (pruneState[d] # "none" \/ metadataState[d] # "none") -> observed = "finalizing"
    [] phase[d] = "abandoned" -> observed \in {"preparing", "finalizing"}
    [] phase[d] \in {"finalized", "skipped"} \/ (phase[d] = "rejected" /\ discovered) -> observed = "absent"
    [] OTHER -> observed = phase[d]

SnapshotMatches ==
  pc = 0 \/
  LET e == Trace[pc]
      d == CASE e.op = "Leaf" -> FileParent[e.file]
             [] e.op = "ChildDirSkipped" -> Parent[e.dir]
             [] OTHER -> e.dir IN
  /\ PhaseMatches(d, e.phase)
  /\ e.has_error = hasError[d]
  /\ (e.op \in {"Reject", "Commit"} /\ d # Root => e.parent_has_error = hasError[Parent[d]])
  /\ ("keep_set" \in DOMAIN e => e.keep_set = keepSet[d])
  /\ (e.op = "Admit" /\ d # Root =>
       IF IsPending(phase[Parent[d]])
       THEN "parent_keep_set" \in DOMAIN e /\ e.parent_keep_set = keepSet[Parent[d]]
       ELSE "parent_keep_set" \notin DOMAIN e)
  /\ ("was_created" \in DOMAIN e => e.was_created = wasCreated[d])
  /\ ("expected" \in DOMAIN e => e.expected = expected[d])
  /\ e.prune_state = pruneState[d]
  /\ e.metadata_state = metadataState[d]
  /\ e.closing = closing
  /\ e.done = Done

TraceAccepted ==
  /\ DeleteSafety
  /\ SnapshotMatches
  /\ (pc = Len(Trace) => (Done \/ closing))

=============================================================================
