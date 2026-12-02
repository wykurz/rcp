------------------------ MODULE DirectoryTrackerTrace ------------------------
(*
 * Replay the destination tracker's mutex-visible transitions. An event names
 * an operation and contains the actual Rust state sampled immediately after
 * it. Advance the model from the operation alone. TrackerSnapshotMatches
 * then compares the phase, counts, acknowledgement and completion/error flags
 * with that observation. At a mismatch, Trace[pc] is the actual sample and
 * tracker is the predicted post-state.
 *)
EXTENDS DirectoryLifecycle, Sequences, Naturals

CONSTANTS Dirs, Root, Parent, FailEarly, Trace
VARIABLES pc, tracker
vars == <<pc, tracker>>

TraceInit ==
  /\ pc = 0
  /\ tracker = [phase      |-> [d \in Dirs |-> "absent"],
                completed  |-> [d \in Dirs |-> 0],
                expected   |-> [d \in Dirs |-> 0],
                sealed     |-> {},
                pendingAck |-> {},
                discovered |-> FALSE,
                rootDone   |-> FALSE,
                closing    |-> FALSE,
                collected  |-> FALSE]

CanCharge(s, d) ==
  CanRecordChild(s.phase[d], d \in s.sealed, s.completed[d], s.expected[d])

(* A committed or rejected directory discharges exactly one obligation in
   its direct accepted parent. Rejection under a rejected parent is inert. *)
CanSettle(s, d) ==
  d = Root \/ s.phase[Parent[d]] = "rejected" \/ CanCharge(s, Parent[d])

Settle(s, d, phase) ==
  LET retired == [s EXCEPT !.phase[d] = phase] IN
  IF d = Root THEN [retired EXCEPT !.rootDone = TRUE]
  ELSE IF s.phase[Parent[d]] = "rejected" THEN retired
  ELSE [retired EXCEPT !.completed[Parent[d]] = @ + 1]

Enabled(s, ev) ==
  LET d == ev.dir IN
  /\ d \in Dirs
  /\ CASE ev.op = "Admit" ->
            /\ ~s.discovered
            /\ s.phase[d] = "absent"
            /\ d = Root \/ IsPending(s.phase[Parent[d]]) \/ s.phase[Parent[d]] = "rejected"
       [] ev.op = "Secure" ->
            /\ ~s.closing
            /\ s.phase[d] = "preparing"
            /\ d = Root \/ CanPrepareChild(s.phase[Parent[d]])
       [] ev.op = "Ready" -> s.phase[d] = "secured"
       [] ev.op = "End" ->
            /\ ~s.discovered /\ d \notin s.sealed
            /\ IsPending(s.phase[d]) \/ s.phase[d] = "rejected"
            /\ ev.count \in Nat
            /\ s.phase[d] = "rejected" \/ s.completed[d] <= ev.count
       [] ev.op = "Leaf" -> CanCharge(s, d)
       [] ev.op = "Claim" ->
            /\ ~s.closing
            /\ CanClaimFinalization(s.phase[d], d \in s.sealed, s.completed[d], s.expected[d])
       [] ev.op = "Commit" ->
            /\ s.phase[d] = "finalizing"
            /\ CanSettle(s, d)
       [] ev.op = "Reject" ->
            /\ s.phase[d] = "preparing"
            /\ d = Root \/ CanPrepareChild(s.phase[Parent[d]]) \/ s.phase[Parent[d]] = "rejected"
            /\ CanSettle(s, d)
       [] ev.op = "Skipped" -> s.phase[d] = "rejected" /\ d \in s.pendingAck
       [] ev.op = "Collect" -> ~FailEarly /\ s.phase[d] = "finalizing"
       [] ev.op \in {"Cancel", "Fatal"} ->
            /\ s.phase[d] = "finalizing"
            /\ ev.op = "Cancel" \/ FailEarly
       [] ev.op = "Discover" ->
            /\ d = Root /\ ~s.discovered
            /\ \A x \in Dirs : s.phase[x] = "absent" \/ x \in s.sealed
       [] OTHER -> FALSE

Advance(s, ev) ==
  LET d == ev.dir IN
  CASE ev.op = "Admit" -> [s EXCEPT !.phase[d] = "preparing", !.pendingAck = @ \cup {d}]
    [] ev.op = "Secure" -> [s EXCEPT !.phase[d] = "secured"]
    [] ev.op = "Ready" -> [s EXCEPT !.phase[d] = "announced", !.pendingAck = @ \ {d}]
    [] ev.op = "End" -> [s EXCEPT !.sealed = @ \cup {d}, !.expected[d] = ev.count]
    [] ev.op = "Leaf" -> [s EXCEPT !.completed[d] = @ + 1]
    [] ev.op = "Claim" -> [s EXCEPT !.phase[d] = "finalizing"]
    [] ev.op = "Commit" -> Settle(s, d, "finalized")
    [] ev.op = "Reject" -> Settle(s, d, "rejected")
    [] ev.op = "Skipped" -> [s EXCEPT !.pendingAck = @ \ {d}]
    [] ev.op = "Collect" -> [s EXCEPT !.collected = TRUE]
    [] ev.op \in {"Fatal", "Cancel"} -> [s EXCEPT !.closing = TRUE, !.phase[d] = "abandoned"]
    [] ev.op = "Discover" -> [s EXCEPT !.discovered = TRUE]

TrackerDone(s) ==
  /\ s.discovered /\ s.rootDone /\ s.pendingAck = {}
  /\ \A d \in Dirs : s.phase[d] \in {"absent", "finalized", "rejected"}

TraceNext ==
  IF pc < Len(Trace)
  THEN LET ev == Trace[pc + 1] IN
       /\ Enabled(tracker, ev)
       /\ tracker' = Advance(tracker, ev)
       /\ pc' = pc + 1
  ELSE /\ TrackerDone(tracker) \/ tracker.closing
       /\ UNCHANGED vars

(* Rust retires a committed record, compacts rejection history at discovery,
   and keeps a finalizing marker without the old pending counter. *)
ObservedPhase(s, d) ==
  CASE IsClaimed(s.phase[d]) -> "finalizing"
    [] s.phase[d] = "finalized" \/ (s.phase[d] = "rejected" /\ s.discovered) -> "absent"
    [] OTHER -> s.phase[d]

ObservedCount(s, d) == IF IsPending(s.phase[d]) THEN s.completed[d] ELSE "none"

TrackerSnapshotMatches ==
  pc = 0 \/
  LET ev == Trace[pc]
      d == ev.dir
      s == tracker IN
  /\ ev.phase = ObservedPhase(s, d)
  /\ ev.processed = ObservedCount(s, d)
  /\ ev.parent_processed = (IF d = Root THEN "none" ELSE ObservedCount(s, Parent[d]))
  /\ ev.root_complete = s.rootDone
  /\ ev.ack_pending = (d \in s.pendingAck)
  /\ ev.discovered = s.discovered
  /\ ev.closing = s.closing
  /\ ev.collected = s.collected
  /\ ev.done = TrackerDone(s)

=============================================================================
