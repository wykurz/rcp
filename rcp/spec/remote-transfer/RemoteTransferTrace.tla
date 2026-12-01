------------------------- MODULE RemoteTransferTrace -------------------------
(*
 * Trace-validation refinement wrapper for RemoteTransfer.tla.
 *
 * Validates concrete Source <-> Destination wire & outcome traces captured from
 * rcp's Turmoil protocol tests (rcp/tests/turmoil_protocol.rs) and teardown
 * conformance tests (rcp/src/source/discovery/tests/trace_teardown.rs).
 *
 * Events are recorded at the Destination wire boundary (plus endpoint
 * SourceOutcome / DestOutcome), where every causal protocol dependency is
 * preserved. Regular file transfers emit `SourceSendFile` as soon as the `File`
 * header is decoded (checking parent `DirectoryReady` immediately) and
 * `DestProcessLeaf` / `DestShortData` when the payload completes or truncates.
 *
 * Deterministically infers only unobserved peer-side or internal transitions
 * (e.g. SourceBeginDir before DestRecvBegin, SourceRecvReady before
 * SourceSendFile, DestFinalizeDir before DestSendRelease) without ever
 * bypassing a credit limit, reserve-lane rule, manifest contiguity rule,
 * finalization precondition, or DoneSoundness guard.
 *
 * Trace validation binds `StrictReserveEntry = FALSE` (vs. `TRUE` in exhaustive
 * model checking) because asynchronous wire delay allows source to enter the
 * reserve lane right as destination releases a normal slot; CreditBounds,
 * ReserveLaneExclusivity, and reserve ancestor invariants remain strictly
 * enforced on every state.
 *
 * Checked with CHECK_DEADLOCK TRUE and all 9 RemoteTransfer safety invariants:
 *   - Any protocol violation deadlocks before `pc = Len(Trace)`.
 *   - Any incomplete trace deadlocks at `pc = Len(Trace)`.
 *   - Every state satisfies CreditBounds, ReserveLaneExclusivity,
 *     ManifestPrecedesReady, NoPrematureFinalization, BoundedChildAccounting,
 *     ReleaseOrdering, DoneSoundness, and NoFalseSourceSuccess.
 *)
EXTENDS RemoteTransfer

CONSTANTS
  Trace,            \* Sequence of wire/outcome event records
  RejectedInTrace   \* SUBSET Dirs: dirs that emit DirectorySkipped in Trace

VARIABLE pc

traceVars == <<vars, pc>>

TraceInit ==
  /\ Init
  /\ pc = 0

DestFailedInTrace ==
  \E i \in 1..Len(Trace) : Trace[i].op = "DestOutcome" /\ ~Trace[i].ok

RejectRecordsErr == DestFailedInTrace /\ ~FailEarly

HasFutureChildBegin(d, idx) ==
  \E c \in ChildDirs(d) :
    /\ srcDirState[c] = "unseen"
    /\ \E i \in (idx + 1)..Len(Trace) :
         Trace[i].op = "DestRecvBegin" /\ Trace[i].dir = c

(* Directories whose source lifetime credit is now eligible to return. *)
ReleasableCredits ==
  { d \in Dirs :
      /\ srcDirCreditHeld[d]
      /\ srcDirState[d] = "ended"
      /\ (srcDirSkippedSeen[d]
          \/ (dstDirReply[d] = "skipped" /\ ~HasFutureChildBegin(d, pc))
          \/ SrcNoPendingRegFilesIn(d))
      /\ dstLifeReleased[d]
      /\ dstDirEndRecv[d] }

(* Pending Dest -> Src notifications that FIFO guarantees arrive before Done. *)
PendingReady == { d \in Dirs : dstDirReply[d] = "ready" /\ ~srcDirReadySeen[d] }
PendingSkipped == { d \in Dirs : dstDirReply[d] = "skipped" /\ ~srcDirSkippedSeen[d] }
PendingRelease == { d \in Dirs : dstLifeReleased[d] /\ ~srcDirReleaseRecv[d] }

(* Strict ancestors of d that appear as DirectorySkipped in Trace and must
   reject before cascaded child d can reject/flush DirectorySkipped. *)
PendingRejectedAncestors(d) ==
  { a \in Dirs :
      /\ a # d
      /\ IsAncestor(a, d)
      /\ a \in RejectedInTrace
      /\ dstDirState[a] = "preparing" }

(* Strict descendants of d that appear as DirectorySkipped in Trace and may
   have settled d internally right before their own DirectorySkipped flushed. *)
PendingRejectedDescendants(d) ==
  { c \in Dirs :
      /\ c # d
      /\ IsAncestor(d, c)
      /\ c \in RejectedInTrace
      /\ dstDirState[c] = "preparing" }

(* Descendant directories of d that already satisfy every finalization
   precondition and may have finalized internally (settling d) before their own
   DirectoryReleased flushes onto the wire. *)
FinalizableDescendants(d) ==
  { c \in Dirs :
      /\ c # d
      /\ IsAncestor(d, c)
      /\ dstDirState[c] = "announced"
      /\ dstDirReply[c] = "ready"
      /\ dstDirEndRecv[c]
      /\ dstDirCompleted[c] = dstDirExpected[c] }

StepEvent(ev) ==
  CASE ev.op = "DestSendLimits" ->
         DestSendLimits /\ pc' = pc + 1

    [] ev.op = "DestRecvDryRunReady" ->
         IF ~dryRunReadySent
         THEN SourceSendDryRunReady /\ UNCHANGED pc
         ELSE DestRecvDryRunReady /\ pc' = pc + 1

    [] ev.op = "DestRecvBegin" ->
         IF ~limitsRecv THEN
           SourceRecvLimits /\ UNCHANGED pc
         ELSE IF ReleasableCredits # {} THEN
           LET x == CHOOSE d \in ReleasableCredits : TRUE IN
           IF dstDirReply[x] = "skipped" /\ ~srcDirSkippedSeen[x]
           THEN SourceRecvSkipped(x) /\ UNCHANGED pc
           ELSE IF ~srcDirReleaseRecv[x]
           THEN SourceRecvRelease(x) /\ UNCHANGED pc
           ELSE SourceReleaseCredit(x) /\ UNCHANGED pc
         ELSE IF srcDirState[ev.dir] = "unseen" THEN
           SourceBeginDir(ev.dir, ev.class) /\ UNCHANGED pc
         ELSE
           /\ DestRecvBegin(ev.dir)
           /\ dstLifeClass'[ev.dir] = ev.class
           /\ pc' = pc + 1

    [] ev.op = "DestSendManifestChunk" ->
         IF ~dstDirManifest[ev.dir] THEN
           DestSendManifestChunk(ev.dir) /\ pc' = pc + 1
         ELSE IF AllowManifests /\ ~dstFatal /\ dstManifestOpen = ev.dir
                 /\ dstDirState[ev.dir] = "preparing"
                 /\ dstDirReply[ev.dir] = "none" THEN
           \* Additional contiguous manifest chunk before DirectoryReady for the same directory
           UNCHANGED vars /\ pc' = pc + 1
         ELSE FALSE

    [] ev.op = "DestSendReady" ->
         DestSendReady(ev.dir) /\ pc' = pc + 1

    [] ev.op = "DestSendSkipped" ->
         IF PendingRejectedAncestors(ev.dir) # {} THEN
           LET a == CHOOSE x \in PendingRejectedAncestors(ev.dir) :
                      \A y \in PendingRejectedAncestors(ev.dir) :
                        IsAncestor(y, x) => y = x
           IN DestRejectDir(a, RejectRecordsErr) /\ UNCHANGED pc
         ELSE IF dstDirState[ev.dir] = "preparing" THEN
           DestRejectDir(ev.dir, RejectRecordsErr) /\ UNCHANGED pc
         ELSE
           DestSendSkipped(ev.dir) /\ pc' = pc + 1

    [] ev.op = "DestRecvEnd" ->
         IF srcDirState[ev.dir] = "scanning" THEN
           IF dstDirReply[ev.dir] = "skipped" /\ ~srcDirSkippedSeen[ev.dir]
              /\ ~HasFutureChildBegin(ev.dir, pc)
           THEN SourceRecvSkipped(ev.dir) /\ UNCHANGED pc
           ELSE SourceEndDirCount(ev.dir, ev.count) /\ UNCHANGED pc
         ELSE
           /\ DestRecvEnd(ev.dir)
           /\ dstDirExpected'[ev.dir] = ev.count
           /\ pc' = pc + 1

    [] ev.op = "SourceSendFile" ->
         LET p == FileParent[ev.file] IN
         IF ~limitsRecv THEN
           SourceRecvLimits /\ UNCHANGED pc
         ELSE IF p # "NONE" /\ dstDirReply[p] = "ready" /\ ~srcDirReadySeen[p] THEN
           SourceRecvReady(p) /\ UNCHANGED pc
         ELSE
           SourceSendFile(ev.file) /\ pc' = pc + 1

    [] ev.op = "DestProcessLeaf" ->
         LET p == FileParent[ev.file] IN
         IF ev.outcome \in {"ok", "recoverable_err"} THEN
           DestProcessLeaf(ev.file, ev.outcome) /\ pc' = pc + 1
         ELSE IF ~limitsRecv THEN
           SourceRecvLimits /\ UNCHANGED pc
         ELSE IF ev.outcome = "unchanged"
                 /\ p # "NONE" /\ dstDirReply[p] = "ready" /\ ~srcDirReadySeen[p] THEN
           SourceRecvReady(p) /\ UNCHANGED pc
         ELSE IF srcFileState[ev.file] = "unseen" THEN
           /\ CASE ev.outcome = "symlink_ok" -> SourceSendSymlink(ev.file)
                [] ev.outcome = "skipped"    -> SourceSendFileSkipped(ev.file)
                [] ev.outcome = "unchanged"  -> SourceSendFileUnchanged(ev.file)
                [] OTHER                     -> FALSE
           /\ UNCHANGED pc
         ELSE
           DestProcessLeaf(ev.file, ev.outcome) /\ pc' = pc + 1

    [] ev.op = "DestShortData" ->
         DestShortDataFault(ev.file) /\ pc' = pc + 1

    [] ev.op = "DestSendRelease" ->
         IF PendingRejectedDescendants(ev.dir) # {} THEN
           LET c == CHOOSE x \in PendingRejectedDescendants(ev.dir) :
                      \A y \in PendingRejectedDescendants(ev.dir) :
                        IsAncestor(y, x) => y = x
           IN DestRejectDir(c, RejectRecordsErr) /\ UNCHANGED pc
         ELSE IF FinalizableDescendants(ev.dir) # {} THEN
           LET c == CHOOSE x \in FinalizableDescendants(ev.dir) : TRUE IN
           DestFinalizeDir(c) /\ UNCHANGED pc
         ELSE IF dstDirState[ev.dir] = "announced" THEN
           DestFinalizeDir(ev.dir) /\ UNCHANGED pc
         ELSE
           DestSendRelease(ev.dir) /\ pc' = pc + 1

    [] ev.op = "DestRecvDiscoveryComplete" ->
         IF ~DryRun /\ ~limitsRecv THEN
           SourceRecvLimits /\ UNCHANGED pc
         ELSE IF ~discoverySent THEN
           SourceSendDiscoveryComplete /\ UNCHANGED pc
         ELSE
           /\ DestRecvDiscoveryComplete
           /\ hasRootItem = ev.has_root
           /\ pc' = pc + 1

    [] ev.op = "DestSendDone" ->
         DestSendDone /\ pc' = pc + 1

    [] ev.op = "ControlDestEOF" ->
         IF dstFatal /\ ctrlDstClosed /\ ~doneSent THEN
           UNCHANGED vars /\ pc' = pc + 1
         ELSE IF ~dstFatal /\ ~doneSent THEN
           /\ \/ DestFailEarlyAbort
              \/ DestObserveControlEOF
              \/ DestTransportAbort
           /\ pc' = pc + 1
         ELSE FALSE

    [] ev.op = "ControlSrcEOF" ->
         IF doneSent THEN
           UNCHANGED vars /\ pc' = pc + 1
         ELSE IF ~srcFatal THEN
           /\ \/ SourceObserveControlEOF
              \/ SourceFatalAbort
           /\ pc' = pc + 1
         ELSE
           UNCHANGED vars /\ pc' = pc + 1

    [] ev.op = "SourceOutcome" ->
         IF doneSent /\ ~doneRecv /\ ~srcFatal THEN
           IF PendingReady # {} THEN
             SourceRecvReady(CHOOSE d \in PendingReady : TRUE) /\ UNCHANGED pc
           ELSE IF PendingSkipped # {} THEN
             SourceRecvSkipped(CHOOSE d \in PendingSkipped : TRUE) /\ UNCHANGED pc
           ELSE IF PendingRelease # {} THEN
             SourceRecvRelease(CHOOSE d \in PendingRelease : TRUE) /\ UNCHANGED pc
           ELSE
             SourceRecvDone /\ UNCHANGED pc
         ELSE IF ctrlDstClosed /\ ~doneSent /\ ~srcFatal THEN
           SourceObserveControlEOF /\ UNCHANGED pc
         ELSE IF ~ev.ok /\ ~srcFatal /\ ~srcCollectedErr /\ ~doneRecv THEN
           SourceFatalAbort /\ UNCHANGED pc
         ELSE
           /\ SourceFinish
           /\ srcOutcome' = IF ev.ok THEN "ok" ELSE "err"
           /\ pc' = pc + 1

    [] ev.op = "DestOutcome" ->
         IF ctrlSrcClosed /\ ~doneSent /\ ~dstFatal THEN
           DestObserveControlEOF /\ UNCHANGED pc
         ELSE IF ~ev.ok /\ ~dstFatal /\ ~dstCollectedErr /\ ~doneSent THEN
           DestTransportAbort /\ UNCHANGED pc
         ELSE
           /\ DestFinish
           /\ dstOutcome' = IF ev.ok THEN "ok" ELSE "err"
           /\ pc' = pc + 1

    [] OTHER -> FALSE

TraceNext ==
  \/ (pc < Len(Trace) /\ StepEvent(Trace[pc + 1]))
  \/ (pc = Len(Trace) /\ BothTerminated /\ UNCHANGED traceVars)

TraceAccepted == pc = Len(Trace) => BothTerminated

=============================================================================
