------------------------- MODULE RemoteTransferTrace -------------------------
(*
 * Trace-validation refinement wrapper for RemoteTransfer.tla.
 *
 * Validates concrete Source <-> Destination wire & outcome traces captured from
 * rcp's Turmoil protocol tests (rcp/tests/turmoil_protocol.rs) and teardown
 * conformance tests (rcp/src/source/discovery/tests/trace_teardown.rs).
 *
 * Events are recorded at the destination wire boundary, both endpoint
 * outcomes and, for selected files, the source jobs themselves. Regular
 * file transfers emit `SourceSendFile` as soon as the `File`
 * header is decoded and `DestRecvFilePayload` / `DestShortData` when the
 * payload completes or truncates. Complete bytes can justify local settlement
 * at Release/Done. A destination outcome can identify paths whose local write
 * failed even though the payload drained. `DestRecvSymlink` records its
 * incoming control frame. The destination handles it before reading the next
 * source control message. Synthetic traces may supply an explicit local
 * `DestProcessLeaf` result.
 *
 * Infers only unobserved peer-side or internal transitions
 * (e.g. SourceBeginDir before DestRecvBegin, SourceRecvReady before
 * SourceSendFile, claim and commit before DestSendRelease) without ever
 * bypassing a credit limit, reserve-lane rule, manifest contiguity rule,
 * finalization precondition, or DoneSoundness guard.
 *
 * Trace validation binds `StrictReserveEntry = FALSE` (vs. `TRUE` in exhaustive
 * model checking) because asynchronous wire delay allows source to enter the
 * reserve lane right as destination releases a normal slot; CreditBounds,
 * ReserveLaneExclusivity, and reserve ancestor invariants remain strictly
 * enforced on every state.
 *
 * Checked with CHECK_DEADLOCK TRUE and the RemoteTransfer safety invariants:
 *   - Any protocol violation deadlocks before `pc = Len(Trace)`.
 *   - Any incomplete trace deadlocks at `pc = Len(Trace)`.
 *   - Every state satisfies CreditBounds, ReserveLaneExclusivity,
 *     ManifestPrecedesReady, NoPrematureFinalization, BoundedChildAccounting,
 *     ReleaseOrdering, DoneSoundness, NoFalseSourceSuccess and SourceJobDrain.
 *)
EXTENDS RemoteTransfer

CONSTANTS
  Trace,              \* Sequence of wire/outcome event records
  RejectedInTrace,    \* SUBSET Dirs: dirs that emit DirectorySkipped in Trace
  ObservedSourceJobs, \* paths watched for actual admissions and returning workers
  DeleteEnabled       \* BOOLEAN: whether remote --delete is enabled

VARIABLES
  pc,
  dryRunDeleteStack,
  dryRunDeleteRootSeen

dryRunDeleteVars == <<dryRunDeleteStack, dryRunDeleteRootSeen>>
replayState == <<vars, dryRunDeleteVars>>
traceVars == <<replayState, pc>>

(* A passive observation consumes one event and preserves the entire replay state. *)
ObserveEvent == UNCHANGED replayState /\ pc' = pc + 1

CopyOutcomes == ComparedFileOutcomes("kept", "changed")

TraceInit ==
  /\ Init
  /\ ObservedSourceJobs \subseteq {e \in Files : FileKind[e] = "file"}
  /\ pc = 0
  /\ dryRunDeleteStack = <<>>
  /\ dryRunDeleteRootSeen = FALSE

DestFailedInTrace ==
  \E i \in 1..Len(Trace) : Trace[i].op = "DestOutcome" /\ ~Trace[i].ok

DrainProgressThrough(n) ==
  {Trace[i].file : i \in {j \in 1..n : Trace[j].op = "DestDrainProgress"}}

(* The rejected-file workload observes which payload the receiver discards.
   Its collected error cannot be attributed to a successful sibling. *)
RecordedFileErrors ==
  UNION {Trace[i].recoverable_files :
           i \in {j \in 1..Len(Trace) : Trace[j].op = "DestOutcome"
                                        /\ "recoverable_files" \in DOMAIN Trace[j]}}
  \cup DrainProgressThrough(Len(Trace))

PayloadsThrough(n) ==
  {Trace[i].file : i \in {j \in 1..n : Trace[j].op = "DestRecvFilePayload"}}

HeadersThrough(n) ==
  {Trace[i].file : i \in {j \in 1..n : Trace[j].op = "SourceSendFile"}}

ControlFileOutcomes(e) ==
  {Trace[i].outcome : i \in {j \in 1..Len(Trace) :
      Trace[j].op = "DestProcessLeaf" /\ Trace[j].file = e
      /\ Trace[j].outcome \in {"skipped", "unchanged"}}}

UnsettledPayloads == {e \in PayloadsThrough(pc) : dstFileOutcome[e] = "none"}

SymlinksThrough(n) ==
  {Trace[i].file : i \in {j \in 1..n : Trace[j].op = "DestRecvSymlink"}}

LocalLeafResults ==
  {i \in 1..Len(Trace) :
      Trace[i].op = "DestProcessLeaf" /\ Trace[i].outcome \in RegularFileOutcomes \cup {"symlink_ok"}}

ClassifiedLeaves == {Trace[i].file : i \in LocalLeafResults}

(* A clean Done with a failed destination can report a collected error
   without naming the path. At most one unobserved error suffices to explain
   that aggregate bit. Replay each possible witness at its real transition,
   and require the last eligible operation to fail if none has yet. An
   explicit file result or attributed error never becomes another path's
   evidence. Failed sessions that tore down without Done need no such witness. *)
UnattributedError ==
  /\ ~DryRun /\ ~FailEarly /\ DestFailedInTrace
  /\ \E i \in 1..Len(Trace) : Trace[i].op = "DestSendDone"
  /\ RecordedFileErrors = {}
  /\ \A i \in LocalLeafResults : Trace[i].outcome # "recoverable_err"

(* A symlink below a rejected parent is ignored without an independent
   filesystem operation. It cannot explain the receiver's error. *)
UnclassifiedLeaves ==
  (PayloadsThrough(Len(Trace)) \cup
    {e \in SymlinksThrough(Len(Trace)) :
        FileParent[e] = "NONE" \/ \A a \in RejectedInTrace : ~IsAncestor(a, FileParent[e])})
  \ ClassifiedLeaves
ErrorEligibleDirs ==
  {Trace[i].dir : i \in {j \in 1..Len(Trace) : Trace[j].op = "DestSendReady"}}
  \cup {d \in RejectedInTrace : \A a \in RejectedInTrace \ {d} : ~IsAncestor(a, d)}

ErrorChoices(eligible) ==
  IF eligible /\ UnattributedError /\ ~dstCollectedErr THEN
    LET remaining == Cardinality({e \in UnclassifiedLeaves : dstFileOutcome[e] = "none"})
                     + Cardinality({d \in ErrorEligibleDirs : dstDirState[d] \notin {"rejected", "finalized"}})
    IN IF remaining = 1 THEN {TRUE} ELSE BOOLEAN
  ELSE {FALSE}

SettleWireLeaf(e, success) ==
  IF e \in RecordedFileErrors THEN DestProcessLeaf(e, "recoverable_err")
  ELSE \E err \in ErrorChoices(e \in UnclassifiedLeaves) :
         DestProcessLeaf(e, IF err THEN "recoverable_err" ELSE success)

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

ReceiveThroughDone ==
  IF PendingReady # {} THEN SourceRecvReady(CHOOSE d \in PendingReady : TRUE)
  ELSE IF PendingSkipped # {} THEN SourceRecvSkipped(CHOOSE d \in PendingSkipped : TRUE)
  ELSE IF PendingRelease # {} THEN SourceRecvRelease(CHOOSE d \in PendingRelease : TRUE)
  ELSE SourceRecvDone

ReturnTraceCredit ==
  LET d == CHOOSE x \in ReleasableCredits : TRUE IN
  IF dstDirReply[d] = "skipped" /\ ~srcDirSkippedSeen[d] THEN SourceRecvSkipped(d)
  ELSE IF ~srcDirReleaseRecv[d] THEN SourceRecvRelease(d)
  ELSE SourceReleaseCredit(d)

UnobservedAdmissions(entries) ==
  {e \in entries \ ObservedSourceJobs : srcFileState[e] = "unseen" /\ srcJobs[e] = "none"}

(* When --delete is active and a non-rejected directory ends with delete_authorized = FALSE
   in collect-errors mode, the source recorded a scan/classification/special error while
   scanning d. Record srcCollectedErr here instead of misattributing it to a sibling file job. *)
SourceEndDirWithScanError(d, count) ==
  /\ ~DryRun /\ ~FailEarly /\ ~srcFatal /\ ~discoverySent
  /\ srcDirState[d] = "scanning"
  /\ (srcDirSkippedSeen[d] \/ FilesSubmitted(d))
  /\ Cardinality(AdmittedLeaves(d)) <= count
  /\ (srcDirClass[d] = "Reserve" => MayEndScan(SrcReserveScans, d))
  /\ srcDirState' = [srcDirState EXCEPT ![d] = "ended"]
  /\ srcDirEndCount' = [srcDirEndCount EXCEPT ![d] = count]
  /\ srcCollectedErr' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirClass, srcDirCreditHeld,
                 srcDirReadySeen, srcDirSkippedSeen, srcDirReleaseRecv,
                 sourceLeaves, dstDirState, dstDirManifest, dstManifestOpen,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, dstCollectedErr, srcFatal,
                 dstFatal, srcOutcome, dstOutcome>>

SendEndForTrace(ev) ==
  LET d == ev.dir
      submit == UnobservedAdmissions(ChildRegFiles(d))
  IN IF dstDirReply[d] = "skipped" /\ ~srcDirSkippedSeen[d] /\ ~HasFutureChildBegin(d, pc)
     THEN SourceRecvSkipped(d)
     ELSE IF ~srcDirSkippedSeen[d] /\ submit # {} THEN SourceJobAdmit(CHOOSE e \in submit : TRUE)
     ELSE IF DeleteEnabled /\ ~FailEarly /\ "delete_authorized" \in DOMAIN ev
             /\ ~ev.delete_authorized /\ ~srcDirSkippedSeen[d]
     THEN SourceEndDirWithScanError(d, ev.count)
     ELSE SourceEndDirCount(d, ev.count)

(* The source cannot send End or DiscoveryComplete after its fatal latch.
   When the peer reads an in-flight seal later, replay its send before the
   observed error, in source control-stream order. *)
InFlightSeals ==
  {i \in (pc + 1)..Len(Trace) :
    IF Trace[i].op = "DestRecvEnd" THEN srcDirState[Trace[i].dir] = "scanning"
    ELSE Trace[i].op = "DestRecvDiscoveryComplete" /\ ~discoverySent}

SendFirstSeal ==
  LET i == CHOOSE j \in InFlightSeals : \A k \in InFlightSeals : j <= k IN
  IF Trace[i].op = "DestRecvEnd" THEN SendEndForTrace(Trace[i])
  ELSE SourceSendDiscoveryComplete

(* A fixture can see queue admission before its destination reads the
   containing directory's Begin. Its eventual wire class still binds it. *)
BeginJobAncestor(p) ==
  LET path == {a \in Dirs : IsAncestor(a, p) /\ srcDirState[a] = "unseen"}
      d == CHOOSE a \in path : \A b \in path : IsAncestor(a, b)
  IN \E i \in (pc + 1)..Len(Trace) :
       /\ Trace[i].op = "DestRecvBegin" /\ Trace[i].dir = d
       /\ SourceBeginDir(d, Trace[i].class)

(* The receiver's header tap and source task result can arrive in either
   order. Materialize the actual send before the first observation, then
   require exactly one receiver header before a payload or short-data event. *)
SendPayloadForTrace(e) ==
  LET p == FileParent[e] IN
  IF ~limitsRecv THEN SourceRecvLimits
  ELSE IF srcJobs[e] = "none" THEN e \notin ObservedSourceJobs /\ SourceJobAdmit(e)
  ELSE IF p # "NONE" /\ ~srcDirReadySeen[p] THEN SourceRecvReady(p)
  ELSE SourceSendFile(e)

SendControlFileForTrace(e, outcome) ==
  LET p == FileParent[e] IN
  IF p # "NONE" /\ ~srcDirReadySeen[p] /\ (outcome = "unchanged" \/ srcJobs[e] = "active") THEN
    SourceRecvReady(p)
  ELSE IF outcome = "unchanged" THEN SourceSendFileUnchanged(e)
  ELSE SourceSendFileSkipped(e)

(* A wire-only trace does not observe which senders have returned. On
   shutdown, an unexplained source error can be witnessed by an outstanding
   sender's payload or control flush. Watching a job disables this inference;
   a fatal teardown can still cancel a sibling before its worker returns. *)
DrainForTrace ==
  LET hidden == ActiveSourceJobs \ ObservedSourceJobs
      senders == {e \in hidden : srcFileState[e] # "unseen"}
      needsError == ~srcCollectedErr /\ \E i \in 1..Len(Trace) :
                      Trace[i].op = "SourceOutcome" /\ ~Trace[i].ok
  IN IF ~doneRecv THEN ObservedSourceJobs = {} /\ ReceiveThroughDone
     ELSE IF needsError /\ senders # {} THEN SourceJobResult(CHOOSE e \in senders : TRUE, FALSE)
     ELSE IF hidden # {} THEN SourceJobResult(CHOOSE e \in hidden : TRUE, TRUE)
     ELSE SourceCloseAfterDrain

(* Ready, a manifest, or a child's own preparation proves earlier secured
   publication up the path. A skipped descendant can instead have woken on
   an ancestor's rejection, even before that ancestor flushed its reply. *)
PreparingPath(d) == {a \in Dirs : IsAncestor(a, d) /\ dstDirState[a] = "preparing"}
FirstAncestor(path) == CHOOSE a \in path : \A b \in path : IsAncestor(a, b)

PublishFor(d) == DestPublishSecured(FirstAncestor(PreparingPath(d)))

RejectFor(d) ==
  LET r == FirstAncestor(PreparingPath(d) \cap (RejectedInTrace \cup {d}))
  IN IF PreparingPath(r) \ {r} # {}
     THEN PublishFor(r)
     ELSE \E err \in ErrorChoices(r \in ErrorEligibleDirs) : DestRejectDir(r, err)

ResolveSymlinkParent(p) ==
  IF PreparingPath(p) \cap RejectedInTrace # {} THEN RejectFor(p) ELSE PublishFor(p)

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
      /\ \/ dstDirState[c] = "finalizing"
         \/ CanClaimFinalization(dstDirState[c], dstDirEndRecv[c], dstDirCompleted[c], dstDirExpected[c]) }

FinishForWire(d) ==
  IF dstDirState[d] = "finalizing" THEN
    \E err \in ErrorChoices(d \in ErrorEligibleDirs) : DestCommitFinalization(d, err)
  ELSE DestClaimFinalization(d)

StepTransferEvent(ev) ==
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
           ReturnTraceCredit /\ UNCHANGED pc
         ELSE IF srcDirState[ev.dir] = "unseen" THEN
           SourceBeginDir(ev.dir, ev.class) /\ UNCHANGED pc
         ELSE
           /\ DestRecvBegin(ev.dir)
           /\ dstLifeClass'[ev.dir] = ev.class
           /\ pc' = pc + 1

    [] ev.op = "DestSendManifestChunk" ->
         IF PreparingPath(ev.dir) # {} THEN
           PublishFor(ev.dir) /\ UNCHANGED pc
         ELSE IF ~dstDirManifest[ev.dir] THEN
           DestSendManifestChunk(ev.dir) /\ pc' = pc + 1
         ELSE IF AllowManifests /\ ~dstFatal /\ dstManifestOpen = ev.dir
                 /\ dstDirState[ev.dir] = "secured"
                 /\ dstDirReply[ev.dir] = "none" THEN
           \* Additional contiguous manifest chunk before DirectoryReady for the same directory
           UNCHANGED vars /\ pc' = pc + 1
         ELSE FALSE

    [] ev.op = "DestSendReady" ->
         IF PreparingPath(ev.dir) # {} THEN
           PublishFor(ev.dir) /\ UNCHANGED pc
         ELSE DestSendReady(ev.dir) /\ pc' = pc + 1

    [] ev.op = "DestSendSkipped" ->
         IF dstDirState[ev.dir] = "preparing" THEN
           RejectFor(ev.dir) /\ UNCHANGED pc
         ELSE
           DestSendSkipped(ev.dir) /\ pc' = pc + 1

    [] ev.op = "DestRecvExtraKeep" ->
         /\ DeleteEnabled /\ ~DryRun /\ ~discoveryRecv /\ ~dstFatal /\ ~doneSent
         /\ ev.dir \in Dirs
         /\ dstDirState[ev.dir] \in {"preparing", "secured", "announced", "rejected"}
         /\ ~dstDirEndRecv[ev.dir]
         /\ UNCHANGED vars /\ pc' = pc + 1

    [] ev.op = "DestRecvEnd" ->
         /\ ("delete_authorized" \in DOMAIN ev => (ev.delete_authorized => DeleteEnabled))
         /\ IF srcDirState[ev.dir] = "scanning" THEN
              SendEndForTrace(ev) /\ UNCHANGED pc
            ELSE
              /\ DestRecvEnd(ev.dir)
              /\ dstDirExpected'[ev.dir] = ev.count
              /\ pc' = pc + 1

    [] ev.op = "SourceJobAdmit" ->
         LET p == FileParent[ev.file] IN
         /\ ev.file \in ObservedSourceJobs
         /\ IF ~limitsRecv THEN SourceRecvLimits /\ UNCHANGED pc
            ELSE IF p # "NONE" /\ srcDirState[p] = "unseen" THEN
              IF ReleasableCredits # {} THEN ReturnTraceCredit /\ UNCHANGED pc
              ELSE BeginJobAncestor(p) /\ UNCHANGED pc
            ELSE SourceJobAdmit(ev.file) /\ pc' = pc + 1

    [] ev.op = "SourceSendFile" ->
         /\ ev.file \notin HeadersThrough(pc)
         /\ IF srcFileState[ev.file] = "sent_file" THEN UNCHANGED vars /\ pc' = pc + 1
            ELSE SendPayloadForTrace(ev.file)
                 /\ pc' = IF srcFileState'[ev.file] = "sent_file" THEN pc + 1 ELSE pc

    [] ev.op = "DestRecvContentHashRequest" ->
         LET p == FileParent[ev.file] IN
         IF ~limitsRecv THEN SourceRecvLimits /\ UNCHANGED pc
         ELSE IF srcJobs[ev.file] = "none" THEN
           ev.file \notin ObservedSourceJobs /\ SourceJobAdmit(ev.file) /\ UNCHANGED pc
         ELSE IF p # "NONE" /\ ~srcDirReadySeen[p] THEN
           SourceRecvReady(p) /\ UNCHANGED pc
         ELSE
           SourceSendContentHashRequest(ev.file) /\ pc' = pc + 1

    [] ev.op = "DestSendContentHashResponse" ->
         DestSendContentHashResponse(ev.file) /\ pc' = pc + 1

    [] ev.op = "SourceJobResult" ->
         LET p == FileParent[ev.file]
             control == ControlFileOutcomes(ev.file)
         IN
         /\ ev.file \in ObservedSourceJobs /\ srcJobs[ev.file] = "active"
         /\ IF srcFileState[ev.file] = "unseen" /\ ev.file \in HeadersThrough(Len(Trace)) THEN
              SendPayloadForTrace(ev.file) /\ UNCHANGED pc
            ELSE IF srcFileState[ev.file] = "unseen" /\ control # {} THEN
              SendControlFileForTrace(ev.file, CHOOSE o \in control : TRUE) /\ UNCHANGED pc
            ELSE IF ev.ok /\ srcFileState[ev.file] = "unseen" /\ p # "NONE"
                       /\ dstDirReply[p] = "skipped" /\ ~srcDirSkippedSeen[p] THEN
              SourceRecvSkipped(p) /\ UNCHANGED pc
            ELSE IF ~ev.ok /\ srcFileState[ev.file] = "unseen" /\ p # "NONE"
                       /\ dstDirReply[p] = "ready" /\ ~srcDirReadySeen[p] THEN
              SourceRecvReady(p) /\ UNCHANGED pc
            ELSE IF ~ev.ok /\ InFlightSeals # {} THEN SendFirstSeal /\ UNCHANGED pc
            ELSE SourceJobResult(ev.file, ev.ok) /\ pc' = pc + 1

    [] ev.op = "SourceRecvDone" ->
         /\ doneSent /\ ~doneRecv
         /\ ReceiveThroughDone
         /\ pc' = IF doneRecv' THEN pc + 1 ELSE pc

    [] ev.op = "DestRecvFilePayload" ->
         /\ ~dstFatal /\ ~doneSent
         /\ srcFileState[ev.file] = "sent_file" /\ dstFileOutcome[ev.file] = "none"
         /\ ev.file \in HeadersThrough(pc)
         /\ ev.file \notin PayloadsThrough(pc)
         /\ UNCHANGED vars /\ pc' = pc + 1

    [] ev.op = "DestRecvSymlink" ->
         IF ~limitsRecv THEN SourceRecvLimits /\ UNCHANGED pc
         ELSE SourceSendSymlink(ev.file) /\ pc' = pc + 1

    [] ev.op = "DestProcessLeaf" ->
         LET p == FileParent[ev.file] IN
         IF FileKind[ev.file] = "file" /\ ev.outcome \in RegularFileOutcomes THEN
           ev.file \in HeadersThrough(pc) /\ DestProcessLeaf(ev.file, ev.outcome) /\ pc' = pc + 1
         ELSE IF ~limitsRecv THEN
           SourceRecvLimits /\ UNCHANGED pc
         ELSE IF srcFileState[ev.file] = "unseen" THEN
           /\ CASE FileKind[ev.file] = "symlink" /\ ev.outcome \in {"symlink_ok", "recoverable_err"} ->
                       SourceSendSymlink(ev.file)
                [] ev.outcome \in {"skipped", "unchanged"} ->
                       SendControlFileForTrace(ev.file, ev.outcome)
                [] OTHER                     -> FALSE
           /\ UNCHANGED pc
         ELSE IF FileKind[ev.file] = "symlink" /\ p # "NONE" /\ dstDirState[p] = "preparing" THEN
           ResolveSymlinkParent(p) /\ UNCHANGED pc
         ELSE
           DestProcessLeaf(ev.file, ev.outcome) /\ pc' = pc + 1

    [] ev.op = "DestShortData" ->
         /\ ev.file \in HeadersThrough(pc)
         /\ ev.file \notin PayloadsThrough(pc)
         /\ DestShortDataFault(ev.file) /\ pc' = pc + 1

    [] ev.op = "DestSendRelease" ->
         LET payloads == {e \in UnsettledPayloads : FileParent[e] # "NONE" /\ IsAncestor(ev.dir, FileParent[e])}
         IN IF dstDirState[ev.dir] = "rejected" THEN
           DestSendRelease(ev.dir) /\ pc' = pc + 1
         ELSE IF payloads # {} THEN
           SettleWireLeaf(CHOOSE e \in payloads : TRUE, "ok") /\ UNCHANGED pc
         ELSE IF PendingRejectedDescendants(ev.dir) # {} THEN
           RejectFor(CHOOSE c \in PendingRejectedDescendants(ev.dir) : TRUE) /\ UNCHANGED pc
         ELSE IF FinalizableDescendants(ev.dir) # {} THEN
           LET c == CHOOSE x \in FinalizableDescendants(ev.dir) : TRUE IN
           FinishForWire(c) /\ UNCHANGED pc
         ELSE IF dstDirState[ev.dir] \in {"announced", "finalizing"} THEN
           FinishForWire(ev.dir) /\ UNCHANGED pc
         ELSE
           DestSendRelease(ev.dir) /\ pc' = pc + 1

    [] ev.op = "DestRecvDiscoveryComplete" ->
         /\ Len(dryRunDeleteStack) = 0
         /\ IF ~DryRun /\ ~limitsRecv THEN
              SourceRecvLimits /\ UNCHANGED pc
            ELSE IF ~DryRun /\ RootDir = "NONE" /\ UnobservedAdmissions({e \in Files : FileKind[e] = "file"}) # {} THEN
              SourceJobAdmit(CHOOSE e \in UnobservedAdmissions({f \in Files : FileKind[f] = "file"}) : TRUE) /\ UNCHANGED pc
            ELSE IF ~discoverySent THEN
              SourceSendDiscoveryComplete /\ UNCHANGED pc
            ELSE
              /\ DestRecvDiscoveryComplete
              /\ hasRootItem = ev.has_root
              /\ pc' = pc + 1

    [] ev.op = "DestSendDone" ->
         IF UnsettledPayloads # {} THEN
           SettleWireLeaf(CHOOSE e \in UnsettledPayloads : TRUE, "ok") /\ UNCHANGED pc
         ELSE DestSendDone /\ pc' = pc + 1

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
         IF ctrlSrcClosed THEN
           UNCHANGED vars /\ pc' = pc + 1
         ELSE IF doneSent THEN
           /\ DrainForTrace
           /\ pc' = IF ctrlSrcClosed' THEN pc + 1 ELSE pc
         ELSE
           /\ \/ SourceObserveControlEOF
              \/ SourceFatalAbort
           /\ pc' = pc + 1

    [] ev.op = "SourceOutcome" ->
         IF doneSent /\ ~ctrlSrcClosed THEN
           DrainForTrace /\ UNCHANGED pc
         ELSE IF ctrlDstClosed /\ ~doneSent /\ ~srcFatal THEN
           SourceObserveControlEOF /\ UNCHANGED pc
         ELSE IF ~ev.ok /\ ~srcFatal /\ ~srcCollectedErr /\ ~doneRecv THEN
           SourceFatalAbort /\ UNCHANGED pc
         ELSE
           /\ SourceFinish
           /\ srcOutcome' = IF ev.ok THEN "ok" ELSE "err"
           /\ pc' = pc + 1

    [] ev.op = "DestOutcome" ->
         /\ ("recoverable_files" \in DOMAIN ev =>
               /\ ~ev.ok /\ ~FailEarly
               /\ ev.recoverable_files \subseteq
                    {e \in Files : FileKind[e] = "file" /\ dstFileOutcome[e] = "recoverable_err"})
         /\ IF ctrlSrcClosed /\ ~doneSent /\ ~dstFatal THEN
              DestObserveControlEOF /\ UNCHANGED pc
            ELSE IF ~ev.ok /\ ~dstFatal /\ ~dstCollectedErr /\ ~doneSent THEN
              DestTransportAbort /\ UNCHANGED pc
            ELSE
              /\ DestFinish
              /\ dstOutcome' = IF ev.ok THEN "ok" ELSE "err"
              /\ pc' = pc + 1

    [] OTHER -> FALSE

StepEvent(ev) ==
  CASE ev.op = "DestRecvDryRunDeleteBegin" ->
         /\ DryRun /\ DeleteEnabled /\ ~discoveryRecv /\ ~dstFatal /\ ~doneSent
         /\ dryRunReadyRecv
         /\ IF ev.is_root THEN
              /\ ~dryRunDeleteRootSeen /\ Len(dryRunDeleteStack) = 0
              /\ dryRunDeleteRootSeen' = TRUE
              /\ dryRunDeleteStack' = <<ev.dir>>
            ELSE
              /\ Len(dryRunDeleteStack) > 0
              /\ dryRunDeleteStack' = Append(dryRunDeleteStack, ev.dir)
              /\ UNCHANGED dryRunDeleteRootSeen
         /\ UNCHANGED vars /\ pc' = pc + 1
    [] ev.op = "DestRecvDryRunDeleteKeepNames" ->
         /\ DryRun /\ DeleteEnabled /\ ~discoveryRecv /\ ~dstFatal /\ ~doneSent
         /\ Len(dryRunDeleteStack) > 0
         /\ dryRunDeleteStack[Len(dryRunDeleteStack)] = ev.dir
         /\ ObserveEvent
    [] ev.op = "DestRecvDryRunDeleteEnd" ->
         /\ DryRun /\ DeleteEnabled /\ ~discoveryRecv /\ ~dstFatal /\ ~doneSent
         /\ Len(dryRunDeleteStack) > 0
         /\ dryRunDeleteStack[Len(dryRunDeleteStack)] = ev.dir
         /\ dryRunDeleteStack' = SubSeq(dryRunDeleteStack, 1, Len(dryRunDeleteStack) - 1)
         /\ UNCHANGED dryRunDeleteRootSeen
         /\ IF ~ev.delete_authorized /\ ~FailEarly THEN
              /\ srcCollectedErr' = TRUE
              /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                             discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                             ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                             srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                             srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                             dstDirState, dstDirManifest, dstManifestOpen, dstDirReply,
                             dstDirEndRecv, dstDirExpected, dstDirCompleted,
                             dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                             dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                             dstReservedRoot, dstCollectedErr, srcFatal, dstFatal,
                             srcOutcome, dstOutcome>>
            ELSE UNCHANGED vars
         /\ pc' = pc + 1
    [] OTHER ->
         /\ StepTransferEvent(ev)
         /\ UNCHANGED dryRunDeleteVars

(* Destination control handles a symlink inline. Wire observation can still
   see an independently driven Ready or a fatal EOF before its local result.
   A later source control frame, containing-directory Release, or Done proves
   settlement, unless an explicit local result is itself the next event. *)
NeedsSymlinkBefore(e, ev) ==
  CASE ev.op = "DestProcessLeaf" ->
         ev.file # e /\ (FileKind[ev.file] = "symlink" \/ ev.outcome \in {"skipped", "unchanged"})
    [] ev.op = "DestSendRelease" -> FileParent[e] # "NONE" /\ IsAncestor(ev.dir, FileParent[e])
    [] OTHER -> ev.op \in {"DestRecvBegin", "DestRecvExtraKeep", "DestRecvEnd", "DestRecvSymlink", "DestRecvContentHashRequest", "DestRecvDiscoveryComplete", "DestSendDone"}

ReplayStep(ev) ==
  LET pending == {e \in SymlinksThrough(pc) : dstFileOutcome[e] = "none" /\ NeedsSymlinkBefore(e, ev)}
  IN IF pending = {} THEN StepEvent(ev)
     ELSE LET e == CHOOSE x \in pending : TRUE
              p == FileParent[e]
          IN /\ e \notin ClassifiedLeaves
             /\ IF p # "NONE" /\ dstDirState[p] = "preparing" THEN ResolveSymlinkParent(p)
                ELSE SettleWireLeaf(e, "symlink_ok")
             /\ UNCHANGED <<pc, dryRunDeleteVars>>

TraceNext ==
  \/ (pc < Len(Trace) /\ ReplayStep(Trace[pc + 1]))
  \/ (pc = Len(Trace) /\ BothTerminated /\ UNCHANGED traceVars)

TraceAccepted == pc = Len(Trace) => BothTerminated

(* A disconnect before the request or after its reply is a different workload. *)
UnansweredRootHashAtShutdown ==
  pc = Len(Trace) =>
    /\ srcOutcome = "err" /\ dstOutcome = "err"
    /\ \E e \in Files : FileParent[e] = "NONE" /\ fileHashState[e] = "requested"

=============================================================================
