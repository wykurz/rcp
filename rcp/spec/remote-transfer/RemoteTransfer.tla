---------------------------- MODULE RemoteTransfer ---------------------------
(*
 * Formal TLA+ specification of the rcp Source <-> Destination transfer,
 * directory-lifetime admission, completion, and fatal teardown protocol,
 * corresponding to docs/remote_protocol.md (§2.2, §2.3, §3, §4, §5, §6.1,
 * §7.3, §7.6, §7.8) and implemented by rcp/src/source/discovery.rs,
 * rcp/src/source/discovery/resources.rs, rcp/src/destination.rs,
 * rcp/src/destination/resources.rs, and rcp/src/directory_tracker.rs.
 *
 * Models:
 *   - Negotiated DirectoryLimits { normal, reserve } and split-credit lifetime
 *     accounting across both endpoints (Ready/Skipped do NOT release lifetime
 *     credit; source reuses credit after DirectoryEnd, local descriptor
 *     release, and DirectoryReleased; destination retires a lifetime only
 *     after both DirectoryEnd and flushed DirectoryReleased)
 *   - Single pipelined reserve lane exclusivity (no Normal directory under an
 *     active reserved subtree; unended reserve scans follow one depth-first
 *     chain while ended siblings may still hold credits)
 *   - Secured parent creation permits child preparation independently of Ready.
 *     Manifest chunks stay contiguous before Ready. A directory claims
 *     finalization after Ready, End and exact child settlement. Only a commit
 *     settles its parent; a failed or cancelled finalizer latches teardown.
 *   - File/symlink/skip/unchanged outcomes, recoverable errors vs --fail-early,
 *     --ignore-existing non-error directory skips, and fatal short-data /
 *     transport teardown closing control without DestinationDone
 *   - Source regular-file queue admission and local job results, independent
 *     of destination settlement. After Done, normal shutdown waits for every
 *     admitted job. A late payload sender failure still tears down the source.
 *   - Dry-run preview mode (DryRunReady -> DiscoveryComplete(FALSE) -> Done)
 *)
EXTENDS DirectoryLifecycle, FileOutcomes, FiniteSets, Naturals, Sequences

CONSTANTS
  Dirs,           \* Finite set of directory identifiers (empty for dry-run / root leaf)
  RootDir,        \* Root directory ID in Dirs, or "NONE" when DryRun / root is leaf
  Parent,         \* Function [d \in Dirs \ {RootDir} |-> p \in Dirs]
  Files,          \* Finite set of leaf entry identifiers (files and symlinks)
  FileParent,     \* Function [e \in Files |-> d \in Dirs \cup {"NONE"}]
  FileKind,       \* Function [e \in Files |-> "file" | "symlink"]
  NormalLimit,    \* Negotiated normal directory lifetime capacity (>= 2)
  ReserveLimit,   \* Negotiated reserved directory lifetime capacity (>= 1)
  DryRun,         \* BOOLEAN: TRUE for --dry-run preview protocol
  FailEarly,      \* BOOLEAN: TRUE for --fail-early, FALSE for collect-errors
  AllowManifests,     \* BOOLEAN: whether reused-directory manifests & manifest FileUnchanged are active
  AllowContentHash,   \* BOOLEAN: whether --overwrite-compare=...content... hashing is active
  RejectableDirs,     \* SUBSET Dirs: directories allowed to fail creation directly (descendants always cascade)
  StrictReserveEntry  \* BOOLEAN: TRUE in MC (mirrors source biased select); FALSE in trace validation (handles race after normal release)

VARIABLES
  \* Control stream lifecycle
  limitsSent,          \* BOOLEAN: Destination sent DirectoryLimits
  limitsRecv,          \* BOOLEAN: Source received DirectoryLimits
  dryRunReadySent,     \* BOOLEAN: Source sent DryRunReady (DryRun only)
  dryRunReadyRecv,     \* BOOLEAN: Destination received DryRunReady
  discoverySent,       \* BOOLEAN: Source sent DiscoveryComplete
  discoveryRecv,       \* BOOLEAN: Destination received DiscoveryComplete
  hasRootItem,         \* BOOLEAN: payload of DiscoveryComplete
  doneSent,            \* BOOLEAN: Destination sent DestinationDone
  doneRecv,            \* BOOLEAN: Source received DestinationDone
  ctrlSrcClosed,       \* BOOLEAN: Source closed control send side
  ctrlDstClosed,       \* BOOLEAN: Destination closed control send side

  \* Source-side directory & leaf state
  srcDirState,         \* [Dirs -> "unseen" | "scanning" | "ended" | "depth_skipped"]
  srcDirClass,         \* [Dirs -> "none" | "Normal" | "Reserve"]
  srcDirEndCount,      \* [Dirs -> Nat] (admitted direct-child count recorded at DirectoryEnd)
  srcDirCreditHeld,    \* [Dirs -> BOOLEAN]
  srcDirReadySeen,     \* [Dirs -> BOOLEAN]
  srcDirSkippedSeen,   \* [Dirs -> BOOLEAN]
  srcDirReleaseRecv,   \* [Dirs -> BOOLEAN]
  srcJobs,             \* regular-file jobs from queue admission through local return or cancellation
  srcFileState,        \* [Files -> "unseen" | "sent_file" | "sent_symlink" | "sent_skipped" | "sent_unchanged"]
  fileHashState,       \* [Files -> "none" | "requested" | "responded"] for ContentHashRequest/Response

  \* Destination-side directory tracker state
  dstDirState,         \* absent, preparing (admitted), secured, announced, finalizing, abandoned, finalized or rejected
  dstDirManifest,      \* [Dirs -> BOOLEAN]
  dstManifestOpen,     \* Dirs \cup {"NONE"}: directory currently holding control_send for manifest+Ready burst
  dstDirReply,         \* [Dirs -> "none" | "ready" | "skipped"]
  dstDirEndRecv,       \* [Dirs -> BOOLEAN]
  dstDirExpected,      \* [Dirs -> Nat]
  dstDirCompleted,     \* [Dirs -> Nat]
  dstDirSettledParent, \* [Dirs -> BOOLEAN]
  dstFileOutcome,      \* [Files -> "none" | "ok" | "recoverable_err" | "skipped" | "unchanged" | "symlink_ok" | "short_data"]
  dstRootTerminal,     \* BOOLEAN

  \* Destination DirectoryLifetimes accounting (rcp/src/destination/resources.rs)
  dstLifeActive,       \* SUBSET Dirs
  dstLifeClass,        \* [Dirs -> "none" | "Normal" | "Reserve"]
  dstLifeEnded,        \* [Dirs -> BOOLEAN]
  dstLifeReleased,     \* [Dirs -> BOOLEAN]
  dstReservedRoot,     \* Dirs \cup {"NONE"}

  \* Endpoint error & termination state
  srcCollectedErr,     \* BOOLEAN
  dstCollectedErr,     \* BOOLEAN
  srcFatal,            \* BOOLEAN
  dstFatal,            \* BOOLEAN
  srcOutcome,          \* "running" | "ok" | "err"
  dstOutcome           \* "running" | "ok" | "err"

sourceLeaves == <<srcFileState, srcJobs, fileHashState>>

(* State preserved when a source job is admitted, returns, or triggers
   shutdown. Its slot and the source endpoint's status can change together. *)
protocolVars == <<
  limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
  discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
  ctrlDstClosed,
  srcDirState, srcDirClass, srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
  srcDirSkippedSeen, srcDirReleaseRecv, srcFileState, fileHashState,
  dstDirState, dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
  dstDirExpected, dstDirCompleted, dstDirSettledParent,
  dstFileOutcome, dstRootTerminal,
  dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased, dstReservedRoot,
  srcCollectedErr, dstCollectedErr, dstFatal, dstOutcome
>>

vars == <<protocolVars, srcJobs, srcFatal, ctrlSrcClosed, srcOutcome>>

-----------------------------------------------------------------------------
\* Tree and accounting helpers

RECURSIVE IsAncestor(_, _)
IsAncestor(a, d) ==
  IF a = d THEN TRUE
  ELSE IF d = RootDir \/ d \notin DOMAIN Parent THEN FALSE
  ELSE IsAncestor(a, Parent[d])

RECURSIVE ReserveDepth(_)
ReserveDepth(d) ==
  IF d = RootDir \/ d \notin DOMAIN Parent THEN 0
  ELSE IF srcDirClass[Parent[d]] = "Reserve" THEN 1 + ReserveDepth(Parent[d])
  ELSE 0

ChildDirs(d) == { c \in Dirs : c # RootDir /\ Parent[c] = d }
ChildFiles(d) == { e \in Files : FileParent[e] = d }
ChildSymlinks(d) == { e \in ChildFiles(d) : FileKind[e] = "symlink" }
ChildRegFiles(d) == { e \in ChildFiles(d) : FileKind[e] = "file" }

SrcNormalHeld == Cardinality({ d \in Dirs : srcDirCreditHeld[d] /\ srcDirClass[d] = "Normal" })
SrcReserveHeld == Cardinality({ d \in Dirs : srcDirCreditHeld[d] /\ srcDirClass[d] = "Reserve" })

DstNormalCount == Cardinality({ d \in dstLifeActive : dstLifeClass[d] = "Normal" })
DstReserveCount == Cardinality({ d \in dstLifeActive : dstLifeClass[d] = "Reserve" })

(* A scan and a lifetime end at different times. End releases the inline
   caller to visit the next sibling while the ended directory may retain
   descriptors and credit. Only the deepest unended scan can descend or end. *)
SrcReserveScans == {d \in Dirs : srcDirClass[d] = "Reserve" /\ srcDirState[d] = "scanning"}
DstReserveScans == {d \in dstLifeActive : dstLifeClass[d] = "Reserve" /\ ~dstLifeEnded[d]}

MayDescend(scans, d) == \A a \in scans : IsAncestor(a, d)
MayEndScan(scans, d) == \A a \in scans : IsAncestor(d, a) => a = d

ScanChain(scans, classes) ==
  /\ \A a, b \in scans : IsAncestor(a, b) \/ IsAncestor(b, a)
  /\ \A d \in scans :
       d # RootDir /\ classes[Parent[d]] = "Reserve" => Parent[d] \in scans

AdmittedLeaves(d) == {e \in ChildFiles(d) : srcFileState[e] # "unseen" \/ srcJobs[e] # "none"}

(* Direct children admitted when d seals discovery:
   - If d is not known skipped: every child directory (including any
     depth_skipped child settled by FileSkipped) and every child leaf counts.
   - If d is already known skipped: only already-admitted children count,
     including queued jobs that will return on rejection without a leaf. *)
SrcSealedCount(d) ==
  IF srcDirSkippedSeen[d]
  THEN Cardinality({ c \in ChildDirs(d) : srcDirState[c] \in {"scanning", "ended", "depth_skipped"} })
       + Cardinality(AdmittedLeaves(d))
  ELSE Cardinality(ChildDirs(d)) + Cardinality(ChildFiles(d))

SrcStructuralChildrenDispatched(d) ==
  /\ \A c \in ChildDirs(d) :
       (srcDirClass[d] = "Reserve" => srcDirState[c] # "unseen")
  /\ \A e \in ChildSymlinks(d) : srcFileState[e] # "unseen"

SrcNoPendingRegFilesIn(d) ==
  \A e \in ChildRegFiles(d) : srcFileState[e] # "unseen"

ActiveSourceJobs == {e \in Files : srcJobs[e] = "active"}

(* A scan submits each regular file before End, unless it handled the file
   inline (e.g. an already-known unchanged entry) or observed rejection. *)
FilesSubmitted(d) ==
  \A e \in ChildRegFiles(d) : srcJobs[e] # "none" \/ srcFileState[e] # "unseen"

RetireActive(active, ended, released, d) ==
  IF ended[d] /\ released[d] THEN active \ {d} ELSE active

NextReservedRoot(newActive, classes, curRoot) ==
  IF Cardinality({ x \in newActive : classes[x] = "Reserve" }) = 0
  THEN "NONE"
  ELSE curRoot

RegularFilesSettled ==
  \A e \in Files : srcFileState[e] = "sent_file" => dstFileOutcome[e] \in RegularFileOutcomes

CanSettleIn(d) ==
  CanRecordChild(dstDirState[d], dstDirEndRecv[d], dstDirCompleted[d], dstDirExpected[d])

ReadyForDestinationDone ==
  /\ ~dstFatal
  /\ ~doneSent
  /\ ~ctrlDstClosed
  /\ dstManifestOpen = "NONE"
  /\ discoveryRecv
  /\ dstRootTerminal
  /\ RegularFilesSettled
  /\ \A e \in Files : fileHashState[e] # "requested"
  /\ IF DryRun THEN dryRunReadyRecv ELSE TRUE
  /\ \A d \in Dirs :
       dstDirState[d] # "absent" =>
         /\ dstDirState[d] \in {"finalized", "rejected"}
         /\ dstDirReply[d] \in {"ready", "skipped"}
         /\ dstDirEndRecv[d]
         /\ dstLifeReleased[d]
  /\ dstLifeActive = {}

BothTerminated ==
  /\ srcOutcome \in {"ok", "err"}
  /\ dstOutcome \in {"ok", "err"}

-----------------------------------------------------------------------------
\* Initial state

Init ==
  /\ limitsSent = FALSE
  /\ limitsRecv = FALSE
  /\ dryRunReadySent = FALSE
  /\ dryRunReadyRecv = FALSE
  /\ discoverySent = FALSE
  /\ discoveryRecv = FALSE
  /\ hasRootItem = FALSE
  /\ doneSent = FALSE
  /\ doneRecv = FALSE
  /\ ctrlSrcClosed = FALSE
  /\ ctrlDstClosed = FALSE
  /\ srcDirState = [d \in Dirs |-> "unseen"]
  /\ srcDirClass = [d \in Dirs |-> "none"]
  /\ srcDirEndCount = [d \in Dirs |-> 0]
  /\ srcDirCreditHeld = [d \in Dirs |-> FALSE]
  /\ srcDirReadySeen = [d \in Dirs |-> FALSE]
  /\ srcDirSkippedSeen = [d \in Dirs |-> FALSE]
  /\ srcDirReleaseRecv = [d \in Dirs |-> FALSE]
  /\ srcFileState = [e \in Files |-> "unseen"]
  /\ srcJobs = [e \in Files |-> "none"]
  /\ fileHashState = [e \in Files |-> "none"]
  /\ dstDirState = [d \in Dirs |-> "absent"]
  /\ dstDirManifest = [d \in Dirs |-> FALSE]
  /\ dstManifestOpen = "NONE"
  /\ dstDirReply = [d \in Dirs |-> "none"]
  /\ dstDirEndRecv = [d \in Dirs |-> FALSE]
  /\ dstDirExpected = [d \in Dirs |-> 0]
  /\ dstDirCompleted = [d \in Dirs |-> 0]
  /\ dstDirSettledParent = [d \in Dirs |-> FALSE]
  /\ dstFileOutcome = [e \in Files |-> "none"]
  /\ dstRootTerminal = FALSE
  /\ dstLifeActive = {}
  /\ dstLifeClass = [d \in Dirs |-> "none"]
  /\ dstLifeEnded = [d \in Dirs |-> FALSE]
  /\ dstLifeReleased = [d \in Dirs |-> FALSE]
  /\ dstReservedRoot = "NONE"
  /\ srcCollectedErr = FALSE
  /\ dstCollectedErr = FALSE
  /\ srcFatal = FALSE
  /\ dstFatal = FALSE
  /\ srcOutcome = "running"
  /\ dstOutcome = "running"

-----------------------------------------------------------------------------
\* Phase 1: Session startup headers (DirectoryLimits vs DryRunReady)

DestSendLimits ==
  /\ ~DryRun
  /\ ~limitsSent
  /\ ~dstFatal
  /\ dstManifestOpen = "NONE"
  /\ limitsSent' = TRUE
  /\ UNCHANGED <<limitsRecv, dryRunReadySent, dryRunReadyRecv, discoverySent,
                 discoveryRecv, hasRootItem, doneSent, doneRecv, ctrlSrcClosed,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

SourceRecvLimits ==
  /\ ~DryRun
  /\ limitsSent
  /\ ~limitsRecv
  /\ ~srcFatal
  /\ limitsRecv' = TRUE
  /\ UNCHANGED <<limitsSent, dryRunReadySent, dryRunReadyRecv, discoverySent,
                 discoveryRecv, hasRootItem, doneSent, doneRecv, ctrlSrcClosed,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

SourceSendDryRunReady ==
  /\ DryRun
  /\ ~dryRunReadySent
  /\ ~srcFatal
  /\ dryRunReadySent' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadyRecv, discoverySent,
                 discoveryRecv, hasRootItem, doneSent, doneRecv, ctrlSrcClosed,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

DestRecvDryRunReady ==
  /\ DryRun
  /\ dryRunReadySent
  /\ ~dryRunReadyRecv
  /\ ~dstFatal
  /\ dryRunReadyRecv' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, discoverySent,
                 discoveryRecv, hasRootItem, doneSent, doneRecv, ctrlSrcClosed,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

-----------------------------------------------------------------------------
\* Phase 2: Source discovery & split-credit directory lifetime admission

SourceBeginDir(d, class) ==
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~discoverySent
  /\ srcDirState[d] = "unseen"
  /\ (d = RootDir => class = "Normal")
  /\ (d # RootDir =>
        /\ srcDirState[Parent[d]] \in {"scanning", "ended"}
        /\ ~srcDirSkippedSeen[Parent[d]])
  /\ IF class = "Normal"
     THEN /\ SrcNormalHeld < NormalLimit
          /\ (d # RootDir => srcDirClass[Parent[d]] # "Reserve")
     ELSE /\ class = "Reserve"
          /\ SrcReserveHeld < ReserveLimit
          /\ MayDescend(SrcReserveScans, d)
          /\ IF d # RootDir /\ srcDirClass[Parent[d]] = "Reserve"
             THEN Parent[d] \in SrcReserveScans
             ELSE SrcReserveHeld = 0 /\ (StrictReserveEntry => SrcNormalHeld = NormalLimit)
  /\ srcDirState' = [srcDirState EXCEPT ![d] = "scanning"]
  /\ srcDirClass' = [srcDirClass EXCEPT ![d] = class]
  /\ srcDirCreditHeld' = [srcDirCreditHeld EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirEndCount, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirManifest, dstManifestOpen, dstDirReply,
                 dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 dstFatal, srcOutcome, dstOutcome>>

(* Reserved-depth exhaustion (§7.8, source/discovery/resources.rs):
   a continuation with ReserveLimit unended reserved ancestors cannot wait for
   those ancestors without deadlocking. Under collect-errors it records an error
   and sends FileSkipped to settle the parent count; under --fail-early it aborts. *)
SourceReservedDepthExhausted(d) ==
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~discoverySent
  /\ srcDirState[d] = "unseen"
  /\ d # RootDir
  /\ srcDirState[Parent[d]] = "scanning"
  /\ ~srcDirSkippedSeen[Parent[d]]
  /\ srcDirClass[Parent[d]] = "Reserve"
  /\ MayDescend(SrcReserveScans, d)
  /\ ReserveDepth(d) >= ReserveLimit
  /\ IF FailEarly
     THEN /\ srcFatal' = TRUE
          /\ ctrlSrcClosed' = TRUE
          /\ UNCHANGED <<srcDirState, srcCollectedErr>>
     ELSE /\ srcDirState' = [srcDirState EXCEPT ![d] = "depth_skipped"]
          /\ srcCollectedErr' = TRUE
          /\ UNCHANGED <<srcFatal, ctrlSrcClosed>>
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlDstClosed, srcDirClass, srcDirEndCount, srcDirCreditHeld,
                 srcDirReadySeen, srcDirSkippedSeen, srcDirReleaseRecv,
                 sourceLeaves, dstDirState, dstDirManifest, dstManifestOpen,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, dstCollectedErr, dstFatal, srcOutcome,
                 dstOutcome>>

SourceEndDirCount(d, count) ==
  /\ ~DryRun
  /\ ~srcFatal
  /\ ~discoverySent
  /\ srcDirState[d] = "scanning"
  /\ (srcDirSkippedSeen[d] \/ FilesSubmitted(d))
  /\ Cardinality(AdmittedLeaves(d)) <= count
  /\ (srcDirClass[d] = "Reserve" => MayEndScan(SrcReserveScans, d))
  /\ srcDirState' = [srcDirState EXCEPT ![d] = "ended"]
  /\ srcDirEndCount' = [srcDirEndCount EXCEPT ![d] = count]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirClass, srcDirCreditHeld,
                 srcDirReadySeen, srcDirSkippedSeen, srcDirReleaseRecv,
                 sourceLeaves, dstDirState, dstDirManifest, dstManifestOpen,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 dstFatal, srcOutcome, dstOutcome>>

(* Source seals discovery for d with DirectoryEnd(d, entry_count).
   Note: regular file transfers in d may still be waiting for DirectoryReady(d)
   and can arrive after DirectoryEnd(d) and even after DiscoveryComplete. *)
SourceEndDir(d) ==
  /\ \/ srcDirSkippedSeen[d]
     \/ SrcStructuralChildrenDispatched(d)
  /\ SourceEndDirCount(d, SrcSealedCount(d))

ReturnEndedCredit(d) ==
  /\ srcDirCreditHeld[d]
  /\ srcDirState[d] = "ended"
  /\ dstDirEndRecv[d]
  /\ srcDirCreditHeld' = [srcDirCreditHeld EXCEPT ![d] = FALSE]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

(* The wire model may infer the final local descriptor drop after dispatch
   or skip. The observed ownership model supplies the actual drop and can
   follow the permit through the worker drain after DestinationDone. *)
SourceReleaseCredit(d) ==
  /\ ~srcFatal /\ ~doneRecv /\ srcOutcome = "running"
  /\ srcDirReleaseRecv[d]
  /\ (srcDirSkippedSeen[d] \/ SrcNoPendingRegFilesIn(d))
  /\ ReturnEndedCredit(d)

SourceSendSymlink(e) ==
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~discoverySent
  /\ FileKind[e] = "symlink"
  /\ srcFileState[e] = "unseen"
  /\ (FileParent[e] # "NONE" =>
        srcDirState[FileParent[e]] = "scanning" /\ ~srcDirSkippedSeen[FileParent[e]])
  /\ srcFileState' = [srcFileState EXCEPT ![e] = "sent_symlink"]
  /\ UNCHANGED <<srcJobs, fileHashState>>
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, dstDirState,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* submit_file publishes a queued job before discovery can seal. The active
   interval includes waiting for Ready, a stream and the local sender result.
   A counted submission waiting for a permit can publish after its parent
   observes rejection; that job will wake and return without a wire leaf. *)
SourceJobAdmit(e) ==
  /\ ~DryRun /\ limitsRecv /\ ~srcFatal /\ ~discoverySent
  /\ FileKind[e] = "file" /\ srcFileState[e] = "unseen" /\ srcJobs[e] = "none"
  /\ (FileParent[e] # "NONE" => srcDirState[FileParent[e]] = "scanning")
  /\ srcJobs' = [srcJobs EXCEPT ![e] = "active"]
  /\ UNCHANGED <<protocolVars, srcFatal, ctrlSrcClosed, srcOutcome>>

(* On-demand content comparison (§7.9): source requests a BLAKE3 check for an
   active regular-file job after its parent is ready (or directly for a root
   file) and waits for the destination's ContentHashResponse before sending
   File, FileUnchanged, or FileSkipped. *)
SourceSendContentHashRequest(e) ==
  /\ AllowContentHash
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ FileKind[e] = "file"
  /\ srcJobs[e] = "active"
  /\ srcFileState[e] = "unseen"
  /\ fileHashState[e] = "none"
  /\ IF FileParent[e] = "NONE"
     THEN TRUE
     ELSE /\ srcDirState[FileParent[e]] \in {"scanning", "ended"}
          /\ srcDirReadySeen[FileParent[e]]
          /\ ~srcDirSkippedSeen[FileParent[e]]
  /\ fileHashState' = [fileHashState EXCEPT ![e] = "requested"]
  /\ UNCHANGED <<srcFileState, srcJobs>>
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, dstDirState,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* Destination answers a pending ContentHashRequest outside any manifest burst
   and before DestinationDone, while any non-root parent remains held. *)
DestSendContentHashResponse(e) ==
  /\ ~DryRun
  /\ ~dstFatal
  /\ ~doneSent
  /\ ~ctrlDstClosed
  /\ dstManifestOpen = "NONE"
  /\ fileHashState[e] = "requested"
  /\ IF FileParent[e] = "NONE"
     THEN ~dstRootTerminal
     ELSE dstDirState[FileParent[e]] = "announced"
  /\ fileHashState' = [fileHashState EXCEPT ![e] = "responded"]
  /\ UNCHANGED <<srcFileState, srcJobs>>
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, dstDirState,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* File transfers wait for their parent's DirectoryReady; they may run while
   the parent is scanning, after DirectoryEnd, or after DiscoveryComplete. *)
SourceSendFile(e) ==
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ FileKind[e] = "file"
  /\ srcJobs[e] = "active"
  /\ srcFileState[e] = "unseen"
  /\ fileHashState[e] \in {"none", "responded"}
  /\ IF FileParent[e] = "NONE"
     THEN TRUE
     ELSE /\ srcDirState[FileParent[e]] \in {"scanning", "ended"}
          /\ srcDirReadySeen[FileParent[e]]
          /\ ~srcDirSkippedSeen[FileParent[e]]
  /\ srcFileState' = [srcFileState EXCEPT ![e] = "sent_file"]
  /\ UNCHANGED <<srcJobs, fileHashState>>
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, dstDirState,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

SourceSendFileUnchanged(e) ==
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ FileKind[e] = "file"
  /\ srcFileState[e] = "unseen"
  /\ fileHashState[e] \in {"none", "responded"}
  /\ IF FileParent[e] = "NONE"
     THEN AllowContentHash /\ fileHashState[e] = "responded"
     ELSE /\ srcDirState[FileParent[e]] \in {"scanning", "ended"}
          /\ srcDirReadySeen[FileParent[e]]
          /\ ( (AllowManifests /\ dstDirManifest[FileParent[e]])
               \/ (AllowContentHash /\ fileHashState[e] = "responded") )
          /\ ~srcDirSkippedSeen[FileParent[e]]
  /\ srcFileState' = [srcFileState EXCEPT ![e] = "sent_unchanged"]
  /\ UNCHANGED <<srcJobs, fileHashState>>
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, dstDirState,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

SourceSendFileSkipped(e) ==
  /\ ~DryRun
  /\ limitsRecv
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ ~FailEarly
  /\ FileKind[e] = "file"
  /\ FileParent[e] # "NONE"
  /\ srcFileState[e] = "unseen"
  /\ fileHashState[e] \in {"none", "responded"}
  /\ srcDirState[FileParent[e]] \in {"scanning", "ended"}
  /\ (srcJobs[e] = "active" => srcDirReadySeen[FileParent[e]])
  /\ ~srcDirSkippedSeen[FileParent[e]]
  /\ srcFileState' = [srcFileState EXCEPT ![e] = "sent_skipped"]
  /\ UNCHANGED <<srcJobs, fileHashState>>
  /\ srcCollectedErr' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, dstDirState,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

SourceSendDiscoveryComplete ==
  /\ ~srcFatal
  /\ ~discoverySent
  /\ IF DryRun
     THEN dryRunReadySent
     ELSE /\ limitsRecv
          /\ IF RootDir # "NONE"
             THEN /\ srcDirState[RootDir] = "ended"
                  /\ \A d \in Dirs : srcDirState[d] # "scanning"
                  /\ \A d \in Dirs :
                       (d # RootDir /\ srcDirState[Parent[d]] = "ended"
                        /\ ~srcDirSkippedSeen[Parent[d]] /\ srcDirClass[Parent[d]] = "Normal")
                       => srcDirState[d] # "unseen"
             ELSE \A e \in Files :
                    IF FileKind[e] = "symlink" THEN srcFileState[e] = "sent_symlink"
                    ELSE srcJobs[e] # "none"
  /\ discoverySent' = TRUE
  /\ hasRootItem' = IF DryRun THEN FALSE ELSE (RootDir # "NONE" \/ Files # {})
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoveryRecv, doneSent, doneRecv, ctrlSrcClosed, ctrlDstClosed,
                 srcDirState, srcDirClass, srcDirEndCount, srcDirCreditHeld,
                 srcDirReadySeen, srcDirSkippedSeen, srcDirReleaseRecv,
                 sourceLeaves, dstDirState, dstDirManifest, dstManifestOpen,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 dstFatal, srcOutcome, dstOutcome>>

-----------------------------------------------------------------------------
\* Phase 3: Destination control & data handling, DirectoryLifetimes, completion

DestRecvBegin(d) ==
  /\ ~DryRun
  /\ limitsSent
  /\ ~dstFatal
  /\ ~discoveryRecv
  /\ srcDirState[d] \in {"scanning", "ended"}
  /\ dstDirState[d] = "absent"
  /\ (d # RootDir => IsPending(dstDirState[Parent[d]]) \/ dstDirState[Parent[d]] = "rejected")
  /\ d \notin dstLifeActive
  /\ LET cls == srcDirClass[d] IN
     /\ IF cls = "Normal"
        THEN /\ DstNormalCount < NormalLimit
             /\ (dstReservedRoot # "NONE" => ~IsAncestor(dstReservedRoot, d))
        ELSE /\ cls = "Reserve"
             /\ DstReserveCount < ReserveLimit
             /\ MayDescend(DstReserveScans, d)
             /\ IF d # RootDir /\ dstLifeClass[Parent[d]] = "Reserve"
                THEN Parent[d] \in DstReserveScans
                ELSE DstReserveCount = 0
     /\ dstDirState' = [dstDirState EXCEPT ![d] = "preparing"]
     /\ dstLifeActive' = dstLifeActive \cup {d}
     /\ dstLifeClass' = [dstLifeClass EXCEPT ![d] = cls]
     /\ dstReservedRoot' =
          IF cls = "Reserve" /\ DstReserveCount = 0 THEN d ELSE dstReservedRoot
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeEnded, dstLifeReleased,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* An admitted job can wait in "preparing" across End or DiscoveryComplete.
   Its filesystem preparation and publication of the secured descriptor run
   only after its parent has published. Publication is irrevocable. *)
DestPublishSecured(d) ==
  /\ ~dstFatal
  /\ dstDirState[d] = "preparing"
  /\ (d # RootDir => CanPrepareChild(dstDirState[Parent[d]]))
  /\ dstDirState' = [dstDirState EXCEPT ![d] = "secured"]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* The send lock keeps a reused directory's manifest contiguous with Ready.
   The parent may be secured and still waiting to send its own Ready. *)
DestSendManifestChunk(d) ==
  /\ AllowManifests
  /\ ~dstFatal
  /\ dstManifestOpen \in {"NONE", d}
  /\ dstDirState[d] = "secured"
  /\ dstDirReply[d] = "none"
  /\ ~dstDirManifest[d]
  /\ dstDirManifest' = [dstDirManifest EXCEPT ![d] = TRUE]
  /\ dstManifestOpen' = d
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

DestSendReady(d) ==
  /\ ~dstFatal
  /\ dstManifestOpen \in {"NONE", d}
  /\ dstDirState[d] = "secured"
  /\ dstDirReply[d] = "none"
  /\ dstDirState' = [dstDirState EXCEPT ![d] = "announced"]
  /\ dstDirReply' = [dstDirReply EXCEPT ![d] = "ready"]
  /\ dstManifestOpen' = "NONE"
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirManifest, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 dstFatal, srcOutcome, dstOutcome>>

(* Reject a directory on destination creation failure (isErr = TRUE, requires
   ~FailEarly) or --ignore-existing non-directory skip (isErr = FALSE), or
   cascade from an already-rejected parent. An admitted child waits for a
   creation decision even when its own filesystem preparation will fail. *)
DestRejectDir(d, isErr) ==
  /\ ~dstFatal
  /\ (isErr => ~FailEarly)
  /\ dstDirState[d] = "preparing"
  /\ dstDirReply[d] = "none"
  /\ ~dstDirManifest[d]
  /\ (d # RootDir => CanPrepareChild(dstDirState[Parent[d]]) \/ dstDirState[Parent[d]] = "rejected")
  /\ (d \in RejectableDirs \/ (d # RootDir /\ dstDirState[Parent[d]] = "rejected"))
  /\ dstDirState' = [dstDirState EXCEPT ![d] = "rejected"]
  /\ IF d = RootDir
     THEN /\ dstRootTerminal' = TRUE
          /\ UNCHANGED <<dstDirCompleted, dstDirSettledParent>>
     ELSE IF dstDirState[Parent[d]] # "rejected"
          THEN /\ ~dstDirSettledParent[d]
               /\ CanSettleIn(Parent[d])
               /\ dstDirCompleted' = [dstDirCompleted EXCEPT ![Parent[d]] = @ + 1]
               /\ dstDirSettledParent' = [dstDirSettledParent EXCEPT ![d] = TRUE]
               /\ UNCHANGED dstRootTerminal
          ELSE UNCHANGED <<dstDirCompleted, dstDirSettledParent, dstRootTerminal>>
  /\ dstCollectedErr' = IF isErr THEN TRUE ELSE dstCollectedErr
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstFileOutcome, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

DestSendSkipped(d) ==
  /\ ~dstFatal
  /\ dstManifestOpen = "NONE"
  /\ dstDirState[d] = "rejected"
  /\ dstDirReply[d] = "none"
  /\ dstDirReply' = [dstDirReply EXCEPT ![d] = "skipped"]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirManifest, dstManifestOpen, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* Destination receives SourceMessage::FileSkipped settling a child directory
   that source could not admit due to ReservedDepthExhausted. *)
DestRecvDepthSkipped(d) ==
  /\ ~dstFatal
  /\ ~discoveryRecv
  /\ d # RootDir
  /\ srcDirState[d] = "depth_skipped"
  /\ dstDirState[d] = "absent"
  /\ ~dstDirSettledParent[d]
  /\ (IsPending(dstDirState[Parent[d]]) \/ dstDirState[Parent[d]] = "rejected")
  /\ dstDirSettledParent' = [dstDirSettledParent EXCEPT ![d] = TRUE]
  /\ IF dstDirState[Parent[d]] # "rejected"
     THEN /\ CanSettleIn(Parent[d])
          /\ dstDirCompleted' = [dstDirCompleted EXCEPT ![Parent[d]] = @ + 1]
     ELSE UNCHANGED dstDirCompleted
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirManifest, dstManifestOpen, dstDirReply,
                 dstDirEndRecv, dstDirExpected, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

SourceRecvReady(d) ==
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ dstDirReply[d] = "ready"
  /\ ~srcDirReadySeen[d]
  /\ srcDirReadySeen' = [srcDirReadySeen EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

SourceRecvSkipped(d) ==
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ dstDirReply[d] = "skipped"
  /\ ~srcDirSkippedSeen[d]
  /\ srcDirSkippedSeen' = [srcDirSkippedSeen EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

DestRecvEnd(d) ==
  /\ ~dstFatal
  /\ ~discoveryRecv
  /\ srcDirState[d] = "ended"
  /\ dstDirState[d] # "absent"
  /\ ~dstDirEndRecv[d]
  /\ (srcDirClass[d] = "Reserve" =>
        /\ MayEndScan(DstReserveScans, d)
        /\ \A c \in ChildDirs(d) : srcDirState[c] = "ended" => dstDirEndRecv[c])
  /\ LET count == srcDirEndCount[d]
         newEnded == [dstLifeEnded EXCEPT ![d] = TRUE]
         newActive == RetireActive(dstLifeActive, newEnded, dstLifeReleased, d)
     IN
     /\ (IsPending(dstDirState[d]) => dstDirCompleted[d] <= count)
     /\ dstDirEndRecv' = [dstDirEndRecv EXCEPT ![d] = TRUE]
     /\ dstDirExpected' = [dstDirExpected EXCEPT ![d] = count]
     /\ dstLifeEnded' = newEnded
     /\ dstLifeActive' = newActive
     /\ dstReservedRoot' = NextReservedRoot(newActive, dstLifeClass, dstReservedRoot)
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirManifest, dstManifestOpen, dstDirReply,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeClass, dstLifeReleased,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

DestProcessLeaf(e, outcome) ==
  /\ ~dstFatal
  /\ dstFileOutcome[e] = "none"
  /\ (outcome = "recoverable_err" => ~FailEarly)
  /\ \/ (srcFileState[e] = "sent_file" /\ outcome \in RegularFileOutcomes)
     \/ (srcFileState[e] = "sent_symlink" /\ outcome \in {"symlink_ok", "recoverable_err"} /\ ~discoveryRecv)
     \/ (srcFileState[e] = "sent_skipped" /\ outcome = "skipped")
     \/ (srcFileState[e] = "sent_unchanged" /\ outcome = "unchanged")
  /\ IF FileParent[e] = "NONE"
     THEN /\ dstRootTerminal' = TRUE
          /\ UNCHANGED dstDirCompleted
     ELSE /\ CASE outcome = "skipped" ->
                    IsPending(dstDirState[FileParent[e]]) \/ dstDirState[FileParent[e]] = "rejected"
               [] srcFileState[e] = "sent_symlink" ->
                    CanPrepareChild(dstDirState[FileParent[e]])
                    \/ (dstDirState[FileParent[e]] = "rejected" /\ outcome = "symlink_ok")
               [] OTHER -> dstDirState[FileParent[e]] = "announced"
          /\ IF dstDirState[FileParent[e]] # "rejected"
             THEN /\ CanSettleIn(FileParent[e])
                  /\ dstDirCompleted' = [dstDirCompleted EXCEPT ![FileParent[e]] = @ + 1]
             ELSE UNCHANGED dstDirCompleted
          /\ UNCHANGED dstRootTerminal
  /\ dstFileOutcome' = [dstFileOutcome EXCEPT ![e] = outcome]
  /\ dstCollectedErr' = IF outcome = "recoverable_err" THEN TRUE ELSE dstCollectedErr
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirManifest, dstManifestOpen, dstDirReply,
                 dstDirEndRecv, dstDirExpected, dstDirSettledParent,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

DestClaimFinalization(d) ==
  /\ ~dstFatal
  /\ CanClaimFinalization(dstDirState[d], dstDirEndRecv[d], dstDirCompleted[d], dstDirExpected[d])
  /\ dstDirState' = [dstDirState EXCEPT ![d] = "finalizing"]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstDirCompleted, dstDirSettledParent,
                 dstFileOutcome, dstRootTerminal, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

(* Metadata/pruning I/O runs outside the tracker lock. Siblings and discovery
   can progress while an outstanding claim retains its parent's obligation. *)
DestCommitFinalization(d, metadataErr) ==
  /\ ~dstFatal
  /\ dstDirState[d] = "finalizing"
  /\ (metadataErr => ~FailEarly)
  /\ dstDirState' = [dstDirState EXCEPT ![d] = "finalized"]
  /\ dstCollectedErr' = (dstCollectedErr \/ metadataErr)
  /\ IF d = RootDir
     THEN /\ dstRootTerminal' = TRUE
          /\ UNCHANGED <<dstDirCompleted, dstDirSettledParent>>
     ELSE /\ ~dstDirSettledParent[d]
          /\ CanSettleIn(Parent[d])
          /\ dstDirCompleted' = [dstDirCompleted EXCEPT ![Parent[d]] = @ + 1]
          /\ dstDirSettledParent' = [dstDirSettledParent EXCEPT ![d] = TRUE]
          /\ UNCHANGED dstRootTerminal
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirManifest, dstManifestOpen, dstDirReply, dstDirEndRecv,
                 dstDirExpected, dstFileOutcome, dstLifeActive, dstLifeClass,
                 dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, srcFatal, dstFatal,
                 srcOutcome, dstOutcome>>

DestSendRelease(d) ==
  /\ ~dstFatal
  /\ dstManifestOpen = "NONE"
  /\ ~dstLifeReleased[d]
  /\ \/ (dstDirState[d] = "finalized" /\ dstDirReply[d] = "ready")
     \/ (dstDirState[d] = "rejected" /\ dstDirReply[d] = "skipped")
  /\ LET newReleased == [dstLifeReleased EXCEPT ![d] = TRUE]
         newActive == RetireActive(dstLifeActive, dstLifeEnded, newReleased, d)
     IN
     /\ dstLifeReleased' = newReleased
     /\ dstLifeActive' = newActive
     /\ dstReservedRoot' = NextReservedRoot(newActive, dstLifeClass, dstReservedRoot)
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, srcDirReleaseRecv, sourceLeaves,
                 dstDirState, dstDirManifest, dstManifestOpen, dstDirReply,
                 dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeClass, dstLifeEnded, srcCollectedErr, dstCollectedErr,
                 srcFatal, dstFatal, srcOutcome, dstOutcome>>

SourceRecvRelease(d) ==
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ dstLifeReleased[d]
  /\ ~srcDirReleaseRecv[d]
  /\ srcDirReleaseRecv' = [srcDirReleaseRecv EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass,
                 srcDirEndCount, srcDirCreditHeld, srcDirReadySeen,
                 srcDirSkippedSeen, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

DestRecvDiscoveryComplete ==
  /\ ~dstFatal
  /\ discoverySent
  /\ ~discoveryRecv
  /\ IF DryRun
     THEN dryRunReadyRecv
     ELSE /\ \A d \in Dirs : srcDirState[d] \in {"scanning", "ended"} => dstDirEndRecv[d]
          /\ \A d \in Dirs : srcDirState[d] = "depth_skipped" => dstDirSettledParent[d]
          /\ \A e \in Files :
               (FileKind[e] = "symlink" /\ srcFileState[e] = "sent_symlink") =>
                 dstFileOutcome[e] \in {"symlink_ok", "recoverable_err"}
  /\ discoveryRecv' = TRUE
  /\ dstRootTerminal' = IF ~hasRootItem THEN TRUE ELSE dstRootTerminal
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, hasRootItem, doneSent, doneRecv, ctrlSrcClosed,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 dstFatal, srcOutcome, dstOutcome>>

-----------------------------------------------------------------------------
\* Phase 4: Clean completion (DestinationDone) and fatal teardown

DestSendDone ==
  /\ ReadyForDestinationDone
  /\ doneSent' = TRUE
  /\ ctrlDstClosed' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneRecv,
                 ctrlSrcClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

(* Because the Dest -> Src control stream is FIFO, every DirectoryReady,
   DirectorySkipped, and DirectoryReleased sent before DestinationDone has
   already been received by the source when DestinationDone arrives. *)
SourceRecvDone ==
  /\ ~srcFatal
  /\ srcOutcome = "running"
  /\ doneSent
  /\ ~doneRecv
  /\ \A d \in Dirs :
       /\ (dstDirReply[d] = "ready" => srcDirReadySeen[d])
       /\ (dstDirReply[d] = "skipped" => srcDirSkippedSeen[d])
       /\ (dstLifeReleased[d] => srcDirReleaseRecv[d])
  /\ doneRecv' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent,
                 ctrlSrcClosed, ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome, dstOutcome>>

(* A rejected parent wakes a waiting job without sending a leaf. A local
   failure can precede the header or follow a published payload/skip/unchanged
   frame whose flush still has to finish, even after the peer sent Done. *)
SourceJobResult(e, ok) ==
  /\ srcOutcome = "running"
  /\ srcJobs[e] = "active"
  /\ IF srcFileState[e] # "unseen" THEN TRUE
     ELSE IF FileParent[e] = "NONE" THEN ~ok /\ ~doneRecv
     ELSE IF ok THEN srcDirSkippedSeen[FileParent[e]]
     ELSE ~doneRecv /\ srcDirReadySeen[FileParent[e]]
  /\ srcJobs' = [srcJobs EXCEPT ![e] = IF ok THEN "ok" ELSE "failed"]
  /\ srcFatal' = (srcFatal \/ ~ok)
  /\ ctrlSrcClosed' = (ctrlSrcClosed \/ ~ok)
  /\ UNCHANGED <<protocolVars, srcOutcome>>

SourceCloseAfterDrain ==
  /\ doneRecv /\ ~srcFatal /\ ~ctrlSrcClosed
  /\ ActiveSourceJobs = {}
  /\ ctrlSrcClosed' = TRUE
  /\ UNCHANGED <<protocolVars, srcJobs, srcFatal, srcOutcome>>

DestShortDataFault(e) ==
  /\ ~DryRun
  /\ ~dstFatal
  /\ ~doneSent
  /\ srcFileState[e] = "sent_file"
  /\ dstFileOutcome[e] = "none"
  /\ dstFileOutcome' = [dstFileOutcome EXCEPT ![e] = "short_data"]
  /\ dstFatal' = TRUE
  /\ ctrlDstClosed' = TRUE
  /\ dstManifestOpen' = "NONE"
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstRootTerminal, dstLifeActive,
                 dstLifeClass, dstLifeEnded, dstLifeReleased, dstReservedRoot,
                 srcCollectedErr, dstCollectedErr, srcFatal, srcOutcome,
                 dstOutcome>>

(* Under --fail-early, a destination file/directory error aborts fatally and
   closes control immediately without DestinationDone. *)
DestFailEarlyAbort ==
  /\ FailEarly
  /\ ~dstFatal
  /\ ~doneSent
  /\ (limitsSent \/ dryRunReadyRecv)
  /\ dstFatal' = TRUE
  /\ ctrlDstClosed' = TRUE
  /\ dstManifestOpen' = "NONE"
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 srcOutcome, dstOutcome>>

(* The receiver latches teardown before closing control without Done. *)
DestAbort ==
  /\ ~dstFatal
  /\ ~doneSent
  /\ dstOutcome = "running"
  /\ dstFatal' = TRUE
  /\ ctrlDstClosed' = TRUE
  /\ dstManifestOpen' = "NONE"
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirManifest,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 srcOutcome, dstOutcome>>

DestTransportAbort == DestAbort /\ UNCHANGED dstDirState

(* A dropped claim or fail-early metadata error leaves a Finalizing record
   whose owner can never commit. A transport abort does not identify the
   owner of a failed claim. *)
DestAbortFinalization(d) ==
  /\ dstDirState[d] = "finalizing"
  /\ DestAbort
  /\ dstDirState' = [dstDirState EXCEPT ![d] = "abandoned"]

SourceFatalAbort ==
  /\ ~srcFatal
  /\ ~doneRecv
  /\ srcOutcome = "running"
  /\ srcFatal' = TRUE
  /\ ctrlSrcClosed' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, dstFatal, srcOutcome, dstOutcome>>

SourceObserveControlEOF ==
  /\ ~srcFatal
  /\ ctrlDstClosed
  /\ ~doneSent
  /\ srcOutcome = "running"
  /\ srcFatal' = TRUE
  /\ ctrlSrcClosed' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlDstClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, dstFatal, srcOutcome, dstOutcome>>

DestObserveControlEOF ==
  /\ ~dstFatal
  /\ ctrlSrcClosed
  /\ ~doneSent
  /\ dstOutcome = "running"
  /\ dstFatal' = TRUE
  /\ ctrlDstClosed' = TRUE
  /\ dstManifestOpen' = "NONE"
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstDirReply, dstDirEndRecv, dstDirExpected, dstDirCompleted,
                 dstDirSettledParent, dstFileOutcome, dstRootTerminal,
                 dstLifeActive, dstLifeClass, dstLifeEnded, dstLifeReleased,
                 dstReservedRoot, srcCollectedErr, dstCollectedErr, srcFatal,
                 srcOutcome, dstOutcome>>

SourceFinish ==
  /\ srcOutcome = "running"
  /\ (doneRecv \/ srcFatal)
  /\ ctrlSrcClosed
  /\ (srcFatal \/ ActiveSourceJobs = {})
  \* Fatal teardown aborts and joins remaining workers before reporting.
  /\ srcJobs' = [e \in Files |-> IF e \in ActiveSourceJobs THEN "cancelled" ELSE srcJobs[e]]
  /\ srcOutcome' = IF doneRecv /\ ~srcFatal /\ ~srcCollectedErr THEN "ok" ELSE "err"
  /\ UNCHANGED <<protocolVars, srcFatal, ctrlSrcClosed>>

DestFinish ==
  /\ dstOutcome = "running"
  /\ (doneSent \/ dstFatal)
  /\ dstOutcome' = IF doneSent /\ ~dstFatal /\ ~dstCollectedErr THEN "ok" ELSE "err"
  /\ ctrlDstClosed' = TRUE
  /\ UNCHANGED <<limitsSent, limitsRecv, dryRunReadySent, dryRunReadyRecv,
                 discoverySent, discoveryRecv, hasRootItem, doneSent, doneRecv,
                 ctrlSrcClosed, srcDirState, srcDirClass, srcDirEndCount,
                 srcDirCreditHeld, srcDirReadySeen, srcDirSkippedSeen,
                 srcDirReleaseRecv, sourceLeaves, dstDirState, dstDirManifest,
                 dstManifestOpen, dstDirReply, dstDirEndRecv, dstDirExpected,
                 dstDirCompleted, dstDirSettledParent, dstFileOutcome,
                 dstRootTerminal, dstLifeActive, dstLifeClass, dstLifeEnded,
                 dstLifeReleased, dstReservedRoot, srcCollectedErr,
                 dstCollectedErr, srcFatal, dstFatal, srcOutcome>>

-----------------------------------------------------------------------------
\* Next-state relation (fairness on ProgressNext only, never on FaultNext)

ProgressNext ==
  \/ DestSendLimits
  \/ SourceRecvLimits
  \/ SourceSendDryRunReady
  \/ DestRecvDryRunReady
  \/ \E d \in Dirs, c \in {"Normal", "Reserve"} : SourceBeginDir(d, c)
  \/ \E d \in Dirs : SourceReservedDepthExhausted(d)
  \/ \E d \in Dirs : SourceEndDir(d)
  \/ \E d \in Dirs : SourceReleaseCredit(d)
  \/ \E e \in Files : SourceSendSymlink(e)
  \/ \E e \in Files : SourceJobAdmit(e)
  \/ \E e \in Files : SourceSendContentHashRequest(e)
  \/ \E e \in Files : DestSendContentHashResponse(e)
  \/ \E e \in Files : SourceSendFile(e)
  \/ \E e \in Files : SourceJobResult(e, TRUE)
  \/ \E e \in Files : SourceSendFileUnchanged(e)
  \/ \E e \in Files : SourceSendFileSkipped(e)
  \/ SourceSendDiscoveryComplete
  \/ \E d \in Dirs : DestRecvBegin(d)
  \/ \E d \in Dirs : DestPublishSecured(d)
  \/ \E d \in Dirs : DestSendManifestChunk(d)
  \/ \E d \in Dirs : DestSendReady(d)
  \/ \E d \in Dirs : DestRejectDir(d, ~FailEarly)
  \/ \E d \in Dirs : DestSendSkipped(d)
  \/ \E d \in Dirs : DestRecvDepthSkipped(d)
  \/ \E d \in Dirs : SourceRecvReady(d)
  \/ \E d \in Dirs : SourceRecvSkipped(d)
  \/ \E d \in Dirs : DestRecvEnd(d)
  \/ \E e \in Files, o \in RegularFileOutcomes \cup {"skipped", "unchanged", "symlink_ok"} :
       DestProcessLeaf(e, o)
  \/ \E d \in Dirs : DestClaimFinalization(d)
  \/ \E d \in Dirs : DestCommitFinalization(d, FALSE)
  \/ \E d \in Dirs : DestSendRelease(d)
  \/ \E d \in Dirs : SourceRecvRelease(d)
  \/ DestRecvDiscoveryComplete
  \/ DestSendDone
  \/ SourceRecvDone
  \/ SourceCloseAfterDrain
  \/ SourceObserveControlEOF
  \/ DestObserveControlEOF
  \/ SourceFinish
  \/ DestFinish

FaultNext ==
  \/ \E e \in Files : SourceJobResult(e, FALSE)
  \/ \E e \in Files : DestShortDataFault(e)
  \/ \E d \in Dirs : DestCommitFinalization(d, TRUE)
  \/ \E d \in Dirs : DestAbortFinalization(d)
  \/ DestFailEarlyAbort
  \/ DestTransportAbort
  \/ SourceFatalAbort

Next ==
  \/ ProgressNext
  \/ FaultNext
  \/ (BothTerminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars /\ WF_vars(ProgressNext)

-----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
  /\ limitsSent \in BOOLEAN /\ limitsRecv \in BOOLEAN
  /\ dryRunReadySent \in BOOLEAN /\ dryRunReadyRecv \in BOOLEAN
  /\ discoverySent \in BOOLEAN /\ discoveryRecv \in BOOLEAN
  /\ hasRootItem \in BOOLEAN
  /\ doneSent \in BOOLEAN /\ doneRecv \in BOOLEAN
  /\ ctrlSrcClosed \in BOOLEAN /\ ctrlDstClosed \in BOOLEAN
  /\ srcDirState \in [Dirs -> {"unseen", "scanning", "ended", "depth_skipped"}]
  /\ srcDirClass \in [Dirs -> {"none", "Normal", "Reserve"}]
  /\ \A d \in Dirs : srcDirEndCount[d] \in Nat
  /\ srcDirCreditHeld \in [Dirs -> BOOLEAN]
  /\ srcDirReadySeen \in [Dirs -> BOOLEAN]
  /\ srcDirSkippedSeen \in [Dirs -> BOOLEAN]
  /\ srcDirReleaseRecv \in [Dirs -> BOOLEAN]
  /\ srcFileState \in [Files -> {"unseen", "sent_file", "sent_symlink", "sent_skipped", "sent_unchanged"}]
  /\ srcJobs \in [Files -> {"none", "active", "ok", "failed", "cancelled"}]
  /\ fileHashState \in [Files -> {"none", "requested", "responded"}]
  /\ dstDirState \in [Dirs -> {"absent", "preparing", "secured", "announced", "finalizing",
                               "abandoned", "finalized", "rejected"}]
  /\ dstDirManifest \in [Dirs -> BOOLEAN]
  /\ dstManifestOpen \in Dirs \cup {"NONE"}
  /\ dstDirReply \in [Dirs -> {"none", "ready", "skipped"}]
  /\ dstDirEndRecv \in [Dirs -> BOOLEAN]
  /\ \A d \in Dirs : dstDirExpected[d] \in Nat /\ dstDirCompleted[d] \in Nat
  /\ dstDirSettledParent \in [Dirs -> BOOLEAN]
  /\ dstFileOutcome \in [Files -> RegularFileOutcomes \cup {"none", "skipped", "unchanged", "symlink_ok", "short_data"}]
  /\ dstRootTerminal \in BOOLEAN
  /\ dstLifeActive \subseteq Dirs
  /\ dstLifeClass \in [Dirs -> {"none", "Normal", "Reserve"}]
  /\ dstLifeEnded \in [Dirs -> BOOLEAN]
  /\ dstLifeReleased \in [Dirs -> BOOLEAN]
  /\ dstReservedRoot \in Dirs \cup {"NONE"}
  /\ srcCollectedErr \in BOOLEAN /\ dstCollectedErr \in BOOLEAN
  /\ srcFatal \in BOOLEAN /\ dstFatal \in BOOLEAN
  /\ srcOutcome \in {"running", "ok", "err"}
  /\ dstOutcome \in {"running", "ok", "err"}

CreditBounds ==
  /\ SrcNormalHeld <= NormalLimit
  /\ SrcReserveHeld <= ReserveLimit
  /\ DstNormalCount <= NormalLimit
  /\ DstReserveCount <= ReserveLimit

ReserveLaneExclusivity ==
  /\ ScanChain(SrcReserveScans, srcDirClass)
  /\ ScanChain(DstReserveScans, dstLifeClass)
  /\ (DstReserveCount > 0 => dstReservedRoot # "NONE")
  /\ (DstReserveCount = 0 => dstReservedRoot = "NONE")
  /\ (dstReservedRoot # "NONE" =>
        /\ \A d \in dstLifeActive :
             dstLifeClass[d] = "Normal" => ~IsAncestor(dstReservedRoot, d)
        /\ \A d \in dstLifeActive :
             dstLifeClass[d] = "Reserve" => IsAncestor(dstReservedRoot, d))

ManifestPrecedesReady ==
  /\ \A d \in Dirs :
       /\ (dstDirManifest[d] => IsSecured(dstDirState[d]) /\ dstDirReply[d] # "skipped")
       /\ (d # RootDir /\ IsSecured(dstDirState[d]) => IsSecured(dstDirState[Parent[d]]))
  /\ dstManifestOpen # "NONE" =>
       /\ AllowManifests
       /\ dstDirState[dstManifestOpen] = "secured"
       /\ dstDirReply[dstManifestOpen] = "none"
       /\ dstDirManifest[dstManifestOpen]

NoPrematureFinalization ==
  \A d \in Dirs :
    /\ (IsClaimed(dstDirState[d]) \/ dstDirState[d] = "finalized" =>
          /\ dstDirReply[d] = "ready"
          /\ dstDirEndRecv[d]
          /\ dstDirCompleted[d] = dstDirExpected[d])
    /\ (IsClaimed(dstDirState[d]) =>
          /\ ~dstDirSettledParent[d]
          /\ ~dstLifeReleased[d]
          /\ (d = RootDir => ~dstRootTerminal))
    /\ (dstDirState[d] = "abandoned" => dstFatal /\ ~doneSent)

(* Recompute from distinct terminal children independently of the counter
   updated by the actions. Rejected parents discard further child outcomes. *)
SettledChildren(d) ==
  Cardinality({c \in ChildDirs(d) :
      dstDirState[c] \in {"rejected", "finalized"}
      \/ (srcDirState[c] = "depth_skipped" /\ dstDirSettledParent[c])})
  + Cardinality({e \in ChildFiles(d) : dstFileOutcome[e] \notin {"none", "short_data"}})

BoundedChildAccounting ==
  \A d \in Dirs :
    /\ (dstDirState[d] # "rejected" =>
          /\ dstDirCompleted[d] = SettledChildren(d)
          /\ (dstDirEndRecv[d] => dstDirCompleted[d] <= dstDirExpected[d]))
    /\ (d # RootDir /\ dstDirSettledParent[d] /\ dstDirState[d] # "absent" =>
          /\ dstDirState[d] \in {"rejected", "finalized"}
          /\ IsSecured(dstDirState[Parent[d]]))
    /\ (d # RootDir /\ dstDirState[d] \in {"rejected", "finalized"} =>
          dstDirSettledParent[d] = (dstDirState[Parent[d]] # "rejected"))

ReleaseOrdering ==
  \A d \in Dirs :
    dstLifeReleased[d] =>
      \/ (dstDirState[d] = "finalized" /\ dstDirReply[d] = "ready")
      \/ (dstDirState[d] = "rejected" /\ dstDirReply[d] = "skipped")

DoneSoundness ==
  doneSent =>
    /\ ~dstFatal
    /\ dstManifestOpen = "NONE"
    /\ discoveryRecv
    /\ (DryRun => dryRunReadyRecv)
    /\ dstRootTerminal
    /\ dstLifeActive = {}
    /\ RegularFilesSettled
    /\ \A e \in Files : fileHashState[e] # "requested"
    /\ \A e \in Files : dstFileOutcome[e] # "short_data"
    /\ \A d \in Dirs :
         dstDirState[d] # "absent" =>
           /\ dstDirState[d] \in {"finalized", "rejected"}
           /\ dstDirReply[d] \in {"ready", "skipped"}
           /\ dstDirEndRecv[d]
           /\ dstLifeReleased[d]

(* The exhaustive manifest fixture and its wire replay check both file identities
   against the receiver's state, including before directory completion is announced. *)
ComparedFileOutcomes(kept, changed) ==
  /\ Files = {kept, changed}
  /\ dstFileOutcome[kept] \in {"none", "unchanged"}
  /\ dstFileOutcome[changed] \in {"none", "ok"}
  /\ (doneSent => dstFileOutcome[kept] = "unchanged" /\ dstFileOutcome[changed] = "ok")

NoFalseSourceSuccess ==
  /\ (FailEarly => ~dstCollectedErr)
  /\ (srcOutcome = "ok" => doneSent /\ doneRecv /\ ~srcFatal /\ ~srcCollectedErr)
  /\ (dstOutcome = "ok" => doneSent /\ ~dstFatal /\ ~dstCollectedErr)

SourceJobDrain ==
  /\ (ctrlSrcClosed /\ ~srcFatal => doneRecv /\ ActiveSourceJobs = {})
  /\ (srcOutcome # "running" => ActiveSourceJobs = {})
  /\ \A d \in Dirs : srcDirState[d] = "ended" => Cardinality(AdmittedLeaves(d)) <= srcDirEndCount[d]
  /\ \A e \in Files :
       /\ (srcFileState[e] = "sent_file" => srcJobs[e] # "none")
       /\ (fileHashState[e] # "none" => srcJobs[e] # "none")
       /\ (srcJobs[e] # "none" => FileKind[e] = "file")
       /\ (srcJobs[e] = "failed" => srcFatal /\ (doneRecv => srcFileState[e] # "unseen"))
       /\ (srcJobs[e] = "cancelled" => srcFatal)

EventualTermination == <>BothTerminated

=============================================================================
