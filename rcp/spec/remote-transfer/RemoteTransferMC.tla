--------------------------- MODULE RemoteTransferMC --------------------------
(*
 * Exhaustive model-checking instantiations for RemoteTransfer.tla.
 *
 * Focused configurations keep exhaustive TLC model checking and temporal
 * liveness checks small:
 *
 *   1. ReserveLaneMC.cfg:
 *      4-level chain (root -> d1 -> d1a -> d1b) with NormalLimit=2,
 *      ReserveLimit=2. Normal credits are exhausted by root + d1, forcing d1a
 *      into Reserve (depth 1) and d1b into Reserve (depth 2, child of an
 *      active unended Reserve parent), testing split-credit lifetimes and
 *      dstReservedRoot persistence.
 *
 *   2. ReserveDepthMC.cfg:
 *      4-level chain (root -> d1 -> d1a -> d1b) with NormalLimit=2,
 *      ReserveLimit=1. Exercises ReservedDepthExhausted and FileSkipped
 *      parent-count settlement on d1b.
 *
 *   3. TransferOutcomesMC.cfg:
 *      2-level tree (root -> d1) with file f1, symlink s1, AllowManifests=TRUE,
 *      RejectableDirs={"d1"}. Exercises manifest bursts + contiguity,
 *      FileUnchanged, FileSkipped, Symlink, recoverable errors, and short-data.
 *
 *   4. SiblingTeardownMC.cfg:
 *      Sibling tree (root -> d1, d2) with d1/f1. Exercises fatal short-data
 *      teardown while sibling d2 waits for DirectoryReady, closing control
 *      without DestinationDone.
 *
 *   5. FailEarlyMC.cfg:
 *      --fail-early=TRUE on root -> d1, d2 with d1/f1, d2/f2. Verifies
 *      immediate fatal abort and ControlEOF without DestinationDone.
 *
 *   6. RootRejectMC.cfg:
 *      Root rejection (RejectableDirs={"root"}) with child d1 and file d1/f1.
 *      Either level can send a reused-directory manifest once secured.
 *
 *   7. DryRunMC.cfg:
 *      --dry-run=TRUE with empty tree. Verifies DryRunReady ->
 *      DiscoveryComplete(FALSE) -> DestinationDone and fatal aborts.
 *
 *   8. ReserveBranchMC.cfg:
 *      Two normal ancestors lead into a reserve subtree with two siblings.
 *      Three reserve credits leave room for an illegal fork if the scan
 *      ordering guard is lost, and a legal overlap after the first child End.
 *
 *   9. SourceJobsMC.cfg:
 *      Two regular files in one directory. Queue admission, receiver
 *      settlement and local sender results interleave independently. Done can
 *      arrive with both jobs outstanding, including a subsequent fatal flush.
 *
 *  10. ContentHashRootMC.cfg:
 *      Single root regular file with AllowContentHash=TRUE. Verifies on-demand
 *      ContentHashRequest/ContentHashResponse, root FileUnchanged settlement,
 *      mismatch transfer, and abort/disconnect teardown before DestinationDone.
 *)
EXTENDS RemoteTransfer

\* Config 1: 4-level tight-credit reserve-lane depth-2 topology
RLDirs == {"root", "d1", "d1a", "d1b"}
RLRoot == "root"
RLParent ==
  [d \in {"d1", "d1a", "d1b"} |->
    CASE d = "d1"  -> "root"
      [] d = "d1a" -> "d1"
      [] d = "d1b" -> "d1a"]
RLFiles == {}
RLFileParent == [e \in {} |-> "NONE"]
RLFileKind == [e \in {} |-> "file"]
RLRejectable == {}

\* Config 2: Manifests, FileUnchanged, FileSkipped, Symlink, recoverable & short-data errors
TODirs == {"root", "d1"}
TORoot == "root"
TOParent == [d \in {"d1"} |-> "root"]
TOFiles == {"f1", "s1"}
TOFileParent ==
  [e \in {"f1", "s1"} |->
    CASE e = "f1" -> "d1"
      [] e = "s1" -> "root"]
TOFileKind ==
  [e \in {"f1", "s1"} |->
    IF e = "s1" THEN "symlink" ELSE "file"]
TORejectable == {"d1"}

\* Config 3: Sibling teardown (short-data on d1/f1 while d2 waits for DirectoryReady)
TDDirs == {"root", "d1", "d2"}
TDParent == [d \in {"d1", "d2"} |-> "root"]
TDFiles == {"f1"}
TDFileParent == [e \in {"f1"} |-> "d1"]
TDFileKind == [e \in {"f1"} |-> "file"]

\* Config 4: Fail-early on sibling tree with two files
FEDirs == {"root", "d1", "d2"}
FEParent == [d \in {"d1", "d2"} |-> "root"]
FEFiles == {"f1", "f2"}
FEFileParent ==
  [e \in {"f1", "f2"} |-> IF e = "f1" THEN "d1" ELSE "d2"]
FEFileKind == [e \in {"f1", "f2"} |-> "file"]

\* Config 5: Reserve depth exhaustion (4-level chain root -> d1 -> d1a -> d1b with ReserveLimit=1)
RDDirs == {"root", "d1", "d1a", "d1b"}
RDParent ==
  [d \in {"d1", "d1a", "d1b"} |->
    CASE d = "d1"  -> "root"
      [] d = "d1a" -> "d1"
      [] d = "d1b" -> "d1a"]
RDFiles == {}
RDRejectable == {}

\* Config 6: Root rejection + descendant cascade
RRDirs == {"root", "d1"}
RRParent == [d \in {"d1"} |-> "root"]
RRFiles == {"f1"}
RRFileParent == [e \in {"f1"} |-> "d1"]
RRFileKind == [e \in {"f1"} |-> "file"]
RRRejectable == {"root"}

\* Config 7: Dry-run empty topology
DryDirs == {}
DryRoot == "NONE"
DryFiles == {}
EmptyMap == [x \in {} |-> "NONE"]

\* Config 10: Root regular file with ContentHashRequest/Response -> FileUnchanged or File
CHRootFiles == {"root_file"}
CHRootFileParent == [e \in CHRootFiles |-> "NONE"]
CHRootFileKind == [e \in CHRootFiles |-> "file"]

JobDirs == {"root"}
JobFileParent == [e \in FEFiles |-> "root"]

BranchDirs == {"root", "normal", "lane", "first", "second"}
BranchParent == [d \in BranchDirs \ {"root"} |->
                   CASE d = "normal" -> "root"
                     [] d = "lane" -> "normal"
                     [] OTHER -> "lane"]

(* Exercise every ordering of source scans, delivery of Begin/End, and both
   endpoints' credit returns. The other configurations interleave finalization
   and faults in full; here eager setup and announcement keep this extra
   five-directory topology small. *)
BranchBookkeeping ==
  \/ DestSendLimits \/ SourceRecvLimits
  \/ \E d \in Dirs :
       \/ DestPublishSecured(d) \/ DestSendReady(d) \/ SourceRecvReady(d)
       \/ DestClaimFinalization(d) \/ DestCommitFinalization(d, FALSE)
       \/ SourceRecvRelease(d)
  \/ SourceSendDiscoveryComplete \/ DestRecvDiscoveryComplete
  \/ DestSendDone \/ SourceRecvDone \/ SourceCloseAfterDrain \/ DestFinish \/ SourceFinish

BranchProgress ==
  IF ENABLED BranchBookkeeping THEN BranchBookkeeping
  ELSE \E d \in Dirs :
         \/ SourceBeginDir(d, IF IsAncestor("lane", d) THEN "Reserve" ELSE "Normal")
         \/ DestRecvBegin(d)
         \/ SourceEndDir(d) \/ DestRecvEnd(d)
         \/ DestSendRelease(d) \/ SourceReleaseCredit(d)

BranchNext == BranchProgress \/ (BothTerminated /\ UNCHANGED vars)
BranchSpec == Init /\ [][BranchNext]_vars /\ WF_vars(BranchProgress)

=============================================================================
