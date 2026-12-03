------------------------ MODULE ManifestAdmissionMC -------------------------
EXTENDS BoundedAdmissionMC

(* The destination's size comparison matches "kept" and differs for "changed".
   As in the Turmoil fixture, classification of "kept" returns only once the
   changed payload is sent. Its sender cannot finish flushing until the
   destination receives FileUnchanged. Everything else can progress normally. *)
SubmitCompared(e) ==
  IF e = "kept" /\ FileParent[e] \in SeenReady THEN
    /\ Scanning(FileParent[e]) /\ Jobs!PermitWaiters = {}
    /\ SourceSendFileUnchanged(e) /\ UNCHANGED jobPhase
  ELSE Submit(e)

ManifestProgress ==
  \/ TransferStep /\ UNCHANGED <<jobPhase, queues>>
  \/ DestSendManifestChunk(RootDir) /\ UNCHANGED <<jobPhase, queues>>
  \/ dstDirManifest[RootDir] /\ ReadyStep /\ UNCHANGED <<jobPhase, payloads>>
  \/ PayloadStep /\ UNCHANGED <<jobPhase, replies>>
  \/ DestProcessLeaf("kept", "unchanged") /\ UNCHANGED <<jobPhase, queues>>
  \/ /\ \E e \in Files :
          \/ /\ (e = "kept" => srcFileState["changed"] = "sent_file")
             /\ SubmitCompared(e)
          \/ /\ WorkerStep(e)
             /\ (e = "changed" /\ jobPhase[e] = "usingStream" /\ jobPhase'[e] = "finishing"
                 => dstFileOutcome["kept"] = "unchanged")
     /\ UNCHANGED queues

ManifestNext == ManifestProgress \/ (BothTerminated /\ UNCHANGED boundedVars)
ManifestSpec == BoundedInit /\ [][ManifestNext]_boundedVars /\ WF_boundedVars(ManifestProgress)

CopyOutcomes == ComparedFileOutcomes("kept", "changed")

ManifestTermination == <>(srcOutcome = "ok" /\ dstOutcome = "ok")
FixtureFiles == {"changed", "kept"}
FixtureParent == [e \in FixtureFiles |-> "root"]
FixtureKind == [e \in FixtureFiles |-> "file"]
===========================================================================
