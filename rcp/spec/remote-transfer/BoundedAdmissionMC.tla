------------------------- MODULE BoundedAdmissionMC -------------------------
EXTENDS RemoteTransferMC

(* Healthy E=1 transfers use a single inline scanner (W=1). A scanner
   waiting to submit a file cannot start another entry or finish its scan.
   The source control reader, destination and file workers take independent
   steps throughout a successful transfer.
   Ready replies and data on the single stream arrive in FIFO order. Files
   in DrainBeforeReturn model writes that need the receiver to drain the
   payload. The remaining sends may finish into a transport buffer. *)
CONSTANTS PendingLimit, StreamLimit, ScanLimit, DrainBeforeReturn
VARIABLES jobPhase, replies, payloads
Jobs == INSTANCE BoundedAdmission

ASSUME /\ DrainBeforeReturn \subseteq Files
       /\ PendingLimit <= NormalLimit - ScanLimit
       /\ StreamLimit = 1

queues == <<replies, payloads>>
boundedVars == <<vars, jobPhase, queues>>
SeenReady == {d \in Dirs : srcDirReadySeen[d]}
UnansweredBegins == {d \in Dirs : srcDirState[d] # "unseen" /\ d \notin SeenReady}

(* Only the deepest unended inline frame can examine an entry. Its permit
   waiter owns that continuation until the file is admitted. *)
Scanning(d) ==
  /\ srcDirState[d] = "scanning"
  /\ \A c \in ChildDirs(d) : srcDirState[c] # "scanning"

StartDirectory(d) ==
  /\ (d # RootDir => Scanning(Parent[d]))
  /\ Jobs!CanRegister(UnansweredBegins)
  /\ \E class \in {"Normal", "Reserve"} : SourceBeginDir(d, class)

EndDirectory(d) ==
  /\ Jobs!PermitWaiters = {}
  /\ \A c \in ChildDirs(d) : srcDirState[c] = "ended"
  /\ SourceEndDir(d)

Submit(e) ==
  /\ Scanning(FileParent[e])
  /\ \/ Jobs!WaitPermit(e) /\ UNCHANGED vars
     \/ Jobs!Admit(e) /\ SourceJobAdmit(e)

WorkerStep(e) ==
  \/ UNCHANGED vars
     /\ \/ Jobs!WaitReady(e, SeenReady)
        \/ Jobs!WaitStream(e, SeenReady)
        \/ Jobs!AcquireStream(e, SeenReady)
        \/ /\ srcFileState[e] = "sent_file"
           /\ (e \in DrainBeforeReturn => dstFileOutcome[e] = "ok")
           /\ Jobs!ReleaseStream(e)
  \/ Jobs!FinishJob(e) /\ SourceJobResult(e, TRUE)

TransferStep ==
  \/ DestSendLimits \/ SourceRecvLimits
  \/ \E d \in Dirs :
       \/ StartDirectory(d) \/ EndDirectory(d)
       \/ DestRecvBegin(d) \/ DestPublishSecured(d)
       \/ DestRecvEnd(d) \/ DestClaimFinalization(d) \/ DestCommitFinalization(d, FALSE)
       \/ DestSendRelease(d) \/ SourceRecvRelease(d)
       \* a child worker can retain its parent's descriptor after dispatch.
       \* RemoteTransfer tracks credit returns before Done and abstracts
       \* destruction of the directory budget after the workers drain.
       \/ SourceReleaseCredit(d) /\ ChildRegFiles(d) \cap Jobs!PendingJobs = {}
  \/ SourceSendDiscoveryComplete \/ DestRecvDiscoveryComplete
  \/ DestSendDone \/ SourceRecvDone \/ SourceCloseAfterDrain \/ SourceFinish \/ DestFinish

ReadyStep ==
  \/ \E d \in Dirs : DestSendReady(d) /\ replies' = Append(replies, d)
  \/ Len(replies) > 0 /\ SourceRecvReady(Head(replies)) /\ replies' = Tail(replies)

PayloadStep ==
  \/ \E e \in Jobs!StreamHolders : SourceSendFile(e) /\ payloads' = Append(payloads, e)
  \/ Len(payloads) > 0 /\ DestProcessLeaf(Head(payloads), "ok") /\ payloads' = Tail(payloads)

BoundedProgress ==
  \/ TransferStep /\ UNCHANGED <<jobPhase, queues>>
  \/ ReadyStep /\ UNCHANGED <<jobPhase, payloads>>
  \/ PayloadStep /\ UNCHANGED <<jobPhase, replies>>
  \/ (\E e \in Files : Submit(e) \/ WorkerStep(e)) /\ UNCHANGED queues

BoundedNext == BoundedProgress \/ (BothTerminated /\ UNCHANGED boundedVars)
BoundedInit == Init /\ Jobs!JobsInit /\ replies = <<>> /\ payloads = <<>>
BoundedSpec == BoundedInit /\ [][BoundedNext]_boundedVars /\ WF_boundedVars(BoundedProgress)

AdmissionBounds ==
  /\ Jobs!JobBounds(SeenReady)
  /\ Jobs!PendingJobs = ActiveSourceJobs
  /\ Cardinality(UnansweredBegins) <= PendingLimit
  /\ \A e \in Files : srcFileState[e] = "sent_file" => Jobs!UsedStream(e)

ReservedDirs == {d \in Dirs : srcDirClass[d] = "Reserve"}
ReadyPressure == Jobs!AllWaitingForReady(SeenReady, ReservedDirs)
StreamPressure == Jobs!WaitingForHeldStream(ReservedDirs)

(* With finitely many entries, all non-stuttering steps advance a scan,
   worker, or endpoint. Weak fairness rules out indefinite stuttering while
   any such step stays enabled. Both endpoints must report success. *)
CleanTermination ==
  <>(srcOutcome = "ok" /\ dstOutcome = "ok" /\ Jobs!InPhase({"done"}) = Files)

ThreeFiles == {"f1", "f2", "f3"}
DeepFileParent == [e \in ThreeFiles |-> "d1b"]
RegularFileKind == [e \in ThreeFiles |-> "file"]

=============================================================================
