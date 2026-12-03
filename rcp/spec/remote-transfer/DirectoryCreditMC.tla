-------------------------- MODULE DirectoryCreditMC --------------------------
EXTENDS BoundedAdmissionMC

(* A single scanner, file slot and stream serve two files in reserved
   siblings. Only two reserve levels fit: the parent and one sibling.
   Unrelated wire bookkeeping runs eagerly. Scanning, workers, control
   release delivery, local descriptor closure and permit return can each
   progress while the scanner is waiting. *)
CONSTANT Dereference
VARIABLES acquiredAs, descriptorsClosed, releaseReceived, returned, waiter
Credits == INSTANCE DirectoryCredit

owners == <<acquiredAs, descriptorsClosed, releaseReceived, returned, waiter>>
creditModelVars == <<boundedVars, owners>>
Registered == {d \in Dirs : srcDirState[d] # "unseen"}
Ended == {d \in Dirs : dstDirEndRecv[d]}
Unregistered == Credits!Acquired \ Registered

CanStart(d) ==
  /\ limitsRecv /\ ~discoverySent
  /\ Jobs!PermitWaiters = {} /\ Unregistered = {}
  /\ IF d = RootDir THEN TRUE ELSE Scanning(Parent[d])

RequestDirectory(d) ==
  /\ CanStart(d)
  /\ \/ Credits!WaitDirectory(d)
     \/ \E class \in {"Normal", "Reserve"} :
          /\ (class = "Reserve" /\ ~Credits!InReserve(d) =>
                Cardinality(Credits!Held("Normal")) = NormalLimit)
          /\ Credits!AcquireDirectory(d, class)

Register(d) ==
  /\ d \in Unregistered /\ Jobs!CanRegister(UnansweredBegins)
  /\ SourceBeginDir(d, acquiredAs[d])

CloseLocal(d) ==
  /\ d \in Registered
  /\ Dereference \/ (FilesSubmitted(d) /\ \A c \in ChildDirs(d) : srcDirState[c] = "ended")
  /\ Credits!DropDescriptors(d, ActiveSourceJobs)

SendReply(kind, d) ==
  /\ IF kind = "ready" THEN DestSendReady(d) ELSE DestSendRelease(d)
  /\ replies' = Append(replies, <<kind, d>>) /\ UNCHANGED <<jobPhase, payloads, owners>>

ReceiveReply(kind) ==
  /\ Len(replies) > 0 /\ Head(replies)[1] = kind
  /\ LET d == Head(replies)[2] IN
     IF kind = "ready" THEN SourceRecvReady(d) /\ UNCHANGED owners
     ELSE SourceRecvRelease(d) /\ Credits!ReceiveRelease(d)
  /\ replies' = Tail(replies) /\ UNCHANGED <<jobPhase, payloads>>

(* Destination publication/finalization, Ready and wire payload delivery are
   checked with all their interleavings in BoundedAdmissionMC. Prioritizing
   their enabled steps here leaves the two owners and credit decisions free
   to run in either order, including receipt while the sender still owns its
   parent descriptor. *)
Bookkeeping ==
  \/ /\ \/ DestSendLimits \/ SourceRecvLimits
        \/ \E d \in Dirs :
             \/ DestRecvBegin(d) \/ DestPublishSecured(d) \/ DestRecvEnd(d)
             \/ DestClaimFinalization(d) \/ DestCommitFinalization(d, FALSE)
        \/ SourceSendDiscoveryComplete \/ DestRecvDiscoveryComplete \/ DestSendDone \/ SourceRecvDone
        \/ SourceCloseAfterDrain \/ DestFinish \/ (SourceFinish /\ returned = Dirs)
     /\ UNCHANGED <<jobPhase, queues, owners>>
  \/ \E d \in Dirs : SendReply("ready", d)
  \/ ReceiveReply("ready")
  \/ PayloadStep /\ UNCHANGED <<jobPhase, replies, owners>>

OwnershipProgress ==
  \/ \E d \in Dirs :
       \/ (RequestDirectory(d) \/ CloseLocal(d)) /\ UNCHANGED boundedVars
       \/ (Register(d) \/ EndDirectory(d)) /\ UNCHANGED <<jobPhase, queues, owners>>
       \/ Credits!ReturnDirectory(d) /\ ReturnEndedCredit(d) /\ UNCHANGED <<jobPhase, queues>>
       \/ SendReply("release", d)
  \/ ReceiveReply("release")
  \/ /\ \E e \in Files :
          \/ waiter = {} /\ Unregistered = {} /\ Credits!CanAdmitFile(e) /\ Submit(e)
          \/ WorkerStep(e)
     /\ UNCHANGED <<queues, owners>>

CreditProgress == IF ENABLED Bookkeeping THEN Bookkeeping ELSE OwnershipProgress
CreditNext == CreditProgress \/ (BothTerminated /\ UNCHANGED creditModelVars)
CreditSpec ==
  /\ BoundedInit /\ Credits!CreditInit
  /\ [][CreditNext]_creditModelVars /\ WF_creditModelVars(CreditProgress)

DirectoryCreditSafety ==
  /\ Credits!DirectoryCreditSafety
  /\ Registered \subseteq Credits!Acquired /\ Cardinality(Unregistered) <= 1
  /\ \A d \in Registered :
       /\ acquiredAs[d] = srcDirClass[d]
       /\ srcDirCreditHeld[d] = (d \notin returned)
       /\ srcDirReleaseRecv[d] = (d \in releaseReceived)
  /\ Dereference \/ (\A e \in ActiveSourceJobs : FileParent[e] \notin descriptorsClosed)

LocalSiblingPressure == Credits!SiblingBlockers("local", Ended, ActiveSourceJobs) # {}
PeerSiblingPressure == Credits!SiblingBlockers("peer", Ended, ActiveSourceJobs) # {}
PathSiblingPressure == Credits!SiblingBlockers("path", Ended, ActiveSourceJobs) # {}
PathSiblingReuse ==
  /\ Dereference
  /\ \E d \in Unregistered \cap Credits!Held("Reserve"), b \in returned :
       /\ b # RootDir /\ Parent[d] = Parent[b] /\ acquiredAs[b] = "Reserve"
       /\ Credits!HasFileIn(b, ActiveSourceJobs)

(* There are finitely many entries and every progress step advances a scanner,
   worker, reply or owner. Weak fairness excludes infinite stuttering while
   a release, close, return or further protocol step is continuously enabled. *)
DirectoryCreditTermination ==
  <>(srcOutcome = "ok" /\ dstOutcome = "ok" /\ returned = Dirs /\ Jobs!InPhase({"done"}) = Files)

SiblingFiles == {"first payload", "second payload"}
SiblingFileParent ==
  [e \in SiblingFiles |-> IF e = "first payload" THEN "first" ELSE "second"]
SiblingFileKind == [e \in SiblingFiles |-> "file"]

=============================================================================
