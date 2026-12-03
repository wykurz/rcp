--------------------- MODULE DirectoryCreditDisconnectMC ---------------------
EXTENDS DirectoryCreditMC

(* Hold the first sibling's release in transit. All scheduling orders must
   reach a real wait, close the link there and terminate with a partial copy. *)
VARIABLE discarded
disconnectVars == <<creditModelVars, discarded>>
Siblings == {FileParent[e] : e \in Files}

Disconnect ==
  /\ \E b \in Credits!SiblingBlockers("peer", Ended, ActiveSourceJobs) :
       Len(replies) > 0 /\ Head(replies) = <<"release", b>>
  /\ DestTransportAbort /\ UNCHANGED <<jobPhase, queues, owners, discarded>>

Cancel ==
  SourceObserveControlEOF /\ Credits!CancelDirectoryWait /\ UNCHANGED <<jobPhase, queues, discarded>>

Dispose(d) ==
  /\ srcFatal
  /\ \/ Credits!DropDescriptors(d, ActiveSourceJobs) /\ UNCHANGED discarded
     \/ Credits!DiscardDirectory(d, discarded)
  /\ UNCHANGED boundedVars

DisconnectProgress ==
  IF ~ctrlDstClosed THEN
    \/ CreditProgress /\ releaseReceived' \cap Siblings = {} /\ UNCHANGED discarded
    \/ Disconnect
  ELSE
    \/ Cancel
    \/ \E d \in Credits!Acquired : Dispose(d)
    \/ /\ (SourceFinish /\ Credits!Acquired = returned \cup discarded) \/ DestFinish
       /\ UNCHANGED <<jobPhase, queues, owners, discarded>>

DisconnectNext == DisconnectProgress \/ (BothTerminated /\ UNCHANGED disconnectVars)
DisconnectSpec ==
  /\ BoundedInit /\ Credits!CreditInit /\ discarded = {}
  /\ [][DisconnectNext]_disconnectVars /\ WF_disconnectVars(DisconnectProgress)

DisconnectSafety ==
  Credits!SafeAfterDisconnect(discarded, ctrlDstClosed, Files,
    {e \in Jobs!InPhase({"done"}) : dstFileOutcome[e] = "ok"},
    {e \in Jobs!InPhase({"new"}) : srcDirState[FileParent[e]] = "unseen" /\ dstFileOutcome[e] = "none"},
    doneSent \/ doneRecv)

DisconnectTermination ==
  <>(srcOutcome = "err" /\ dstOutcome = "err" /\ waiter = {} /\ ctrlDstClosed /\ DisconnectSafety
     /\ Credits!Acquired = discarded \cup returned)

=============================================================================
