---------------------------- MODULE RemoteDeleteMC ----------------------------
(*
 * Finite model-checking harness for RemoteDelete.
 *
 * Weak fairness is attached ONLY to ProgressNext (legitimate protocol steps),
 * never to FaultNext (external cancellation), so every reachable state —
 * including states reached after arbitrary source, leaf, rejection, prune, and
 * metadata errors — must terminate via protocol recovery rather than a crash.
 *)
EXTENDS RemoteDelete

ThreeDirs == {"root", "a", "b"}
ThreeParent == [d \in ThreeDirs |-> "root"]
TwoFiles == {"fa", "fb"}
TwoFileParent == [f \in TwoFiles |-> IF f = "fa" THEN "a" ELSE "b"]
ExtraSpecial == [d \in ThreeDirs |-> IF d = "a" THEN {"sp"} ELSE {}]
AllReused == ThreeDirs
MixedReused == {"root", "a"}
MixedKeepIfEmpty == {"root", "a"}

ChainDirs == {"root", "mid", "leaf"}
ChainParent == [d \in ChainDirs |-> CASE d = "root" -> "root" [] d = "mid" -> "root" [] OTHER -> "mid"]
ChainFiles == {"fleaf"}
ChainFileParent == [f \in ChainFiles |-> "leaf"]
ChainExtra == [d \in ChainDirs |-> IF d = "mid" THEN {"sp"} ELSE {}]
ChainMixedReused == {"root", "leaf"}
ChainMixedKeepIfEmpty == {"root", "leaf"}

ProgressNext ==
  \/ \E d \in Dirs : Admit(d)
  \/ \E d \in Dirs : ChildDirSkipped(d)
  \/ \E d \in Dirs : Secure(d)
  \/ \E d \in Dirs : Ready(d)
  \/ \E d \in Dirs : \E n \in ExtraNames[d] : ExtraKeep(d, n)
  \/ \E d \in Dirs, auth \in BOOLEAN : End(d, auth)
  \/ \E f \in Files, ok \in BOOLEAN : LeafOutcome(f, ok)
  \/ \E d \in Dirs : Reject(d)
  \/ \E d \in Dirs : Claim(d)
  \/ \E d \in Dirs : EmptyRemove(d)
  \/ \E d \in Dirs, ok \in BOOLEAN : Prune(d, ok)
  \/ \E d \in Dirs : SkipPrune(d)
  \/ \E d \in Dirs, ok \in BOOLEAN : Metadata(d, ok)
  \/ \E d \in Dirs : Commit(d)
  \/ Discover

FaultNext ==
  \E d \in Dirs : Cancel(d)

Terminated == Done \/ closing

Next ==
  \/ ProgressNext
  \/ FaultNext
  \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars /\ WF_vars(ProgressNext)

EventualTermination == <>Terminated

=============================================================================
