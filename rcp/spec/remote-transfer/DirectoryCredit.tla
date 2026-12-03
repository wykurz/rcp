--------------------------- MODULE DirectoryCredit ---------------------------
EXTENDS Naturals, FiniteSets

(* Successful source directory lifetimes. Acquisition charges the actual pool
   before the scanner opens the directory or registers its Begin. The last
   local descriptor and the registry's peer obligation can disappear in either
   order. Neither observation returns capacity until the permit itself drops. *)
CONSTANTS Dirs, RootDir, Parent, NormalLimit, ReserveLimit, FileParent, Dereference
VARIABLES acquiredAs, descriptorsClosed, releaseReceived, returned, waiter

creditVars == <<acquiredAs, descriptorsClosed, releaseReceived, returned, waiter>>
Acquired == {d \in Dirs : acquiredAs[d] # "none"}
Held(class) == {d \in Acquired \ returned : acquiredAs[d] = class}

CreditInit ==
  /\ acquiredAs = [d \in Dirs |-> "none"]
  /\ descriptorsClosed = {} /\ releaseReceived = {} /\ returned = {} /\ waiter = {}

InReserve(d) == IF d = RootDir THEN FALSE ELSE acquiredAs[Parent[d]] = "Reserve"
CanUseParent(p) == p \in Acquired \ returned /\ (Dereference \/ p \notin descriptorsClosed)

AcquireDirectory(d, class) ==
  /\ d \in Dirs \ Acquired /\ waiter \subseteq {d}
  /\ IF d = RootDir THEN TRUE ELSE CanUseParent(Parent[d])
  /\ CASE class = "Normal" ->
            ~InReserve(d) /\ Cardinality(Held("Normal")) < NormalLimit
       [] class = "Reserve" ->
            /\ d # RootDir /\ Cardinality(Held("Reserve")) < ReserveLimit
            /\ InReserve(d) \/ Held("Reserve") = {}
       [] OTHER -> FALSE
  /\ acquiredAs' = [acquiredAs EXCEPT ![d] = class]
  /\ waiter' = {} /\ UNCHANGED <<descriptorsClosed, releaseReceived, returned>>

(* An inline continuation waits for an occupied reserve level. At maximum
   nesting depth the scanner reports a depth error without waiting. *)
RECURSIVE ReservedDepth(_)
ReservedDepth(d) == IF InReserve(d) THEN 1 + ReservedDepth(Parent[d]) ELSE 0

WaitDirectory(d) ==
  /\ d \in Dirs \ Acquired /\ waiter = {}
  /\ InReserve(d) /\ CanUseParent(Parent[d]) /\ ReservedDepth(d) < ReserveLimit
  /\ Cardinality(Held("Reserve")) = ReserveLimit
  /\ waiter' = {d} /\ UNCHANGED <<acquiredAs, descriptorsClosed, releaseReceived, returned>>

CanAdmitFile(e) == FileParent[e] = "NONE" \/ CanUseParent(FileParent[e])

DropDescriptors(d, activeJobs) ==
  /\ d \in Acquired \ descriptorsClosed
  /\ Dereference \/ (\A e \in activeJobs : FileParent[e] # d)
  /\ descriptorsClosed' = descriptorsClosed \cup {d}
  /\ UNCHANGED <<acquiredAs, releaseReceived, returned, waiter>>

ReceiveRelease(d) ==
  /\ d \in Acquired \ releaseReceived
  /\ releaseReceived' = releaseReceived \cup {d}
  /\ UNCHANGED <<acquiredAs, descriptorsClosed, returned, waiter>>

ReturnDirectory(d) ==
  /\ d \in (descriptorsClosed \cap releaseReceived) \ returned
  /\ returned' = returned \cup {d}
  /\ UNCHANGED <<acquiredAs, descriptorsClosed, releaseReceived, waiter>>

(* Cancelling the scanner drops its continuation. Registry destruction can
   then dispose of locally closed lifetimes without a reply from the peer.
   These disposals never become usable capacity in a running copy. *)
CancelDirectoryWait ==
  /\ waiter # {} /\ waiter' = {}
  /\ UNCHANGED <<acquiredAs, descriptorsClosed, releaseReceived, returned>>

DiscardDirectory(d, discarded) ==
  /\ d \in descriptorsClosed \ (returned \cup discarded)
  /\ discarded' = discarded \cup {d}
  /\ UNCHANGED creditVars

(* After this workload loses a sibling's release, the acquired sibling keeps
   its completed file and the waiting sibling never starts. The replay and
   exhaustive model supply their own observations of those file outcomes. *)
SafeAfterDisconnect(discarded, interrupted, files, copied, untouched, done) ==
  LET siblings == {FileParent[e] : e \in files} IN
  /\ discarded \subseteq descriptorsClosed \ returned
  /\ interrupted =>
       /\ ~done /\ Cardinality(copied) = 1
       /\ copied = {e \in files : FileParent[e] \in Acquired}
       /\ untouched = files \ copied
       /\ Cardinality(Acquired \cap siblings) = 1 /\ releaseReceived \cap siblings = {}

DirectoryCreditSafety ==
  /\ acquiredAs \in [Dirs -> {"none", "Normal", "Reserve"}]
  /\ descriptorsClosed \cup releaseReceived \subseteq Acquired
  /\ returned \subseteq descriptorsClosed \cap releaseReceived
  /\ waiter \subseteq Dirs \ Acquired /\ Cardinality(waiter) <= 1
  /\ Cardinality(Held("Normal")) <= NormalLimit
  /\ Cardinality(Held("Reserve")) <= ReserveLimit

(* In the two-slot sibling workload one permit belongs to the parent and one
   to an ended sibling. Returning that sibling's permit is the only way the
   waiting continuation can enter its directory. *)
HasFileIn(d, activeJobs) == \E e \in activeJobs : FileParent[e] = d

SiblingBlockers(mode, ended, activeJobs) ==
  {b \in Held("Reserve") \cap ended :
    /\ Cardinality(Held("Normal")) = NormalLimit
    /\ Cardinality(Held("Reserve")) = ReserveLimit
    /\ \E w \in waiter :
         /\ b # RootDir /\ Parent[b] = Parent[w]
         /\ Held("Reserve") = {Parent[w], b}
    /\ CASE mode = "local" -> /\ b \in releaseReceived \ descriptorsClosed /\ ~Dereference
                              /\ HasFileIn(b, activeJobs)
         [] mode = "peer"  -> b \in descriptorsClosed \ releaseReceived
         [] mode = "path"  -> /\ b \in descriptorsClosed \ releaseReceived /\ Dereference
                              /\ HasFileIn(b, activeJobs)
         [] OTHER -> FALSE}

=============================================================================
