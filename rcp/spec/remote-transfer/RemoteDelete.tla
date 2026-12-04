----------------------------- MODULE RemoteDelete -----------------------------
(*
 * Destination-side safety and liveness model for remote `--delete` mirroring.
 *
 * Models multi-level directory trees with reused vs. newly-created directories,
 * traversal-only empty directory cleanup (`keep_if_empty = FALSE`), source
 * prune authorization (`DirectoryEnd.delete_authorized`), skipped-special extra
 * keep names (`DirectoryExtraKeepNames`), late child `DirectoryBegin` arriving
 * after its parent's `DirectoryEnd`, pre-`Begin` child directory skips
 * (`FileSkipped`), asynchronous leaf outcomes, directory rejections (including
 * wire-racing `DirectoryEnd(delete_authorized = TRUE)`), bottom-up error
 * propagation across directory finalization, prune-before-metadata ordering,
 * and `--fail-early` vs. collect-errors teardown (including already-claimed
 * sibling finalizers finishing concurrently after `closing` latches).
 *)
EXTENDS DirectoryLifecycle, FiniteSets, Naturals

CONSTANTS
  Dirs,             \* finite set of directory ids forming a tree rooted at Root
  Root,             \* root directory id (in Dirs)
  Parent,           \* [Dirs -> Dirs] with Parent[Root] = Root
  ReusedDirs,       \* subset of Dirs that pre-exist on destination (was_created = FALSE)
  KeepIfEmptyDirs,  \* subset of Dirs with keep_if_empty = TRUE (always includes Root)
  Files,            \* finite set of leaf entry ids (regular files / symlinks)
  FileParent,       \* [Files -> Dirs]
  ExtraNames,       \* [Dirs -> SUBSET Names] skipped-special extra keep names per dir
  FailEarly         \* BOOLEAN: abort on first error vs. collect

ASSUME
  /\ Root \in Dirs
  /\ Parent \in [Dirs -> Dirs]
  /\ Parent[Root] = Root
  /\ ReusedDirs \subseteq Dirs
  /\ Root \in KeepIfEmptyDirs
  /\ KeepIfEmptyDirs \subseteq Dirs
  /\ FileParent \in [Files -> Dirs]
  /\ FailEarly \in BOOLEAN

ChildDirs(d) == {c \in Dirs : c # Root /\ Parent[c] = d}
DirFiles(d) == {f \in Files : FileParent[f] = d}
ExpectedChildren(d) == Cardinality(ChildDirs(d)) + Cardinality(DirFiles(d))
ExpectedKeepSet(d) == ChildDirs(d) \cup DirFiles(d) \cup ExtraNames[d]

(* Ancestor relation on the finite tree rooted at Root. *)
RECURSIVE IsAncestor(_, _)
IsAncestor(a, d) ==
  IF a = d THEN TRUE
  ELSE IF d = Root THEN FALSE
  ELSE IsAncestor(a, Parent[d])

VARIABLES
  phase,          \* [Dirs -> Phases \cup {"absent", "skipped", "abandoned"}]
  wasCreated,     \* [Dirs -> BOOLEAN] determined at Secure
  sealed,         \* SUBSET Dirs
  expected,       \* [Dirs -> Nat]
  completed,      \* [Dirs -> Nat]
  srcAuthorized,  \* [Dirs -> BOOLEAN] delete_authorized received in DirectoryEnd
  keepSet,        \* [Dirs -> SUBSET AllKeepNames]
  extraReceived,  \* [Dirs -> SUBSET AllKeepNames]
  hasError,       \* [Dirs -> BOOLEAN] tracker's propagated error flag
  pruneState,     \* [Dirs -> {"none", "pruned_ok", "pruned_err", "skipped"}]
  metadataState,  \* [Dirs -> {"none", "ok", "err", "removed"}]
  fileState,      \* [Files -> {"pending", "ok", "err"}]
  discovered,     \* BOOLEAN
  rootDone,       \* BOOLEAN
  closing,        \* BOOLEAN
  \* Ground-truth fault history used exclusively by safety invariants.
  srcFaultDirs,   \* SUBSET Dirs whose End had delete_authorized = FALSE
  rejectedDirs,   \* SUBSET Dirs that were rejected
  skippedDirs,    \* SUBSET Dirs settled via pre-Begin FileSkipped
  failedLeaves,   \* SUBSET Files that settled with ok = FALSE
  pruneErrDirs,   \* SUBSET Dirs whose prune failed
  metaErrDirs     \* SUBSET Dirs whose metadata failed

vars == <<phase, wasCreated, sealed, expected, completed, srcAuthorized,
          keepSet, extraReceived, hasError, pruneState, metadataState,
          fileState, discovered, rootDone, closing,
          srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

AllKeepNames == Dirs \cup Files \cup UNION {ExtraNames[d] : d \in Dirs}

Init ==
  /\ phase = [d \in Dirs |-> "absent"]
  /\ wasCreated = [d \in Dirs |-> FALSE]
  /\ sealed = {}
  /\ expected = [d \in Dirs |-> 0]
  /\ completed = [d \in Dirs |-> 0]
  /\ srcAuthorized = [d \in Dirs |-> FALSE]
  /\ keepSet = [d \in Dirs |-> {}]
  /\ extraReceived = [d \in Dirs |-> {}]
  /\ hasError = [d \in Dirs |-> FALSE]
  /\ pruneState = [d \in Dirs |-> "none"]
  /\ metadataState = [d \in Dirs |-> "none"]
  /\ fileState = [f \in Files |-> "pending"]
  /\ discovered = FALSE
  /\ rootDone = FALSE
  /\ closing = FALSE
  /\ srcFaultDirs = {}
  /\ rejectedDirs = {}
  /\ skippedDirs = {}
  /\ failedLeaves = {}
  /\ pruneErrDirs = {}
  /\ metaErrDirs = {}

CanCharge(d) ==
  CanRecordChild(phase[d], d \in sealed, completed[d], expected[d])

(* Admit a DirectoryBegin. May arrive before or after Parent[d]'s DirectoryEnd.
   Records d in Parent[d]'s keep-set unless parent is already known fresh. *)
Admit(d) ==
  /\ ~discovered
  /\ d \in Dirs /\ phase[d] = "absent"
  /\ d = Root \/ IsPending(phase[Parent[d]]) \/ phase[Parent[d]] = "rejected"
  /\ phase' = [phase EXCEPT ![d] = "preparing"]
  /\ keepSet' =
       IF d # Root /\ IsPending(phase[Parent[d]])
          /\ ~(phase[Parent[d]] \in {"secured", "announced"} /\ wasCreated[Parent[d]])
       THEN [keepSet EXCEPT ![Parent[d]] = @ \cup {d}]
       ELSE keepSet
  /\ UNCHANGED <<wasCreated, sealed, expected, completed, srcAuthorized,
                 extraReceived, hasError, pruneState, metadataState, fileState,
                 discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Source failed to open/describe a non-root child directory before sending DirectoryBegin
   and settled its parent slot with FileSkipped(d). *)
ChildDirSkipped(d) ==
  /\ ~FailEarly
  /\ d \in Dirs /\ d # Root /\ phase[d] = "absent"
  /\ LET p == Parent[d] IN
     /\ phase[p] = "rejected" \/ CanCharge(p)
     /\ phase' = [phase EXCEPT ![d] = "skipped"]
     /\ skippedDirs' = skippedDirs \cup {d}
     /\ IF phase[p] = "rejected"
        THEN UNCHANGED <<completed, keepSet, hasError>>
        ELSE /\ completed' = [completed EXCEPT ![p] = @ + 1]
             /\ keepSet' =
                  IF ~(phase[p] \in {"secured", "announced"} /\ wasCreated[p])
                  THEN [keepSet EXCEPT ![p] = @ \cup {d}]
                  ELSE keepSet
             /\ hasError' = [hasError EXCEPT ![p] = TRUE]
  /\ UNCHANGED <<wasCreated, sealed, expected, srcAuthorized, extraReceived,
                 pruneState, metadataState, fileState, discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Complete destination directory creation/reuse. Gated on ~closing (matching
   DirectoryTracker::register_directory). Fresh directories drop their keep-set immediately. *)
Secure(d) ==
  /\ ~closing
  /\ d \in Dirs /\ phase[d] = "preparing"
  /\ d = Root \/ CanPrepareChild(phase[Parent[d]])
  /\ LET fresh == d \notin ReusedDirs IN
     /\ phase' = [phase EXCEPT ![d] = "secured"]
     /\ wasCreated' = [wasCreated EXCEPT ![d] = fresh]
     /\ keepSet' = IF fresh THEN [keepSet EXCEPT ![d] = {}] ELSE keepSet
  /\ UNCHANGED <<sealed, expected, completed, srcAuthorized,
                 extraReceived, hasError, pruneState, metadataState, fileState,
                 discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Flush DirectoryReady for d. *)
Ready(d) ==
  /\ d \in Dirs /\ phase[d] = "secured"
  /\ phase' = [phase EXCEPT ![d] = "announced"]
  /\ UNCHANGED <<wasCreated, sealed, expected, completed, srcAuthorized,
                 keepSet, extraReceived, hasError, pruneState, metadataState, fileState,
                 discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Receive one DirectoryExtraKeepNames entry before DirectoryEnd. *)
ExtraKeep(d, name) ==
  /\ ~discovered
  /\ d \in Dirs /\ name \in ExtraNames[d] /\ name \notin extraReceived[d]
  /\ d \notin sealed
  /\ IsPending(phase[d]) \/ phase[d] = "rejected"
  /\ extraReceived' = [extraReceived EXCEPT ![d] = @ \cup {name}]
  /\ keepSet' =
       IF IsPending(phase[d]) /\ ~(phase[d] \in {"secured", "announced"} /\ wasCreated[d])
       THEN [keepSet EXCEPT ![d] = @ \cup {name}]
       ELSE keepSet
  /\ UNCHANGED <<phase, wasCreated, sealed, expected, completed, srcAuthorized,
                 hasError, pruneState, metadataState, fileState,
                 discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Seal d with DirectoryEnd(expected, delete_authorized).
   Child DirectoryBegins may still arrive after End; wire-racing delete_authorized = TRUE
   for an already-rejected directory is accepted and ignored. When auth = TRUE, source has
   already emitted all ExtraNames[d]. *)
End(d, auth) ==
  /\ ~discovered
  /\ d \in Dirs /\ d \notin sealed /\ auth \in BOOLEAN
  /\ IsPending(phase[d]) \/ phase[d] = "rejected"
  /\ auth => extraReceived[d] = ExtraNames[d]
  /\ LET count == ExpectedChildren(d) IN
     /\ phase[d] = "rejected" \/ completed[d] <= count
     /\ sealed' = sealed \cup {d}
     /\ expected' = [expected EXCEPT ![d] = count]
     /\ srcAuthorized' = [srcAuthorized EXCEPT ![d] = auth]
     /\ hasError' = IF IsPending(phase[d]) /\ ~auth THEN [hasError EXCEPT ![d] = TRUE] ELSE hasError
     /\ srcFaultDirs' = IF ~auth THEN srcFaultDirs \cup {d} ELSE srcFaultDirs
  /\ UNCHANGED <<phase, wasCreated, completed, keepSet, extraReceived,
                 pruneState, metadataState, fileState, discovered, rootDone, closing,
                 rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Record a terminal leaf outcome (File, Symlink, FileUnchanged, or FileSkipped).
   Under FailEarly = TRUE, a leaf failure aborts (closing' = TRUE) without settling parent. *)
LeafOutcome(f, ok) ==
  /\ f \in Files /\ fileState[f] = "pending" /\ ok \in BOOLEAN
  /\ LET d == FileParent[f] IN
     /\ phase[d] = "rejected" \/ CanCharge(d)
     /\ fileState' = [fileState EXCEPT ![f] = IF ok THEN "ok" ELSE "err"]
     /\ failedLeaves' = IF ok THEN failedLeaves ELSE failedLeaves \cup {f}
     /\ IF phase[d] = "rejected"
        THEN UNCHANGED <<completed, keepSet, hasError, closing>>
        ELSE IF ~ok /\ FailEarly
        THEN /\ closing' = TRUE
             /\ UNCHANGED <<completed, keepSet, hasError>>
        ELSE /\ completed' = [completed EXCEPT ![d] = @ + 1]
             /\ keepSet' =
                  IF ~(phase[d] \in {"secured", "announced"} /\ wasCreated[d])
                  THEN [keepSet EXCEPT ![d] = @ \cup {f}]
                  ELSE keepSet
             /\ hasError' = IF ok THEN hasError ELSE [hasError EXCEPT ![d] = TRUE]
             /\ UNCHANGED closing
  /\ UNCHANGED <<phase, wasCreated, sealed, expected, srcAuthorized, extraReceived,
                 pruneState, metadataState, discovered, rootDone,
                 srcFaultDirs, rejectedDirs, skippedDirs, pruneErrDirs, metaErrDirs>>

(* Reject d during preparation (collect-errors mode) and settle Parent[d] with ok = FALSE.
   Under FailEarly = TRUE, preparation failure drops DirectoryAdmission's claim (Cancel(d)). *)
Reject(d) ==
  /\ ~FailEarly
  /\ d \in Dirs /\ phase[d] = "preparing"
  /\ d = Root \/ CanPrepareChild(phase[Parent[d]]) \/ phase[Parent[d]] = "rejected"
  /\ d = Root \/ phase[Parent[d]] = "rejected" \/ CanCharge(Parent[d])
  /\ phase' = [phase EXCEPT ![d] = "rejected"]
  /\ rejectedDirs' = rejectedDirs \cup {d}
  /\ IF d = Root
     THEN /\ rootDone' = TRUE
          /\ UNCHANGED <<completed, hasError>>
     ELSE IF phase[Parent[d]] = "rejected"
     THEN UNCHANGED <<rootDone, completed, hasError>>
     ELSE /\ completed' = [completed EXCEPT ![Parent[d]] = @ + 1]
          /\ hasError' = [hasError EXCEPT ![Parent[d]] = TRUE]
          /\ UNCHANGED rootDone
  /\ UNCHANGED <<wasCreated, sealed, expected, srcAuthorized, keepSet, extraReceived,
                 pruneState, metadataState, fileState, discovered, closing,
                 srcFaultDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Claim finalization once Ready, sealed, and all direct children are complete.
   Gated on ~closing (matching DirectoryTracker::claim_finalization). *)
Claim(d) ==
  /\ ~closing
  /\ d \in Dirs
  /\ CanClaimFinalization(phase[d], d \in sealed, completed[d], expected[d])
  /\ phase' = [phase EXCEPT ![d] = "finalizing"]
  /\ UNCHANGED <<wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, hasError, pruneState, metadataState, fileState,
                 discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Remove an empty freshly-created traversal-only directory (`was_created && !keep_if_empty`)
   via rmdir_at before metadata restoration. *)
EmptyRemove(d) ==
  /\ d \in Dirs /\ phase[d] = "finalizing"
  /\ wasCreated[d] /\ d \notin KeepIfEmptyDirs
  /\ pruneState[d] = "none" /\ metadataState[d] = "none"
  /\ metadataState' = [metadataState EXCEPT ![d] = "removed"]
  /\ UNCHANGED <<phase, wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, hasError, pruneState, fileState, discovered, rootDone, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* Run `--delete` pruning on a reused, source-authorized, error-free finalizing directory
   strictly before metadata restoration. Already-claimed finalizers may finish even after
   a sibling latches closing. *)
Prune(d, ok) ==
  /\ d \in Dirs /\ phase[d] = "finalizing" /\ ok \in BOOLEAN
  /\ ~wasCreated[d] /\ pruneState[d] = "none" /\ metadataState[d] = "none"
  /\ srcAuthorized[d] /\ ~hasError[d]
  /\ IF ok THEN
       /\ pruneState' = [pruneState EXCEPT ![d] = "pruned_ok"]
       /\ UNCHANGED <<phase, hasError, closing, pruneErrDirs>>
     ELSE IF FailEarly THEN
       /\ pruneState' = [pruneState EXCEPT ![d] = "pruned_err"]
       /\ pruneErrDirs' = pruneErrDirs \cup {d}
       /\ phase' = [phase EXCEPT ![d] = "abandoned"]
       /\ closing' = TRUE
       /\ UNCHANGED hasError
     ELSE
       /\ pruneState' = [pruneState EXCEPT ![d] = "pruned_err"]
       /\ pruneErrDirs' = pruneErrDirs \cup {d}
       /\ hasError' = [hasError EXCEPT ![d] = TRUE]
       /\ UNCHANGED <<phase, closing>>
  /\ UNCHANGED <<wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, metadataState, fileState, discovered, rootDone,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, metaErrDirs>>

(* Skip `--delete` pruning on a reused finalizing directory whose source authorization
   is false or whose error flag is set. *)
SkipPrune(d) ==
  /\ d \in Dirs /\ phase[d] = "finalizing"
  /\ ~wasCreated[d] /\ pruneState[d] = "none" /\ metadataState[d] = "none"
  /\ ~srcAuthorized[d] \/ hasError[d]
  /\ pruneState' = [pruneState EXCEPT ![d] = "skipped"]
  /\ UNCHANGED <<phase, wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, hasError, metadataState, fileState, discovered, rootDone,
                 closing, srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves,
                 pruneErrDirs, metaErrDirs>>

(* Restore directory metadata after pruning/skip-pruning (or directly for fresh dirs). *)
Metadata(d, ok) ==
  /\ d \in Dirs /\ phase[d] = "finalizing" /\ ok \in BOOLEAN
  /\ metadataState[d] = "none"
  /\ wasCreated[d] \/ pruneState[d] # "none"
  /\ IF ok THEN
       /\ metadataState' = [metadataState EXCEPT ![d] = "ok"]
       /\ UNCHANGED <<phase, hasError, closing, metaErrDirs>>
     ELSE IF FailEarly THEN
       /\ metadataState' = [metadataState EXCEPT ![d] = "err"]
       /\ metaErrDirs' = metaErrDirs \cup {d}
       /\ phase' = [phase EXCEPT ![d] = "abandoned"]
       /\ closing' = TRUE
       /\ UNCHANGED hasError
     ELSE
       /\ metadataState' = [metadataState EXCEPT ![d] = "err"]
       /\ metaErrDirs' = metaErrDirs \cup {d}
       /\ hasError' = [hasError EXCEPT ![d] = TRUE]
       /\ UNCHANGED <<phase, closing>>
  /\ UNCHANGED <<wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, pruneState, fileState, discovered, rootDone,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs>>

(* Commit a finalized directory and propagate its error status upward to its parent. *)
Commit(d) ==
  /\ d \in Dirs /\ phase[d] = "finalizing" /\ metadataState[d] # "none"
  /\ d = Root \/ phase[Parent[d]] = "rejected" \/ CanCharge(Parent[d])
  /\ phase' = [phase EXCEPT ![d] = "finalized"]
  /\ IF d = Root
     THEN /\ rootDone' = TRUE
          /\ UNCHANGED <<completed, hasError>>
     ELSE IF phase[Parent[d]] = "rejected"
     THEN UNCHANGED <<rootDone, completed, hasError>>
     ELSE /\ completed' = [completed EXCEPT ![Parent[d]] = @ + 1]
          /\ hasError' = IF hasError[d] THEN [hasError EXCEPT ![Parent[d]] = TRUE] ELSE hasError
          /\ UNCHANGED rootDone
  /\ UNCHANGED <<wasCreated, sealed, expected, srcAuthorized, keepSet, extraReceived,
                 pruneState, metadataState, fileState, discovered, closing,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

(* DiscoveryComplete after every active or rejected directory has been sealed and every
   direct child of a non-rejected directory has been admitted or pre-Begin skipped. *)
Discover ==
  /\ ~discovered
  /\ phase[Root] # "absent"
  /\ \A d \in Dirs :
       phase[d] = "absent" => (d # Root /\ phase[Parent[d]] \in {"absent", "skipped", "rejected"})
  /\ \A d \in Dirs :
       phase[d] \notin {"absent", "skipped"} => d \in sealed
  /\ discovered' = TRUE
  /\ UNCHANGED <<phase, wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, hasError, pruneState, metadataState, fileState, rootDone,
                 closing, srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves,
                 pruneErrDirs, metaErrDirs>>

(* Abandon an armed FinalizationClaim in preparing (DirectoryAdmission) or finalizing
   (DirectoryFinalization), latching closing = TRUE. *)
Cancel(d) ==
  /\ d \in Dirs /\ phase[d] \in {"preparing", "finalizing"}
  /\ phase' = [phase EXCEPT ![d] = "abandoned"]
  /\ closing' = TRUE
  /\ UNCHANGED <<wasCreated, sealed, expected, completed, srcAuthorized, keepSet,
                 extraReceived, hasError, pruneState, metadataState, fileState,
                 discovered, rootDone,
                 srcFaultDirs, rejectedDirs, skippedDirs, failedLeaves, pruneErrDirs, metaErrDirs>>

Done ==
  /\ discovered /\ rootDone
  /\ \A d \in Dirs : phase[d] \in {"absent", "finalized", "rejected", "skipped"}

(* Ground-truth error presence that precedes d's own prune/metadata step:
   source fault on d or any descendant, rejected/skipped dir in subtree, failed/skipped leaf
   in subtree, or prune/metadata failure in any strict descendant of d. *)
PriorSubtreeError(d) ==
  \/ \E x \in Dirs : IsAncestor(d, x) /\ x \in (srcFaultDirs \cup rejectedDirs \cup skippedDirs)
  \/ \E x \in Dirs : x # d /\ IsAncestor(d, x) /\ x \in (pruneErrDirs \cup metaErrDirs)
  \/ \E f \in failedLeaves : IsAncestor(d, FileParent[f])

(* Ground-truth error presence anywhere in directory d's subtree (including d's own
   prune and metadata outcomes). *)
SubtreeHasError(d) ==
  PriorSubtreeError(d) \/ d \in (pruneErrDirs \cup metaErrDirs)

(* ---- Safety Invariants ---- *)

TypeOK ==
  /\ phase \in [Dirs -> {"absent", "preparing", "secured", "announced",
                         "finalizing", "finalized", "rejected", "skipped", "abandoned"}]
  /\ wasCreated \in [Dirs -> BOOLEAN]
  /\ sealed \subseteq Dirs
  /\ expected \in [Dirs -> Nat]
  /\ completed \in [Dirs -> Nat]
  /\ srcAuthorized \in [Dirs -> BOOLEAN]
  /\ keepSet \in [Dirs -> SUBSET AllKeepNames]
  /\ extraReceived \in [Dirs -> SUBSET AllKeepNames]
  /\ hasError \in [Dirs -> BOOLEAN]
  /\ pruneState \in [Dirs -> {"none", "pruned_ok", "pruned_err", "skipped"}]
  /\ metadataState \in [Dirs -> {"none", "ok", "err", "removed"}]
  /\ fileState \in [Files -> {"pending", "ok", "err"}]
  /\ discovered \in BOOLEAN
  /\ rootDone \in BOOLEAN
  /\ closing \in BOOLEAN

NoPruneOnFreshDir ==
  \A d \in Dirs : wasCreated[d] => pruneState[d] = "none"

NoPruneWithoutSourceAuth ==
  \A d \in Dirs : pruneState[d] \in {"pruned_ok", "pruned_err"} => srcAuthorized[d]

(* Core `--delete` safety theorem: pruning NEVER executes on any directory if source
   failed authorization OR any leaf/descendant error occurred anywhere in its subtree.
   (d's own metadata failure runs after d's prune and blocks every strict ancestor of d.) *)
NoPruneAfterError ==
  \A d \in Dirs :
    pruneState[d] \in {"pruned_ok", "pruned_err"} => ~PriorSubtreeError(d)

(* Every direct child dir, direct leaf, and skipped-special extra name is in keepSet when pruning runs. *)
KeepSetCompleteAtPrune ==
  \A d \in Dirs :
    pruneState[d] \in {"pruned_ok", "pruned_err"} => ExpectedKeepSet(d) \subseteq keepSet[d]

(* On reused directories, pruning or skip-pruning always finishes before metadata restoration. *)
PruneBeforeMetadata ==
  \A d \in Dirs :
    (~wasCreated[d] /\ metadataState[d] # "none") => pruneState[d] # "none"

(* Once a directory commits, its hasError flag matches exact subtree ground truth. *)
ErrorPropagationSoundness ==
  \A d \in Dirs :
    phase[d] = "finalized" => (hasError[d] = SubtreeHasError(d))

DeleteSafety ==
  /\ TypeOK
  /\ NoPruneOnFreshDir
  /\ NoPruneWithoutSourceAuth
  /\ NoPruneAfterError
  /\ KeepSetCompleteAtPrune
  /\ PruneBeforeMetadata
  /\ ErrorPropagationSoundness

=============================================================================
