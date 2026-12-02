-------------------------- MODULE DirectoryLifecycle ------------------------
EXTENDS Naturals

(* Tracker guards shared by the transfer model and destination-local traces.
   "preparing" starts at admission and includes waiting for the parent's
   creation. "secured" publishes the descriptor before Ready can flush. *)

IsPending(phase) == phase \in {"preparing", "secured", "announced"}

CanPrepareChild(phase) == phase \in {"secured", "announced"}

(* An abandoned claim still occupies the tracker's Finalizing record. The
   distinction records that its owner has failed or been cancelled. *)
IsClaimed(phase) == phase \in {"finalizing", "abandoned"}

IsSecured(phase) == phase \in {"secured", "announced", "finalized"} \/ IsClaimed(phase)

CanRecordChild(phase, sealed, completed, expected) ==
  /\ IsPending(phase)
  /\ ~sealed \/ completed < expected

CanClaimFinalization(phase, sealed, completed, expected) ==
  /\ phase = "announced"
  /\ sealed
  /\ completed = expected

=============================================================================
