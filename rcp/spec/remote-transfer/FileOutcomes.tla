---------------------------- MODULE FileOutcomes ----------------------------
(* After successful payload writes, metadata and close both contribute to the
   transfer result. A clean close commits the file and its full logical size
   even if metadata failed. The wire observer sees only the leaf settlement,
   which can also describe a write failure after the payload was consumed. *)
WrittenFileResult(metadataOK, closeOK) ==
  [leaf |-> IF metadataOK /\ closeOK THEN "ok" ELSE "recoverable_err", copied |-> closeOK]

RegularFileOutcomes == {WrittenFileResult(m, c).leaf : m \in BOOLEAN, c \in BOOLEAN}

=============================================================================
