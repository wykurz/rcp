--------------------------- MODULE DeleteRetryMC ----------------------------
EXTENDS DeleteRetry

FixtureSizes == [f \in Files |-> CASE f = "child/a" -> 2 [] f = "child/b" -> 5
                                      [] f = AncestorExtra -> 9 [] OTHER -> 13]

ProgressNext == (\E f \in Candidates : Unlink(f, TRUE)) \/ FinishRun
FaultNext == \E f \in Candidates : Unlink(f, FALSE)
Next == ProgressNext \/ FaultNext \/ (runsFinished = 2 /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(ProgressNext)
EventualCompletion == <>(runsFinished = 2)

=============================================================================
