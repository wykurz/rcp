-------------------------- MODULE FileAccountingMC --------------------------
EXTENDS FileAccounting

SiblingSizes ==
  [f \in {"empty", "small", "large"} |-> CASE f = "empty" -> 0 [] f = "small" -> 3 [] OTHER -> 10]

Progress == (\E f \in Files, m \in BOOLEAN, c \in BOOLEAN : FileResult(f, m, c)) \/ FinishCopy
Next == Progress \/ (finished /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)
EventualCompletion == <>finished

=============================================================================
