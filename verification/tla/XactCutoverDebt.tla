------------------------------ MODULE XactCutoverDebt ------------------------------
CONSTANT Mutation
VARIABLES mark, ledger, source, result
vars == <<mark, ledger, source, result>>

Init ==
    /\ mark \in BOOLEAN
    /\ ledger \in BOOLEAN
    /\ source \in {"Coordinator", "OtherOwner", "KindAbsent", "Trimmed", "Unreadable"}
    /\ result = "Unchecked"

Check ==
    /\ result = "Unchecked"
    /\ result' =
        CASE source = "Unreadable" -> "Error"
          [] source = "KindAbsent" -> "Refuse"
          [] source = "Coordinator" -> "Checked"
          [] Mutation = "InferFromTrim" /\ source = "Trimmed" -> "Checked"
          [] Mutation = "UseAnotherOwner" /\ source = "OtherOwner" -> "Checked"
          [] mark \/ (ledger /\ Mutation # "IgnoreLedger") -> "Refuse"
          [] OTHER -> "Checked"
    /\ UNCHANGED <<mark, ledger, source>>

Spec == Init /\ [][Check]_vars
NoCutoverWithoutDecision == result = "Checked" /\ (mark \/ ledger) => source = "Coordinator"
FormatFailureIsDistinct == source = "Unreadable" => result \in {"Unchecked", "Error"}
=============================================================================
