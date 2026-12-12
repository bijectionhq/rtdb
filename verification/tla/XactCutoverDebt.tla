------------------------------ MODULE XactCutoverDebt ------------------------------
CONSTANT Mutation
VARIABLES mark, ledger, source, result
vars == <<mark, ledger, source, result>>

Init ==
    /\ mark \in BOOLEAN
    /\ ledger \in BOOLEAN
    /\ source \in {"Coordinator", "AdoptedCoordinator", "OtherOwner", "KindAbsent",
                   "AdoptedKindAbsent", "Trimmed", "Unreadable"}
    /\ result = "Unchecked"

Check ==
    /\ result = "Unchecked"
    /\ result' =
        CASE source = "Unreadable" -> "Error"
          [] source = "KindAbsent" -> "Refuse"
          [] source = "AdoptedKindAbsent" ->
               IF Mutation = "SkipAdopted" THEN "Checked" ELSE "Refuse"
          [] source = "Coordinator" -> "Checked"
          [] source = "AdoptedCoordinator" -> "Checked"
          [] Mutation = "InferFromTrim" /\ source = "Trimmed" -> "Checked"
          [] Mutation = "UseAnotherOwner" /\ source = "OtherOwner" -> "Checked"
          [] mark \/ (ledger /\ Mutation # "IgnoreLedger") -> "Refuse"
          [] OTHER -> "Checked"
    /\ UNCHANGED <<mark, ledger, source>>

Spec == Init /\ [][Check]_vars
NoCutoverWithoutDecision ==
    result = "Checked" /\ (mark \/ ledger) => source \in {"Coordinator", "AdoptedCoordinator"}
FormatFailureIsDistinct == source = "Unreadable" => result \in {"Unchecked", "Error"}
NoAdoptedLegacyCutover == source = "AdoptedKindAbsent" => result \in {"Unchecked", "Refuse"}
=============================================================================
