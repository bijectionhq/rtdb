------------------------------ MODULE XactCutoverDebt ------------------------------
CONSTANT Mutation
VARIABLES mark, ledger, source, completePrefix, checkpoint, result
vars == <<mark, ledger, source, completePrefix, checkpoint, result>>

Init ==
    /\ mark \in BOOLEAN
    /\ ledger \in BOOLEAN
    /\ source \in {"Coordinator", "AdoptedCoordinator", "OtherOwner", "KindAbsent",
                   "AdoptedKindAbsent", "Trimmed", "Unreadable"}
    /\ completePrefix \in BOOLEAN
    /\ checkpoint \in {"NoMark", "Covered", "NoFullMark", "InsufficientSuffix"}
    /\ result = "Unchecked"

Check ==
    /\ result = "Unchecked"
    /\ result' =
        CASE ~completePrefix /\ Mutation # "IgnoreIncompletePrefix" -> "Error"
          [] source = "Unreadable" -> "Error"
          [] source = "KindAbsent" -> "Refuse"
          [] source = "AdoptedKindAbsent" ->
               IF Mutation = "SkipAdopted" THEN "Checked" ELSE "Refuse"
          [] checkpoint \in {"NoFullMark", "InsufficientSuffix"}
             /\ Mutation # "TrustLegacyProjection" -> "Refuse"
          [] source = "Coordinator" -> "Checked"
          [] source = "AdoptedCoordinator" -> "Checked"
          [] Mutation = "InferFromTrim" /\ source = "Trimmed" -> "Checked"
          [] Mutation = "UseAnotherOwner" /\ source = "OtherOwner" -> "Checked"
          [] mark \/ (ledger /\ Mutation # "IgnoreLedger") -> "Refuse"
          [] OTHER -> "Checked"
    /\ UNCHANGED <<mark, ledger, source, completePrefix, checkpoint>>

Spec == Init /\ [][Check]_vars
NoCutoverWithoutDecision ==
    result = "Checked" /\ (mark \/ ledger) => source \in {"Coordinator", "AdoptedCoordinator"}
FormatFailureIsDistinct == source = "Unreadable" => result \in {"Unchecked", "Error"}
NoAdoptedLegacyCutover == source = "AdoptedKindAbsent" => result # "Checked"
CutoverRequiresInstalledPrefix == result = "Checked" => completePrefix
CutoverRequiresCheckpointDebtOpening ==
    result = "Checked" => checkpoint \in {"NoMark", "Covered"}
=============================================================================
