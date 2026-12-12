---------------------------- MODULE XactTakeParking ----------------------------
CONSTANT Mutation
VARIABLES held, intake, gated, granted
vars == <<held, intake, gated, granted>>

Init ==
    /\ held \in BOOLEAN
    /\ intake \in {"Running", "Quiescing", "Resting"}
    /\ gated \in BOOLEAN
    /\ granted = FALSE

Ready == ~held /\ intake = "Running" /\ ~gated

Ask ==
    /\ ~granted
    /\ granted' = ((~held \/ Mutation = "IgnoreHold")
                 /\ (intake = "Running" \/ Mutation = "IgnoreIntake")
                 /\ (~gated \/ Mutation = "IgnoreGate"))
    /\ UNCHANGED <<held, intake, gated>>

CompleteObligations ==
    /\ ~Ready
    /\ held' = FALSE
    /\ intake' = "Running"
    /\ gated' = FALSE
    /\ UNCHANGED granted

Spec == Init /\ [][Ask \/ CompleteObligations]_vars /\ WF_vars(Ask) /\ WF_vars(CompleteObligations)
GrantRequiresReadiness == granted => Ready
EventuallyGranted == <>granted
=============================================================================
