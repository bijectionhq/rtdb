---------------------------- MODULE XactTakeParking ----------------------------
CONSTANT Mutation
VARIABLES held, intake, gated, guardIntake, granted
vars == <<held, intake, gated, guardIntake, granted>>

Init ==
    /\ held \in BOOLEAN
    /\ intake \in {"Running", "Quiescing", "Resting"}
    /\ guardIntake \in {"Running", "Quiescing", "Resting"}
    /\ gated \in BOOLEAN
    /\ granted = FALSE

Ready == ~held /\ intake = "Running" /\ ~gated /\ guardIntake = "Running"

Ask ==
    /\ ~granted
    /\ granted' = ((~held \/ Mutation = "IgnoreHold")
                 /\ (intake = "Running" \/ Mutation = "IgnoreIntake")
                 /\ (~gated \/ Mutation = "IgnoreGate")
                 /\ (guardIntake = "Running" \/ Mutation = "IgnoreGuardIntake"))
    /\ UNCHANGED <<held, intake, gated, guardIntake>>

CompleteObligations ==
    /\ ~Ready
    /\ held' = FALSE
    /\ intake' = "Running"
    /\ gated' = FALSE
    /\ guardIntake' = "Running"
    /\ UNCHANGED granted

Spec == Init /\ [][Ask \/ CompleteObligations]_vars /\ WF_vars(Ask) /\ WF_vars(CompleteObligations)
GrantRequiresReadiness == granted => Ready
EventuallyGranted == <>granted
=============================================================================
