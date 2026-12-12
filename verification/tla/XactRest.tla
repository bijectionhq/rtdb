------------------------------ MODULE XactRest ------------------------------
CONSTANT Mutation
VARIABLES phase, decision, acknowledged, live
vars == <<phase, decision, acknowledged, live>>

Init ==
    /\ phase = "Intake"
    /\ decision = "Pending"
    /\ acknowledged = FALSE
    /\ live \in BOOLEAN

Halt ==
    /\ phase = "Intake"
    /\ phase' = "Quiescing"
    /\ UNCHANGED <<decision, acknowledged, live>>

Obligation ==
    /\ phase = "Quiescing"
    /\ Mutation # "StopObligations"
    /\ live /\ ~acknowledged
    /\ acknowledged' = TRUE
    /\ UNCHANGED <<phase, decision, live>>

Commit ==
    /\ phase = "Quiescing"
    /\ decision = "Pending"
    /\ acknowledged
    /\ decision' = "Commit"
    /\ UNCHANGED <<phase, acknowledged, live>>

X8 ==
    /\ phase = "Quiescing"
    /\ decision = "Pending"
    /\ ~acknowledged
    /\ (~live \/ Mutation = "RefuseAtHalt")
    /\ decision' = "Refuse"
    /\ UNCHANGED <<phase, acknowledged, live>>

Take ==
    /\ phase = "Quiescing"
    /\ decision # "Pending"
    /\ phase' = "Resting"
    /\ UNCHANGED <<decision, acknowledged, live>>

Next == Halt \/ Obligation \/ Commit \/ X8 \/ Take
Spec == Init /\ [][Next]_vars /\ WF_vars(Obligation) /\ WF_vars(Commit) /\ WF_vars(X8) /\ WF_vars(Take)
RestTerminates == (phase = "Quiescing") ~> (phase = "Resting")
NoRefusalWithLiveParties == live => decision # "Refuse"
TakesAfterDecision == phase = "Resting" => decision # "Pending"
=============================================================================
