------------------------------ MODULE XactRest ------------------------------
CONSTANT Mutation
VARIABLES phase, decision, acknowledged, live, probe
vars == <<phase, decision, acknowledged, live, probe>>

Init ==
    /\ phase = "Intake"
    /\ decision = "Pending"
    /\ acknowledged = FALSE
    /\ live \in BOOLEAN
    /\ probe = "Idle"

Halt ==
    /\ phase = "Intake"
    /\ phase' = "Quiescing"
    /\ UNCHANGED <<decision, acknowledged, live, probe>>

Obligation ==
    /\ phase = "Quiescing"
    /\ Mutation # "StopObligations"
    /\ live /\ ~acknowledged
    /\ acknowledged' = TRUE
    /\ UNCHANGED <<phase, decision, live, probe>>

Commit ==
    /\ phase = "Quiescing"
    /\ decision = "Pending"
    /\ acknowledged
    /\ decision' = "Commit"
    /\ UNCHANGED <<phase, acknowledged, live, probe>>

X8 ==
    /\ phase = "Quiescing"
    /\ decision = "Pending"
    /\ ~acknowledged
    /\ (~live \/ Mutation = "RefuseAtHalt")
    /\ decision' = "Refuse"
    /\ UNCHANGED <<phase, acknowledged, live, probe>>

Sample ==
    /\ phase # "Resting"
    /\ probe = "Idle"
    /\ probe' = "Detecting"
    /\ UNCHANGED <<phase, decision, acknowledged, live>>

Take ==
    /\ phase = "Quiescing"
    /\ decision # "Pending"
    /\ phase' = "Resting"
    /\ probe' = IF Mutation = "CountRestAsSilence" THEN probe ELSE "Idle"
    /\ UNCHANGED <<decision, acknowledged, live>>

Next == Halt \/ Obligation \/ Commit \/ X8 \/ Sample \/ Take
Spec == Init /\ [][Next]_vars /\ WF_vars(Obligation) /\ WF_vars(Commit) /\ WF_vars(X8) /\ WF_vars(Take)
RestTerminates == (phase = "Quiescing") ~> (phase = "Resting")
NoRefusalWithLiveParties == live => decision # "Refuse"
TakesAfterDecision == phase = "Resting" => decision # "Pending"
ProbeDoesNotCrossRest == phase = "Resting" => probe = "Idle"
=============================================================================
