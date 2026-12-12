------------------------------ MODULE ShardEraseTurnFIFO ------------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Bug
VARIABLES state, ticket, arm, drain, grown, turns, cycle, ended, joint
vars == <<state, ticket, arm, drain, grown, turns, cycle, ended, joint>>

Init ==
    /\ state = "Turn"
    /\ ticket = 1 /\ arm = 2
    /\ drain = "None"
    /\ ~grown /\ ~joint
    /\ turns = 1 /\ cycle = 0 /\ ended = 0

StartResidual ==
    /\ cycle = 0 /\ drain = "None" /\ state = "Turn"
    /\ drain' = "Draining"
    /\ joint' = grown
    /\ UNCHANGED <<state, ticket, arm, grown, turns, cycle, ended>>

Grow ==
    /\ state = "Turn" /\ drain = "Draining" /\ ~grown
    /\ grown'
    /\ state' = IF Bug = "IgnoreDraining" THEN state ELSE "Parked"
    /\ UNCHANGED <<ticket, arm, drain, turns, cycle, ended, joint>>

LandResidual ==
    /\ grown /\ drain = "Draining"
    /\ drain' = "Settled"
    /\ UNCHANGED <<state, ticket, arm, grown, turns, cycle, ended, joint>>

Wake ==
    /\ state = "Parked" /\ drain = "Settled" /\ ticket < arm
    /\ state' = "Turn"
    /\ turns' = IF Bug = "ForgetPark" THEN 1 ELSE turns + 1
    /\ UNCHANGED <<ticket, arm, drain, grown, cycle, ended, joint>>

Allocate ==
    /\ state = "Turn" /\ drain = "Settled" /\ ended < 2
    /\ state' = "Granted"
    /\ UNCHANGED <<ticket, arm, drain, grown, turns, cycle, ended, joint>>

NonCommit(outcome) ==
    /\ state = "Granted"
    /\ ended' = ended + 1
    /\ IF outcome = "Void" /\ Bug = "IgnoreVoid"
       THEN /\ state' = "Turn" /\ UNCHANGED <<ticket, turns, cycle>>
       ELSE IF turns >= 3
            THEN /\ ticket' = arm + 1 /\ turns' = 0 /\ cycle' = 1 /\ state' = "Parked"
            ELSE /\ ticket' = ticket /\ turns' = turns + 1 /\ cycle' = cycle /\ state' = "Turn"
    /\ UNCHANGED <<arm, drain, grown, joint>>

StartRequested ==
    /\ (state = "Granted" \/ ticket > arm)
    /\ drain = "Settled"
    /\ (ticket > arm \/ Bug = "IgnoreGranted")
    /\ drain' = "LaterDraining"
    /\ joint' = ticket < arm
    /\ UNCHANGED <<state, ticket, arm, grown, turns, cycle, ended>>

Done ==
    /\ state = "Turn" /\ ended = 2
    /\ UNCHANGED vars

Next == StartResidual \/ Grow \/ LandResidual \/ Wake \/ Allocate \/ (\E end \in {"Refuse", "Void"}: NonCommit(end)) \/ StartRequested \/ Done
Spec == Init /\ [][Next]_vars

TurnClearOfDrain == ~(state = "Turn" /\ grown /\ drain = "Draining")
GrantedBlocksArm == ~joint
TurnBudgetSurvivesPark == ended < 2 \/ ticket > arm
========================================================================================
