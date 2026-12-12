------------------- MODULE XactLossOrder -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES phase, owed, running
vars == <<phase, owed, running>>

Init ==
    /\ phase = "Open"
    /\ owed = TRUE
    /\ running = TRUE

Pause ==
    /\ phase = "Open"
    /\ phase' = "Paused"
    /\ UNCHANGED <<owed, running>>

Settle ==
    /\ phase = "Paused"
    /\ running
    /\ owed
    /\ owed' = FALSE
    /\ UNCHANGED <<phase, running>>

Rest ==
    /\ phase = "Paused"
    /\ (~owed \/ Mutation = "RestBeforeSettle")
    /\ phase' = "Resting"
    /\ running' = FALSE
    /\ UNCHANGED <<owed>>

Refuse ==
    /\ phase = "Paused"
    /\ owed
    /\ phase' = "Answered"
    /\ UNCHANGED <<owed, running>>

Finish ==
    /\ phase = "Resting"
    /\ ~owed
    /\ phase' = "Answered"
    /\ UNCHANGED <<owed, running>>

Spec == Init /\ [][Pause \/ Settle \/ Rest \/ Refuse \/ Finish]_vars
RestNeverAwaitsSettlement == ~running => ~owed
==========================================================================
