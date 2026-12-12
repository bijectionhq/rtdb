------------------- MODULE XactHoldDead -------------------
CONSTANT Mutation
VARIABLES barrier, acked, dead, outcome
vars == <<barrier, acked, dead, outcome>>

Init ==
    /\ ~barrier
    /\ ~acked
    /\ ~dead
    /\ outcome = "Open"

Acknowledge ==
    /\ outcome = "Open"
    /\ ~acked
    /\ (~dead \/ Mutation = "AcceptLate")
    /\ acked' = TRUE
    /\ UNCHANGED <<barrier, dead, outcome>>

Barrier ==
    /\ ~barrier
    /\ barrier' = TRUE
    /\ dead' = (outcome = "Open" /\ (~acked \/ Mutation = "KillAcknowledged"))
    /\ UNCHANGED <<acked, outcome>>

Commit ==
    /\ outcome = "Open"
    /\ ((acked /\ ~dead) \/ (dead /\ Mutation = "GrantDeadCommit"))
    /\ outcome' = "Commit"
    /\ UNCHANGED <<barrier, acked, dead>>

Refuse ==
    /\ outcome = "Open"
    /\ dead
    /\ outcome' = "Refuse"
    /\ UNCHANGED <<barrier, acked, dead>>

Spec == Init /\ [][Acknowledge \/ Barrier \/ Commit \/ Refuse]_vars
DeadNeverAcknowledged == dead => ~acked
CommitRequiresLiveAcknowledgement == outcome = "Commit" => acked /\ ~dead
==========================================================================
