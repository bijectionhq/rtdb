--------------------------- MODULE OwnerHistoryHold ---------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES covered, floor, phase, pinned, durable, receiver
vars == <<covered, floor, phase, pinned, durable, receiver>>

Cut == 4
Init ==
    /\ covered \in BOOLEAN
    /\ floor = Cut
    /\ phase = "Unstarted"
    /\ pinned = FALSE
    /\ durable = FALSE
    /\ receiver = FALSE

Pin ==
    /\ phase = "Unstarted"
    /\ (covered \/ Mutation = "PinOutsideSelection")
    /\ floor <= Cut
    /\ pinned' = TRUE
    /\ phase' = "Prepared"
    /\ UNCHANGED <<covered, floor, durable, receiver>>

Ack ==
    /\ phase = "Prepared"
    /\ phase' = "Acknowledged"
    /\ UNCHANGED <<covered, floor, pinned, durable, receiver>>

Commit ==
    /\ phase = "Acknowledged"
    /\ phase' = "Committed"
    /\ pinned' = IF Mutation = "DropOnCommit" THEN FALSE ELSE pinned
    /\ UNCHANGED <<covered, floor, durable, receiver>>

Fold ==
    /\ phase \in {"Committed", "RecoveryCommitted"}
    /\ phase' = "Folded"
    /\ durable' = TRUE
    /\ pinned' = FALSE
    /\ UNCHANGED <<covered, floor, receiver>>

Reseat ==
    /\ phase \in {"Acknowledged", "Committed"}
    /\ phase' = IF phase = "Committed" THEN "RecoveryCommitted" ELSE "RecoveryOpen"
    /\ pinned' = FALSE
    /\ UNCHANGED <<covered, floor, durable, receiver>>

Repin ==
    /\ phase = "RecoveryOpen"
    /\ pinned' = TRUE
    /\ phase' = "Acknowledged"
    /\ UNCHANGED <<covered, floor, durable, receiver>>

Raise ==
    /\ floor = Cut
    /\ ~pinned
    /\ ~durable
    /\ (phase \notin {"RecoveryOpen", "RecoveryCommitted"} \/ Mutation = "RaiseWhileRecovering")
    /\ floor' = Cut + 1
    /\ UNCHANGED <<covered, phase, pinned, durable, receiver>>

HandOff ==
    /\ phase = "Folded"
    /\ ~receiver
    /\ receiver' = TRUE
    /\ durable' = IF Mutation = "MoveAtPlace" THEN FALSE ELSE durable
    /\ UNCHANGED <<covered, floor, phase, pinned>>

Spec == Init /\ [][Pin \/ Ack \/ Commit \/ Fold \/ Reseat \/ Repin \/ Raise \/ HandOff]_vars
HScope == (pinned \/ durable) => covered
PinBeforeTrim == phase # "Unstarted" => floor <= Cut
NoGapAtLiveSeat == phase \in {"Acknowledged", "Committed"} => pinned
HandoffKeepsGiver == receiver => durable
=============================================================================
