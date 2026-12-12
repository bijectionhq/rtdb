---------------------------- MODULE OwnerReadLease ----------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES covered, epoch, floor, held, heldEpoch
vars == <<covered, epoch, floor, held, heldEpoch>>

Cut == 4
Init ==
    /\ covered \in BOOLEAN
    /\ epoch = 1
    /\ floor = Cut
    /\ held = FALSE
    /\ heldEpoch = 0

Take ==
    /\ ~held
    /\ floor <= Cut
    /\ (covered \/ Mutation = "PinOutsideSelection")
    /\ held' = TRUE
    /\ heldEpoch' = epoch
    /\ UNCHANGED <<covered, epoch, floor>>

Trim ==
    /\ floor = Cut
    /\ (~held \/ Mutation = "TrimPastPin")
    /\ floor' = Cut + 1
    /\ UNCHANGED <<covered, epoch, held, heldEpoch>>

Reseat ==
    /\ epoch = 1
    /\ epoch' = 2
    /\ held' = FALSE
    /\ UNCHANGED <<covered, floor, heldEpoch>>

Renew ==
    /\ heldEpoch # 0
    /\ ((held /\ epoch = heldEpoch) \/ Mutation = "RenewOnSuccessor")
    /\ held' = TRUE
    /\ UNCHANGED <<covered, epoch, floor, heldEpoch>>

Release ==
    /\ held
    /\ held' = FALSE
    /\ UNCHANGED <<covered, epoch, floor, heldEpoch>>

Spec == Init /\ [][Take \/ Trim \/ Reseat \/ Renew \/ Release]_vars
OnlyCoveredOwnerPins == held => covered
TrimRespectsPin == held => floor <= Cut
LeaseBelongsToSeat == held => epoch = heldEpoch
=============================================================================
