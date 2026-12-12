------------------- MODULE XactLossFloorBeforeSeal -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES known, bound, floor, tieFirst, barrier, verified, sealed
vars == <<known, bound, floor, tieFirst, barrier, verified, sealed>>

Init ==
    /\ known \in BOOLEAN
    /\ bound \in 4..6
    /\ floor \in 3..5
    /\ tieFirst \in 3..bound
    /\ ~barrier
    /\ ~verified
    /\ ~sealed

PublishIntent ==
    /\ ~barrier
    /\ barrier' = TRUE
    /\ UNCHANGED <<known, bound, floor, tieFirst, verified, sealed>>

Preflight ==
    /\ ~verified
    /\ (barrier \/ Mutation = "ReadBeforeBarrier")
    /\ (known \/ Mutation = "TrustMissingTime")
    /\ (IF Mutation = "SkipTie" THEN bound > floor ELSE tieFirst > floor)
    /\ verified' = TRUE
    /\ UNCHANGED <<known, bound, floor, tieFirst, barrier, sealed>>

Seal ==
    /\ ~sealed
    /\ (verified \/ Mutation = "SealBeforePreflight")
    /\ sealed' = TRUE
    /\ UNCHANGED <<known, bound, floor, tieFirst, barrier, verified>>

Next == PublishIntent \/ Preflight \/ Seal
Spec == Init /\ [][Next]_vars

PreflightRequiresBarrier == verified => barrier
SealRequiresPreflight == sealed => verified
SealRequiresKnownTime == sealed => known
SealRespectsHistoryFloor == sealed => tieFirst - 1 >= floor
==========================================================================
