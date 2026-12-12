------------------- MODULE XactLossFloorBeforeSeal -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, verified, sealed
vars == <<bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, verified, sealed>>

Normal(v) == IF v \in {2, 4, 6} THEN v - 1 ELSE v
Cap(v, x) == IF v < x THEN v ELSE x - 1

Init ==
    /\ bound \in 1..7
    /\ target \in 3..7
    /\ open \in {4, 8}
    /\ holderDebt \in {2, 8}
    /\ joinedTime \in 1..8
    /\ floor = 0
    /\ ~barrier
    /\ ~survivorReported
    /\ ~verified
    /\ ~sealed

InstallFloor ==
    /\ floor = 0
    /\ ~barrier
    /\ LET capped == IF Mutation = "IgnoreOpenXact" THEN target ELSE Cap(target, open)
       IN floor' = IF Mutation = "SkipFixedPoint" THEN capped ELSE Normal(capped)
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, barrier, survivorReported, verified, sealed>>

PublishIntent ==
    /\ ~barrier
    /\ floor # 0
    /\ barrier' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, survivorReported, verified, sealed>>

SurvivorRegisters ==
    /\ ~survivorReported
    /\ survivorReported' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, barrier, verified, sealed>>

Preflight ==
    /\ ~verified
    /\ floor # 0
    /\ (barrier \/ Mutation = "ReadBeforeBarrier")
    /\ (survivorReported \/ Mutation = "ReadBeforeSurvivor")
    /\ (bound >= floor \/ Mutation = "SkipFloor")
    /\ (holderDebt > floor \/ Mutation = "IgnoreLostHolderDebt")
    /\ (joinedTime >= floor \/ Mutation = "SkipJoinedTime")
    /\ (Mutation # "RequireAboveFloor" \/ bound > floor)
    /\ verified' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, sealed>>

Seal ==
    /\ ~sealed
    /\ (verified \/ Mutation = "SealBeforePreflight")
    /\ sealed' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, verified>>

Next == InstallFloor \/ PublishIntent \/ SurvivorRegisters \/ Preflight \/ Seal
Spec == Init /\ [][Next]_vars

FloorFixedPoint == Normal(floor) = floor
FloorBelowOpenXact == floor < open
PreflightRequiresBarrier == verified => barrier
PreflightRequiresSurvivor == verified => survivorReported
SealRequiresPreflight == sealed => verified
SealRespectsHistoryFloor == sealed => Normal(bound) >= floor
SealRespectsJoinedTime == sealed => joinedTime >= floor
SealRespectsLostHolderDebt == sealed => floor < holderDebt
PreflightAcceptsTheExactFloor ==
    (barrier /\ survivorReported /\ ~verified /\ bound = floor /\ floor < holderDebt /\ floor <= joinedTime)
    => ENABLED Preflight
==========================================================================
