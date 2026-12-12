------------------------------ MODULE XactLossCut ------------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES lostHolder, lostCoordinator, floor, tie, cut, verdict
vars == <<lostHolder, lostCoordinator, floor, tie, cut, verdict>>

Init ==
    /\ lostHolder \in {0, 7}
    /\ lostCoordinator \in {0, 8}
    /\ floor \in {0, 6, 8}
    /\ tie \in 0..1
    /\ cut = 0
    /\ verdict = "Unchecked"

Min(a, b) == IF a < b THEN a ELSE b

Plan ==
    /\ verdict = "Unchecked"
    /\ LET l == IF lostHolder = 0 \/ Mutation = "IgnoreLostHolder" THEN 10 ELSE lostHolder - 1
           c == IF lostCoordinator = 0 \/ Mutation = "IgnoreLostCoordinator" THEN 10 ELSE lostCoordinator - 1
       IN cut' = Min(l, c) - tie
    /\ verdict' = IF cut' < floor /\ Mutation # "IgnoreFloor" THEN "Refused" ELSE "Accepted"
    /\ UNCHANGED <<lostHolder, lostCoordinator, floor, tie>>

Spec == Init /\ [][Plan]_vars
CutAtomic ==
    verdict = "Accepted" =>
        /\ lostHolder = 0 \/ cut < lostHolder
        /\ lostCoordinator = 0 \/ cut < lostCoordinator
RespectsFloor == verdict = "Accepted" => cut >= floor
=============================================================================
