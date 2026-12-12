------------------- MODULE XactFloorFixedPoint -------------------
EXTENDS Integers, FiniteSets
CONSTANT Mutation
VARIABLES requested, owed, candidate, published, retained
vars == <<requested, owed, candidate, published, retained>>

BatchVersions == {1, 2, 4, 5, 7, 8}
BatchTime(v) == CASE v = 1 -> 10
                  [] v \in {2, 4} -> 20
                  [] v = 5 -> 30
                  [] v = 7 -> 40
                  [] OTHER -> 50
Min(versions) == CHOOSE x \in versions : \A v \in versions : x <= v
Max(versions) == CHOOSE x \in versions : \A v \in versions : x >= v
Snap(v, versions) ==
    LET prefix == {b \in versions : b <= v}
        t == IF prefix = {} THEN 0 ELSE BatchTime(Max(prefix))
        tied == {b \in versions : BatchTime(b) = t}
    IN IF \E b \in tied : b > v THEN Min(tied) - 1 ELSE v
Surviving(v) == IF v \in {5, 6} THEN 4 ELSE v
Normal(v) == Surviving(Snap(v, BatchVersions))
Observed(v) ==
    LET versions == IF Mutation = "IgnoreMergedGiver" THEN BatchVersions \ {4} ELSE BatchVersions
        snapped == IF Mutation = "IgnoreTie" THEN v ELSE Snap(v, versions)
    IN IF Mutation = "IgnoreUndo" THEN snapped ELSE Surviving(snapped)
Cap(v, x) == IF x = 0 \/ v < x THEN v ELSE x - 1

Init ==
    /\ requested \in 2..8
    /\ owed \in {0, 3, 5, 7}
    /\ candidate = IF Mutation = "IgnoreOpenXact" THEN requested ELSE Cap(requested, owed)
    /\ ~published
    /\ retained

Normalise ==
    /\ ~published
    /\ Observed(candidate) < candidate
    /\ candidate' = Observed(candidate)
    /\ UNCHANGED <<requested, owed, published, retained>>

Publish ==
    /\ ~published
    /\ (Observed(candidate) = candidate \/ Mutation = "BypassLiveSelection")
    /\ published' = TRUE
    /\ candidate' = IF Mutation = "BypassLiveSelection" THEN requested ELSE candidate
    /\ UNCHANGED <<requested, owed, retained>>

CollectGiver ==
    /\ retained
    /\ ((published /\ candidate >= 5) \/ Mutation = "DisposeBeforeFloor")
    /\ retained' = FALSE
    /\ UNCHANGED <<requested, owed, candidate, published>>

Spec == Init /\ [][Normalise \/ Publish \/ CollectGiver]_vars
FloorFixedPoint == published => Normal(candidate) = candidate
FloorBelowOpenXact == (published /\ owed # 0) => candidate < owed
LiveRaiseUsesSelection == FloorFixedPoint /\ FloorBelowOpenXact
KeepMergedUntilFloor == ~retained => (published /\ candidate >= 5)
ClampAt(asked, capped, effective) ==
    IF effective < capped THEN "TieGroup"
    ELSE IF capped < asked THEN "OpenXact"
    ELSE "None"
Receipt ==
    [requested |-> requested,
     raisedTo |-> IF Mutation = "ReportRequested" THEN requested ELSE candidate,
     clamp |-> ClampAt(requested, Cap(requested, owed), candidate),
     accepted |-> ~(Mutation = "RefuseClamp" /\ candidate < requested)]
ReceiptNamesBindingClamp ==
    published =>
        /\ Receipt.accepted
        /\ Receipt.requested = requested
        /\ Receipt.raisedTo = candidate
        /\ (candidate < requested => Receipt.clamp # "None")
==========================================================================
