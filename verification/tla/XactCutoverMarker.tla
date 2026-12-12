------------------- MODULE XactCutoverMarker -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES prepared, headerStream, headerTime, recordTime, at, marker
vars == <<prepared, headerStream, headerTime, recordTime, at, marker>>

Init ==
    /\ prepared \in BOOLEAN
    /\ headerStream \in {"Home", "Control", "Owner"}
    /\ headerTime \in {0, 10, 11}
    /\ recordTime = 10
    /\ at = 4
    /\ marker = <<0, 0>>

Fold ==
    /\ (prepared \/ Mutation = "BeforePrepare")
    /\ (headerStream = "Home" \/ Mutation = "FromControl")
    /\ (headerTime = recordTime \/ Mutation = "IgnoreTime")
    /\ (marker = <<0, 0>> \/ Mutation = "MoveMarker")
    /\ marker' = <<at, recordTime>>
    /\ at' = at + 1
    /\ UNCHANGED <<prepared, headerStream, headerTime, recordTime>>

Spec == Init /\ [][Fold]_vars
MarkerRequiresPrepare == marker # <<0, 0>> => prepared
MarkerAuthenticatesHomeTime == marker # <<0, 0>> => (headerStream = "Home" /\ headerTime = recordTime)
MarkerKeepsItsCoordinate == marker # <<0, 0>> => marker = <<4, 10>>
==========================================================================
