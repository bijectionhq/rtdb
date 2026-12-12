--------------------------- MODULE XactCutoverReadPrefix ---------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES selected, scanned, sealed, admitted
vars == <<selected, scanned, sealed, admitted>>

Legacy == 2
Latest == 3

Init ==
    /\ selected \in 1..Latest
    /\ sealed \in BOOLEAN
    /\ scanned = -1
    /\ admitted = FALSE

Scan ==
    /\ scanned = -1
    /\ scanned' = CASE Mutation = "Latest" -> Latest
                   [] Mutation = "SkipSealed" /\ sealed -> 0
                   [] Mutation = "StopEarly" -> selected - 1
                   [] OTHER -> selected
    /\ admitted' = scanned' < Legacy
    /\ UNCHANGED <<selected, sealed>>

Spec == Init /\ [][Scan]_vars
SelectedPrefix == scanned = -1 \/ scanned = selected
ExactAdmission == scanned = -1 \/ admitted = (selected < Legacy)
===============================================================================
