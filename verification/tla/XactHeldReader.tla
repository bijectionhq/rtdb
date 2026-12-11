--------------------------- MODULE XactHeldReader ---------------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES stream, placed, timed, h, v, t, opened, shareFolded, read
vars == <<stream, placed, timed, h, v, t, opened, shareFolded, read>>

Init ==
    /\ stream \in {"Home", "Owner", "Control"}
    /\ placed \in BOOLEAN
    /\ timed \in BOOLEAN
    /\ h \in 1..4
    /\ v \in 1..4
    /\ t \in 1..4
    /\ opened = FALSE
    /\ shareFolded = FALSE
    /\ read = FALSE

Open ==
    /\ ~read
    /\ LET accepted == /\ placed
                       /\ (stream # "Control" \/ Mutation = "ReadControl")
                       /\ timed
                       /\ (h < v \/ (Mutation = "OpenAtV" /\ h = v))
                       /\ t > v + 1
       IN /\ opened' = accepted
          /\ shareFolded' = (accepted /\ Mutation = "FoldShare")
    /\ read' = TRUE
    /\ UNCHANGED <<stream, placed, timed, h, v, t>>

Spec == Init /\ [][Open]_vars
OpenedHeldUsesOrderedDataSlots ==
    opened => placed /\ stream # "Control" /\ timed /\ h < v /\ t > v + 1
HeldFoldsNoShare == ~shareFolded
EveryValidHeldOpens ==
    (read /\ placed /\ stream # "Control" /\ timed /\ h < v /\ t > v + 1) => opened
=============================================================================
