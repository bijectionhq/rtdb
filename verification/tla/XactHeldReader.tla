--------------------------- MODULE XactHeldReader ---------------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES stream, placed, timed, lsn, offset, v, t, opened, shareFolded, read
vars == <<stream, placed, timed, lsn, offset, v, t, opened, shareFolded, read>>
h == lsn + offset

Init ==
    /\ stream \in {"Home", "Owner", "Control"}
    /\ placed \in BOOLEAN
    /\ timed \in BOOLEAN
    /\ lsn \in 1..4
    /\ offset \in (-1)..2
    /\ h \in 1..4
    /\ v \in 1..4
    /\ t \in 1..4
    /\ opened = FALSE
    /\ shareFolded = FALSE
    /\ read = FALSE

Open ==
    /\ ~read
    /\ LET openedAt == IF Mutation = "UsePhysicalLsn" THEN lsn ELSE h
           accepted == /\ placed
                       /\ (stream # "Control" \/ Mutation = "ReadControl")
                       /\ timed
                       /\ (openedAt < v \/ (Mutation = "OpenAtV" /\ h = v))
                       /\ t > v + 1
       IN /\ opened' = accepted
          /\ shareFolded' = (accepted /\ Mutation = "FoldShare")
    /\ read' = TRUE
    /\ UNCHANGED <<stream, placed, timed, lsn, offset, v, t>>

Spec == Init /\ [][Open]_vars
OpenedHeldUsesOrderedDataSlots ==
    opened => placed /\ stream # "Control" /\ timed /\ h < v /\ t > v + 1
HeldFoldsNoShare == ~shareFolded
EveryValidHeldOpens ==
    (read /\ placed /\ stream # "Control" /\ timed /\ h < v /\ t > v + 1) => opened
=============================================================================
