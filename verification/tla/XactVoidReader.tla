--------------------------- MODULE XactVoidReader ---------------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES coordinator, stream, placed, lsn, offset, v, hasPayloadOrScope, opened, shareFolded, read
vars == <<coordinator, stream, placed, lsn, offset, v, hasPayloadOrScope, opened, shareFolded, read>>
at == lsn + offset

Init ==
    /\ coordinator \in {"Home", "Owner"}
    /\ stream \in {"Home", "Owner", "Control"}
    /\ placed \in BOOLEAN
    /\ lsn \in 1..4
    /\ offset \in (-1)..2
    /\ v \in 1..4
    /\ hasPayloadOrScope \in BOOLEAN
    /\ opened = FALSE
    /\ shareFolded = FALSE
    /\ read = FALSE

Open ==
    /\ ~read
    /\ LET accepted == /\ placed
                       /\ (stream = coordinator \/ Mutation = "ReadOtherStream")
                       /\ (at > v + 1 \/ (Mutation = "OpenAtDecision" /\ at = v + 1))
                       /\ (~hasPayloadOrScope \/ Mutation = "AcceptVoidPayload")
       IN /\ opened' = accepted
          /\ shareFolded' = (accepted /\ Mutation = "FoldVoidShare")
    /\ read' = TRUE
    /\ UNCHANGED <<coordinator, stream, placed, lsn, offset, v, hasPayloadOrScope>>

Spec == Init /\ [][Open]_vars
OpenedVoidUsesCoordinatorDataAfterDecision ==
    opened => placed /\ stream = coordinator /\ at > v + 1 /\ ~hasPayloadOrScope
VoidFoldsNoShare == ~shareFolded
EveryValidVoidOpens ==
    (read /\ placed /\ stream = coordinator /\ at > v + 1 /\ ~hasPayloadOrScope) => opened
=============================================================================
