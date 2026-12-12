------------------------ MODULE XactForkOrder ------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES phase, heldAt, v, cut, terminal, undone
vars == <<phase, heldAt, v, cut, terminal, undone>>

Init ==
    /\ phase = "Running"
    /\ heldAt = 1
    /\ v = 3
    /\ cut \in 1..4
    /\ terminal = FALSE
    /\ undone \in BOOLEAN

Needed == heldAt < cut /\ ~terminal /\ ~undone

Settle ==
    /\ phase = "Running"
    /\ ~terminal
    /\ terminal' = TRUE
    /\ UNCHANGED <<phase, heldAt, v, cut, undone>>

Rest ==
    /\ phase = "Running"
    /\ CASE Mutation = "RestWithoutSettlement" -> TRUE
         [] Mutation = "DecisionAsBoundary" -> ~(v < cut /\ ~terminal /\ ~undone)
         [] OTHER -> ~Needed
    /\ phase' = "Resting"
    /\ UNCHANGED <<heldAt, v, cut, terminal, undone>>

Finish ==
    /\ phase = "Resting"
    /\ phase' = "Published"
    /\ UNCHANGED <<heldAt, v, cut, terminal, undone>>

Spec == Init /\ [][Settle \/ Rest \/ Finish]_vars
ForkRestNeverAwaitsSettlement == phase # "Running" => ~Needed
ForkAtHeldDoesNotWait == phase = "Running" /\ heldAt = cut => ENABLED Rest
======================================================================
