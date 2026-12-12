--------------------------- MODULE OwnerHistoryHoldIdentity ---------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES requested, physical, origin, observed, released
vars == <<requested, physical, origin, observed, released>>

Decision == 9
CopySlot == 11

Init ==
    /\ requested \in {4, 5}
    /\ physical \in {4, 5}
    /\ origin \in {0, 7}
    /\ observed \in {7, Decision, CopySlot}
    /\ released = FALSE

PinIdentity == IF origin = 0 THEN Decision ELSE origin

Complete ==
    /\ ~released
    /\ (requested = physical \/ Mutation = "WrongCursor")
    /\ observed = (IF Mutation = "UseCopySlot" THEN CopySlot ELSE PinIdentity)
    /\ released' = TRUE
    /\ UNCHANGED <<requested, physical, origin, observed>>

Spec == Init /\ [][Complete]_vars
SharesPinIdentity == released => observed = PinIdentity
SameCursor == released => requested = physical
===================================================================================
