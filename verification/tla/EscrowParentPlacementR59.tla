------------------------ MODULE EscrowParentPlacementR59 ------------------------
EXTENDS Naturals

CONSTANTS PinParentHome, AcceptLegacy
VARIABLES owner, ownerOfBorrow, spent, free, opened, legacy
vars == <<owner, ownerOfBorrow, spent, free, opened, legacy>>

Init ==
    /\ owner = "home"
    /\ ownerOfBorrow = "none"
    /\ spent = 0
    /\ free = 2
    /\ opened = FALSE
    /\ legacy \in BOOLEAN

Open ==
    /\ ~opened
    /\ ~legacy \/ AcceptLegacy
    /\ opened' = TRUE
    /\ UNCHANGED <<owner, ownerOfBorrow, spent, free, legacy>>

Place ==
    /\ opened
    /\ owner = "home"
    /\ owner' = "receiver"
    /\ ownerOfBorrow' = "none"
    /\ UNCHANGED <<spent, free, opened, legacy>>

Borrow ==
    /\ opened
    /\ free > 0
    /\ ownerOfBorrow' = IF PinParentHome THEN "home" ELSE owner
    /\ spent' = spent + 1
    /\ free' = free - 1
    /\ UNCHANGED <<owner, opened, legacy>>

Conserved == spent + free = 2
BorrowFollowsParent == ownerOfBorrow # "none" => ownerOfBorrow = owner
OnlyPlacedOpens == opened => ~legacy
Next == Open \/ Place \/ Borrow
Spec == Init /\ [][Next]_vars

===============================================================================
