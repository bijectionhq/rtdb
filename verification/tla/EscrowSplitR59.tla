---------------------------- MODULE EscrowSplitR59 ----------------------------
EXTENDS Integers

CONSTANT FoldAfterPlace

Maximum == 3
VARIABLES parent, folded, foldAt, spent, headroom, free
vars == <<parent, folded, foldAt, spent, headroom, free>>

Init ==
    /\ parent = "giver"
    /\ folded = FALSE
    /\ foldAt = "none"
    /\ spent = 1
    /\ headroom = 2
    /\ free = 0

GiveHeadroom ==
    /\ ~folded
    /\ parent = (IF FoldAfterPlace THEN "receiver" ELSE "giver")
    /\ folded' = TRUE
    /\ foldAt' = parent
    /\ free' = free + headroom
    /\ headroom' = 0
    /\ UNCHANGED <<parent, spent>>

Borrow ==
    /\ parent = "giver"
    /\ free > 0
    /\ free' = free - 1
    /\ headroom' = headroom + 1
    /\ UNCHANGED <<parent, folded, foldAt, spent>>

Spend ==
    /\ headroom > 0
    /\ headroom' = headroom - 1
    /\ spent' = spent + 1
    /\ UNCHANGED <<parent, folded, foldAt, free>>

Place ==
    /\ parent = "giver"
    /\ FoldAfterPlace \/ folded
    /\ parent' = "receiver"
    /\ UNCHANGED <<folded, foldAt, spent, headroom, free>>

Conserves == spent + headroom + free = Maximum
SplitFoldAtGiver == folded => foldAt = "giver"

Next == GiveHeadroom \/ Borrow \/ Spend \/ Place
Spec == Init /\ [][Next]_vars

===============================================================================
