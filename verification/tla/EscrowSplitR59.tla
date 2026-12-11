---------------------------- MODULE EscrowSplitR59 ----------------------------
EXTENDS Integers

CONSTANTS FoldAfterPlace, CopyBlock

Maximum == 3
VARIABLES parent, folded, foldAt, spent, headroom, free, blockHolders
vars == <<parent, folded, foldAt, spent, headroom, free, blockHolders>>

Init ==
    /\ parent = "giver"
    /\ folded = FALSE
    /\ foldAt = "none"
    /\ spent = 1
    /\ headroom = 2
    /\ free = 0
    /\ blockHolders = {"giver"}

GiveHeadroom ==
    /\ ~folded
    /\ parent = (IF FoldAfterPlace THEN "receiver" ELSE "giver")
    /\ folded' = TRUE
    /\ foldAt' = parent
    /\ free' = free + headroom
    /\ headroom' = 0
    /\ UNCHANGED <<parent, spent, blockHolders>>

Borrow ==
    /\ parent = "giver"
    /\ free > 0
    /\ free' = free - 1
    /\ headroom' = headroom + 1
    /\ UNCHANGED <<parent, folded, foldAt, spent, blockHolders>>

Spend ==
    /\ headroom > 0
    /\ headroom' = headroom - 1
    /\ spent' = spent + 1
    /\ UNCHANGED <<parent, folded, foldAt, free, blockHolders>>

Place ==
    /\ parent = "giver"
    /\ FoldAfterPlace \/ folded
    /\ parent' = "receiver"
    /\ blockHolders' = IF CopyBlock THEN blockHolders \cup {"receiver"} ELSE blockHolders
    /\ UNCHANGED <<folded, foldAt, spent, headroom, free>>

Conserves == spent + headroom + free = Maximum
SplitFoldAtGiver == folded => foldAt = "giver"
SplitKeepsGiverBlock == blockHolders = {"giver"}

Next == GiveHeadroom \/ Borrow \/ Spend \/ Place
Spec == Init /\ [][Next]_vars

===============================================================================
