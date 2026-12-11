------------------------- MODULE EscrowLostGiverR59 --------------------------
EXTENDS Naturals

CONSTANTS FoldInSuccession, AcceptLost
VARIABLES phase, tail, giver, home, free
vars == <<phase, tail, giver, home, free>>

Init ==
    /\ phase = "placed"
    /\ tail = "none"
    /\ giver = 3
    /\ home = 1
    /\ free = 2

Succession ==
    /\ phase = "placed"
    /\ phase' = "succeeded"
    /\ IF FoldInSuccession
       THEN /\ giver' = 0 /\ home' = home + 2 /\ free' = free + 1
       ELSE UNCHANGED <<giver, home, free>>
    /\ UNCHANGED tail

Adopt ==
    /\ phase = "succeeded"
    /\ phase' = "adopted"
    /\ tail' \in (IF AcceptLost THEN {"copied", "lost"} ELSE {"copied"})
    /\ UNCHANGED <<giver, home, free>>

Restore ==
    /\ phase = "adopted"
    /\ phase' = "restored"
    /\ giver' = 2
    /\ free' = free + 1
    /\ UNCHANGED <<home, tail>>

Fold ==
    /\ phase = "restored"
    /\ giver > 0
    /\ giver' = 0
    /\ home' = home + 1
    /\ free' = free + 1
    /\ UNCHANGED <<phase, tail>>

Next == Succession \/ Adopt \/ Restore \/ Fold
Spec == Init /\ [][Next]_vars

Conserved == giver + home + free = 6
NoFoldDuringRestoring == phase \in {"succeeded", "adopted"} => giver = 3
CopiedAdoption == phase \in {"adopted", "restored"} => tail = "copied"

=============================================================================
