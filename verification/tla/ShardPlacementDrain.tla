--------------------------- MODULE ShardPlacementDrain ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Bug
VARIABLES phase, participants, open, homeCopy, lateGrant, takenWithDebt, waitsForUnrelated
vars == <<phase, participants, open, homeCopy, lateGrant, takenWithDebt, waitsForUnrelated>>
Parties == IF Bug = "OmitHome" THEN {"giver", "receiver"} ELSE {"giver", "receiver", "home"}
Intersects(owners) == Parties \cap owners # {}
Blocked == (open /\ Intersects(participants)) \/ homeCopy
Init ==
    /\ phase = "requested"
    /\ participants \in {{"home"}, {"giver"}, {"unrelated"}}
    /\ open
    /\ homeCopy = FALSE
    /\ ~lateGrant /\ ~takenWithDebt /\ ~waitsForUnrelated

Drain ==
    /\ phase = "requested"
    /\ phase' = "draining"
    /\ UNCHANGED <<participants, open, homeCopy, lateGrant, takenWithDebt, waitsForUnrelated>>

Decide ==
    /\ open
    /\ open' = FALSE
    /\ homeCopy' = ("home" \in participants)
    /\ UNCHANGED <<phase, participants, lateGrant, takenWithDebt, waitsForUnrelated>>

Copy ==
    /\ homeCopy
    /\ homeCopy' = FALSE
    /\ UNCHANGED <<phase, participants, open, lateGrant, takenWithDebt, waitsForUnrelated>>

TryXact ==
    /\ phase \in {"draining", "armed"}
    /\ \E owners \in {{"home"}, {"giver"}, {"unrelated"}}:
        lateGrant' = lateGrant \/ ((Intersects(owners) => Bug = "AllowThroughDrain")
                                    /\ owners \cap {"home", "giver", "receiver"} # {})
    /\ UNCHANGED <<phase, participants, open, homeCopy, takenWithDebt, waitsForUnrelated>>

Allocate ==
    /\ phase = "draining"
    /\ (~Blocked \/ Bug = "SkipDrain")
    /\ phase' = "armed"
    /\ takenWithDebt' = (open /\ participants \cap {"home", "giver", "receiver"} # {}) \/ homeCopy
    /\ waitsForUnrelated' = Bug = "WholeA20" /\ open /\ ~Intersects(participants)
    /\ UNCHANGED <<participants, open, homeCopy, lateGrant>>

Append ==
    /\ phase = "armed"
    /\ phase' = "settled"
    /\ UNCHANGED <<participants, open, homeCopy, lateGrant, takenWithDebt, waitsForUnrelated>>

Next == Drain \/ Decide \/ Copy \/ TryXact \/ Allocate \/ Append
Spec == Init /\ [][Next]_vars

NoGrantThroughDrain == ~lateGrant
AllocateAfterDrain == ~takenWithDebt
NoUnrelatedA20 == ~waitsForUnrelated
=================================================================================
