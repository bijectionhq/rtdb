------------------- MODULE XactTakeGate -------------------
CONSTANT Mutation
VARIABLES gated, taken
vars == <<gated, taken>>

Parties == {"Coordinator", "Holder"}
Init ==
    /\ gated \in SUBSET (Parties \cup {"Other"})
    /\ ~taken

Disarm ==
    /\ gated # {}
    /\ gated' = {}
    /\ UNCHANGED taken

Take ==
    /\ ~taken
    /\ LET checked == IF Mutation = "IgnoreHolder" THEN {"Coordinator"} ELSE Parties
       IN (gated \cap checked) = {}
    /\ taken' = TRUE
    /\ UNCHANGED gated

Spec == Init /\ [][Disarm \/ Take]_vars
TakeExcludesArmedParties == taken => (gated \cap Parties) = {}
==========================================================================
