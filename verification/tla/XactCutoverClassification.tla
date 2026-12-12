------------------------ MODULE XactCutoverClassification ---------------------
EXTENDS Naturals

CONSTANT Mutation
VARIABLES source, streamOwner, giver, coordinator, grantVersion, frameVersion, void, result
vars == <<source, streamOwner, giver, coordinator, grantVersion, frameVersion, void, result>>

\* The retained data stream authenticates its own owner.
\* An adopted frame uses the enclosing tail's giver and the copied frame's version.
Owners == {"Home", "Peer"}
Init ==
    /\ source \in {"Retained", "Adopted"}
    /\ streamOwner \in Owners
    /\ giver \in Owners
    /\ coordinator \in Owners
    /\ grantVersion \in {5, 6}
    /\ frameVersion \in {6, 7}
    /\ void \in BOOLEAN
    /\ result = "Unchecked"

ExpectedOwner == IF source = "Retained" THEN streamOwner ELSE giver
ScanOwner == IF Mutation = "UseStreamOwnerForAdopted" THEN streamOwner ELSE ExpectedOwner
ReservedDecisionSlot == frameVersion = grantVersion + 1
Malformed == coordinator # ExpectedOwner \/ ~ReservedDecisionSlot \/ void

Classify ==
    /\ result = "Unchecked"
    /\ result' = IF (coordinator # ScanOwner /\ Mutation # "IgnoreOwner")
                   \/ (~ReservedDecisionSlot /\ Mutation # "IgnoreVersion")
                   \/ (void /\ Mutation # "AllowKindlessVoid")
                THEN "Corrupt" ELSE "KindAbsent"
    /\ UNCHANGED <<source, streamOwner, giver, coordinator, grantVersion, frameVersion, void>>

Spec == Init /\ [][Classify]_vars
MalformedIsNotLegacy == result = "KindAbsent" => ~Malformed
ValidIsLegacy == result = "Corrupt" => Malformed
=============================================================================
