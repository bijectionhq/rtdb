------------------------ MODULE XactCutoverClassification ---------------------
CONSTANT Mutation
VARIABLES source, rightOwner, rightVersion, void, result
vars == <<source, rightOwner, rightVersion, void, result>>

Init ==
    /\ source \in {"Retained", "Adopted"}
    /\ rightOwner \in BOOLEAN
    /\ rightVersion \in BOOLEAN
    /\ void \in BOOLEAN
    /\ result = "Unchecked"

Malformed == ~rightOwner \/ ~rightVersion \/ void

Classify ==
    /\ result = "Unchecked"
    /\ result' = IF (~rightOwner /\ Mutation # "IgnoreOwner")
                   \/ (~rightVersion /\ Mutation # "IgnoreVersion")
                   \/ (void /\ Mutation # "AllowKindlessVoid")
                THEN "Corrupt" ELSE "KindAbsent"
    /\ UNCHANGED <<source, rightOwner, rightVersion, void>>

Spec == Init /\ [][Classify]_vars
MalformedIsNotLegacy == result = "KindAbsent" => ~Malformed
=============================================================================
