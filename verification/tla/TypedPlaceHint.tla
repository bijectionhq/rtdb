------------------------------ MODULE TypedPlaceHint ------------------------------
EXTENDS Naturals

CONSTANT TrustHint
VARIABLES owner, hint, attempted, acceptedAt
vars == <<owner, hint, attempted, acceptedAt>>

Init ==
    /\ owner = "home"
    /\ hint = "none"
    /\ attempted = FALSE
    /\ acceptedAt = "none"

Locate ==
    /\ acceptedAt = "none"
    /\ hint' = owner
    /\ UNCHANGED <<owner, attempted, acceptedAt>>

Move ==
    /\ owner = "home"
    /\ ~attempted
    /\ owner' = "receiver"
    /\ UNCHANGED <<hint, attempted, acceptedAt>>

Write ==
    /\ hint # "none"
    /\ ~attempted
    /\ attempted' = TRUE
    /\ acceptedAt' = IF TrustHint \/ hint = owner THEN hint ELSE "none"
    /\ UNCHANGED <<owner, hint>>

HintCannotAuthorize == acceptedAt # "none" => acceptedAt = owner
Next == Locate \/ Move \/ Write
Spec == Init /\ [][Next]_vars

===================================================================================
