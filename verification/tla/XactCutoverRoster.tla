------------------------------ MODULE XactCutoverRoster ------------------------------
CONSTANT Mutation
VARIABLES owner, prefix, result

vars == <<owner, prefix, result>>

Init ==
    /\ owner \in {"BeforePlace", "PlacedBeforeStream", "Current", "Merged", "Retired"}
    /\ prefix \in {"Matching", "OtherDatabase", "Disposed", "Missing"}
    /\ result = "Pending"

Scan ==
    /\ result = "Pending"
    /\ LET current == owner \in {"PlacedBeforeStream", "Current"}
           retired == owner \in {"Merged", "Retired"}
           scanned == prefix = "Matching" \/ (Mutation = "AllowWrongDatabase" /\ prefix = "OtherDatabase")
           excluded == \/ owner = "BeforePlace"
                       \/ owner = "PlacedBeforeStream" /\ Mutation = "SkipPlacedBeforeStream"
                       \/ retired /\ Mutation = "SkipRetired"
           settled == prefix = "Disposed" /\ (retired \/ (current /\ Mutation = "SkipDisposedCurrent"))
       IN result' = IF scanned \/ excluded \/ settled THEN "Admitted" ELSE "Refused"
    /\ UNCHANGED <<owner, prefix>>

Spec == Init /\ [][Scan]_vars

CurrentPrefixRequired ==
    result = "Admitted" /\ owner \in {"PlacedBeforeStream", "Current"} => prefix = "Matching"
RetiredPrefixOrDisposal ==
    result = "Admitted" /\ owner \in {"Merged", "Retired"} => prefix \in {"Matching", "Disposed"}
=============================================================================
