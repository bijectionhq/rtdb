--------------------------- MODULE XactCutoverScan ---------------------------
CONSTANT Mutation
VARIABLES knownSchema, validRecord, missingKind, classification
vars == <<knownSchema, validRecord, missingKind, classification>>

Init ==
    /\ knownSchema \in BOOLEAN
    /\ validRecord \in BOOLEAN
    /\ missingKind \in BOOLEAN
    /\ classification = "Pending"

Scan ==
    /\ classification = "Pending"
    /\ classification' =
         IF Mutation = "ErrorsCountAsInFlight" /\ ~validRecord THEN "KindAbsent"
         ELSE IF Mutation = "MissingHidesCorruption" /\ knownSchema /\ missingKind THEN "KindAbsent"
         ELSE IF ~knownSchema THEN "BehindSchema"
         ELSE IF ~validRecord THEN "Corrupt"
         ELSE IF missingKind THEN "KindAbsent"
         ELSE "Ready"
    /\ UNCHANGED <<knownSchema, validRecord, missingKind>>

Spec == Init /\ [][Scan]_vars
OnlyWellFormedKindAbsenceClassifies ==
    classification = "KindAbsent" => knownSchema /\ validRecord /\ missingKind
KeepsErrors ==
    /\ ((~knownSchema /\ classification # "Pending") => classification = "BehindSchema")
    /\ ((knownSchema /\ ~validRecord /\ classification # "Pending") => classification = "Corrupt")
=============================================================================
