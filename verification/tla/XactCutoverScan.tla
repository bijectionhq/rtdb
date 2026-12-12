--------------------------- MODULE XactCutoverScan ---------------------------
CONSTANT Mutation
VARIABLES knownSchema, validRecord, missingKind, classification, strictReader
vars == <<knownSchema, validRecord, missingKind, classification, strictReader>>

Init ==
    /\ knownSchema \in BOOLEAN
    /\ validRecord \in BOOLEAN
    /\ missingKind \in BOOLEAN
    /\ strictReader \in BOOLEAN
    /\ classification = "Pending"

Scan ==
    /\ classification = "Pending"
    /\ classification' =
         IF Mutation = "ErrorsCountAsInFlight" /\ ~validRecord THEN "KindAbsent"
         ELSE IF Mutation = "MissingHidesCorruption" /\ knownSchema /\ missingKind THEN "KindAbsent"
         ELSE IF ~knownSchema THEN "BehindSchema"
         ELSE IF ~validRecord THEN "Corrupt"
         ELSE IF missingKind THEN
           IF strictReader /\ Mutation = "ReplayBeforeClassification" THEN "Corrupt" ELSE "KindAbsent"
         ELSE "Ready"
    /\ UNCHANGED <<knownSchema, validRecord, missingKind, strictReader>>

Spec == Init /\ [][Scan]_vars
OnlyWellFormedKindAbsenceClassifies ==
    classification = "KindAbsent" => knownSchema /\ validRecord /\ missingKind
KindAbsenceIndependentOfReplay ==
    (classification # "Pending" /\ knownSchema /\ validRecord /\ missingKind) => classification = "KindAbsent"
KeepsErrors ==
    /\ ((~knownSchema /\ classification # "Pending") => classification = "BehindSchema")
    /\ ((knownSchema /\ ~validRecord /\ classification # "Pending") => classification = "Corrupt")
=============================================================================
