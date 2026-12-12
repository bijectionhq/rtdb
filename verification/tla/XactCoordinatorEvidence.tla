----------------------- MODULE XactCoordinatorEvidence -----------------------
CONSTANT Mutation
VARIABLES source, seen, committed, later, readError, fenced, verdict
vars == <<source, seen, committed, later, readError, fenced, verdict>>

Init ==
    /\ source \in {"OwnLog", "Adopted", "Succeeded", "Unknown"}
    /\ seen \in {"Commit", "Refuse", "ExplicitVoid", "Absent", "Trimmed"}
    /\ committed \in BOOLEAN
    /\ (seen = "Commit" => committed)
    /\ (seen \in {"Refuse", "ExplicitVoid", "Absent"} => ~committed)
    /\ later \in {"Data", "Control", "Nothing"}
    /\ readError \in BOOLEAN
    /\ fenced \in BOOLEAN
    /\ verdict = "Unread"

Direct == source \in {"OwnLog", "Adopted"}

Judge ==
    /\ verdict = "Unread"
    /\ verdict' =
        CASE readError -> IF Mutation = "VoidOnReadError" THEN "Void" ELSE "Error"
          [] ~Direct -> IF Mutation = "VoidAcrossSuccession" /\ source = "Succeeded" THEN "Void" ELSE "Wait"
          [] seen = "ExplicitVoid" -> "Void"
          [] seen = "Trimmed" -> IF Mutation = "VoidOnTruncatedRead" THEN "Void" ELSE "Error"
          [] seen = "Commit" -> "Apply"
          [] seen = "Refuse" -> "Refuse"
          [] source = "OwnLog" /\ (fenced \/ later = "Data" \/ (Mutation = "VoidFromControl" /\ later = "Control")) -> "Void"
          [] OTHER -> "Wait"
    /\ UNCHANGED <<source, seen, committed, later, readError, fenced>>

Spec == Init /\ [][Judge]_vars
OnlyAuthoritativeCoordinatorEvidenceVoids ==
    verdict = "Void" => ~readError /\ Direct
        /\ (seen = "ExplicitVoid" \/ (source = "OwnLog" /\ seen = "Absent" /\ (fenced \/ later = "Data")))
NoVoidOverCommit == committed => verdict # "Void"
=============================================================================
