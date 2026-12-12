----------------------- MODULE XactCoordinatorEvidence -----------------------
CONSTANT Mutation
VARIABLES source, firstHop, mergedAfterLoss, seen, committed, later, readError, runEnded, verdict
vars == <<source, firstHop, mergedAfterLoss, seen, committed, later, readError, runEnded, verdict>>

Init ==
    /\ firstHop \in {"OwnLog", "Adopted", "Succeeded", "Unknown"}
    /\ mergedAfterLoss \in BOOLEAN
    /\ (mergedAfterLoss => firstHop = "Succeeded")
    /\ source = (IF Mutation = "UseLastHop" /\ mergedAfterLoss THEN "Adopted" ELSE firstHop)
    /\ seen \in {"Commit", "Refuse", "ExplicitVoid", "Absent", "Trimmed"}
    /\ committed \in BOOLEAN
    /\ (seen = "Commit" => committed)
    /\ (seen \in {"Refuse", "ExplicitVoid", "Absent"} => ~committed)
    /\ later \in {"Data", "Control", "Nothing"}
    /\ readError \in BOOLEAN
    /\ runEnded \in BOOLEAN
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
          [] source = "OwnLog" /\ (runEnded \/ later = "Data" \/ (Mutation = "VoidFromControl" /\ later = "Control")) -> "Void"
          [] OTHER -> "Wait"
    /\ UNCHANGED <<source, firstHop, mergedAfterLoss, seen, committed, later, readError, runEnded>>

Spec == Init /\ [][Judge]_vars
OnlyAuthoritativeCoordinatorEvidenceVoids ==
    verdict = "Void" => ~readError /\ Direct
        /\ (seen = "ExplicitVoid" \/ (source = "OwnLog" /\ seen = "Absent" /\ (runEnded \/ later = "Data")))
NoVoidOverCommit == committed => verdict # "Void"
FirstHopOwnsEvidence == verdict # "Unread" => source = firstHop
=============================================================================
