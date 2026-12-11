------------------------ MODULE XactTrimCopyObligations ------------------------
EXTENDS FiniteSets

CONSTANTS CountEmptyCommit, IgnoreRefusal
VARIABLES outcome, covered, trimmed
vars == <<outcome, covered, trimmed>>

Writer == "writer"
Reader == "reader"
Participants == {Writer, Reader}
Required == IF outcome = "commit" THEN {Writer} ELSE Participants
Checked ==
    CASE outcome = "commit" -> IF CountEmptyCommit THEN Participants ELSE {Writer}
      [] OTHER -> IF IgnoreRefusal THEN {} ELSE Participants

Init ==
    /\ outcome \in {"commit", "refuse"}
    /\ covered = {}
    /\ trimmed = FALSE

PublishCopy ==
    \E participant \in Required \ covered:
        /\ covered' = covered \cup {participant}
        /\ UNCHANGED <<outcome, trimmed>>

TrimAllowed == Checked \subseteq covered

Trim ==
    /\ TrimAllowed
    /\ trimmed' = TRUE
    /\ UNCHANGED <<outcome, covered>>

Next == PublishCopy \/ Trim
Spec == Init /\ [][Next]_vars

X9Safety == trimmed => Required \subseteq covered
X9EmptyCommitDoesNotHoldTrim == Required \subseteq covered => TrimAllowed

=============================================================================
