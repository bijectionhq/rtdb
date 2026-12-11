---- MODULE XactCoordinatorRead ----
EXTENDS TLC

CONSTANT TreatReadFailureAsEmpty, ReadHomeInstead
VARIABLES installed, readable, observed, outcome

DecisionKinds == {"Commit", "Refuse", "Absent"}
vars == <<installed, readable, observed, outcome>>

\* The immutable decision at the end installed for the failed seat.
Init ==
    /\ installed \in DecisionKinds
    /\ readable = FALSE
    /\ observed = "Unread"
    /\ outcome = "Pending"

ReaderReturns ==
    /\ ~readable
    /\ readable' = TRUE
    /\ UNCHANGED <<installed, observed, outcome>>

Recover ==
    /\ outcome = "Pending"
    /\ readable \/ TreatReadFailureAsEmpty \/ ReadHomeInstead
    /\ observed' = IF ReadHomeInstead THEN "Home"
                   ELSE IF readable THEN "Coordinator" ELSE "Unread"
    /\ outcome' = IF observed' = "Coordinator" /\ installed # "Absent"
                  THEN installed ELSE "Void"
    /\ UNCHANGED <<installed, readable>>

Next == ReaderReturns \/ Recover
Spec == Init /\ [][Next]_vars

X6ReadBeforeVoid == outcome = "Void" => observed = "Coordinator"
X7InstalledOutcome == outcome # "Pending" =>
    outcome = (IF installed = "Absent" THEN "Void" ELSE installed)
====
