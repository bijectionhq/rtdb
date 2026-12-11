------------------------------- MODULE ScopeDueReseat -------------------------------
EXTENDS FiniteSets

CONSTANTS ArmGiver, WaitUntilServed, OmitRootDebt
Owners == {"giver", "receiver"}
VARIABLES owner, live, rooted, armed, serving
vars == <<owner, live, rooted, armed, serving>>

Init ==
    /\ owner = "receiver"
    /\ live \in BOOLEAN
    /\ rooted \in BOOLEAN
    /\ armed = {"giver"}
    /\ serving = FALSE

Owed == live \/ rooted
Arm ==
    /\ Owed /\ ~serving
    /\ ~OmitRootDebt \/ live
    /\ armed' = armed \cup {IF ArmGiver THEN "giver" ELSE owner}
    /\ UNCHANGED <<owner, live, rooted, serving>>
Serve ==
    /\ ~serving
    /\ ~Owed \/ owner \in armed \/ (ArmGiver /\ "giver" \in armed) \/ WaitUntilServed \/ (OmitRootDebt /\ ~live)
    /\ serving' = TRUE
    /\ UNCHANGED <<owner, live, rooted, armed>>

Spec == Init /\ [][Arm \/ Serve]_vars
ServedDebtIsArmed == serving /\ Owed => owner \in armed

=============================================================================
