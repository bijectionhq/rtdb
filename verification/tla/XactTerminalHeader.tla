------------------------ MODULE XactTerminalHeader ------------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES placedData, record, aboveDecision, grantTime, sealed, signedTime
vars == <<placedData, record, aboveDecision, grantTime, sealed, signedTime>>

Init ==
    /\ placedData \in BOOLEAN
    /\ record \in {"Held", "Terminal", "Other"}
    /\ aboveDecision \in BOOLEAN
    /\ grantTime \in {0, 1}
    /\ sealed = "Pending"
    /\ signedTime = "Unset"

Seal ==
    /\ sealed = "Pending"
    /\ sealed' = ((placedData \/ Mutation = "AllowControl")
        /\ record \in {"Held", "Terminal"}
        /\ (record # "Terminal" \/ aboveDecision \/ Mutation = "AllowEarly"))
    /\ signedTime' = IF sealed' THEN (IF Mutation = "ForgetTime" THEN 0 ELSE grantTime) ELSE "Unset"
    /\ UNCHANGED <<placedData, record, aboveDecision, grantTime>>

Spec == Init /\ [][Seal]_vars

ReservedTimeRequiresPlacedHolderData ==
    sealed = TRUE => placedData /\ record \in {"Held", "Terminal"} /\ signedTime = grantTime

TimedTerminalFollowsDecision ==
    sealed = TRUE /\ record = "Terminal" => aboveDecision
=============================================================================
