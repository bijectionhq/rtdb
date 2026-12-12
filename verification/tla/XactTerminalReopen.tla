------------------------ MODULE XactTerminalReopen ------------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES sameEpoch, hasTime, grantedTime, terminal, time
vars == <<sameEpoch, hasTime, grantedTime, terminal, time>>

Init ==
    /\ sameEpoch \in BOOLEAN
    /\ hasTime \in BOOLEAN
    /\ grantedTime \in {-1, 0, 1}
    /\ terminal = "Pending"
    /\ time = "Unset"

Reopen ==
    /\ terminal = "Pending"
    /\ IF ~hasTime /\ Mutation # "AcceptMissingTime"
       THEN /\ terminal' = "Refused"
            /\ time' = "Unset"
       ELSE /\ terminal' = IF sameEpoch /\ Mutation # "FreshSlot" THEN "Reserved" ELSE "Successor"
            /\ time' = IF Mutation = "ForgetTime" \/ ~hasTime THEN 0 ELSE grantedTime
    /\ UNCHANGED <<sameEpoch, hasTime, grantedTime>>

Spec == Init /\ [][Reopen]_vars

HeldNeedsOriginalTerminalTime ==
    terminal \in {"Reserved", "Successor"} => hasTime

SameEpochReusesTheTimedTerminal ==
    sameEpoch /\ terminal \in {"Reserved", "Successor"} => terminal = "Reserved" /\ time = grantedTime
=============================================================================
