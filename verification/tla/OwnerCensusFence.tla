--------------------------- MODULE OwnerCensusFence ---------------------------
EXTENDS Integers

CONSTANT UseGrantFence

VARIABLES fence, grantFence, appendFence, admitted, appended
vars == <<fence, grantFence, appendFence, admitted, appended>>

CommitTime == 1

Init ==
    /\ fence = 0
    /\ grantFence = -1
    /\ appendFence = -1
    /\ admitted = FALSE
    /\ appended = FALSE

Advance ==
    /\ fence < 2
    /\ fence' = fence + 1
    /\ UNCHANGED <<grantFence, appendFence, admitted, appended>>

Grant ==
    /\ grantFence = -1
    /\ grantFence' = fence
    /\ UNCHANGED <<fence, appendFence, admitted, appended>>

Check ==
    /\ grantFence >= 0
    /\ appendFence = -1
    /\ appendFence' = fence
    /\ admitted' = (CommitTime >= (IF UseGrantFence THEN grantFence ELSE fence))
    /\ UNCHANGED <<fence, grantFence, appended>>

Append ==
    /\ admitted
    /\ ~appended
    /\ appended' = TRUE
    /\ UNCHANGED <<fence, grantFence, appendFence, admitted>>

Next == Advance \/ Grant \/ Check \/ Append
Spec == Init /\ [][Next]_vars

NoDecisionBelowTheCheckedCensusFence == appended => CommitTime >= appendFence

=============================================================================
