--------------------------- MODULE XactLossQuiesce ---------------------------
CONSTANT Mutation
VARIABLES phase, below, above
vars == <<phase, below, above>>

Init ==
    /\ phase = "Declared"
    /\ below = TRUE
    /\ above = TRUE

SettleBelow ==
    /\ phase = "Declared"
    /\ below
    /\ below' = FALSE
    /\ UNCHANGED <<phase, above>>

Quiesce ==
    /\ phase = "Declared"
    /\ ~below
    /\ (Mutation # "WaitAbove" \/ ~above)
    /\ phase' = "Quiesced"
    /\ UNCHANGED <<below, above>>

FixCut ==
    /\ phase = "Quiesced"
    /\ phase' = "Fixed"
    /\ above' = FALSE
    /\ UNCHANGED below

Rest ==
    /\ (phase = "Fixed" \/ (Mutation = "RestBeforeFix" /\ phase = "Quiesced"))
    /\ phase' = "Resting"
    /\ UNCHANGED <<below, above>>

Spec == Init /\ [][SettleBelow \/ Quiesce \/ FixCut \/ Rest]_vars
CutWaitDoesNotBlockQuiescence == phase = "Declared" /\ ~below => ENABLED Quiesce
RestHasNoCutWait == phase = "Resting" => ~(below \/ above)
==============================================================================
