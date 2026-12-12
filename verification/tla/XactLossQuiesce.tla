--------------------------- MODULE XactLossQuiesce ---------------------------
CONSTANT Mutation
VARIABLES phase, below, above, checked, declared
vars == <<phase, below, above, checked, declared>>

Init ==
    /\ phase = "Open"
    /\ below = TRUE
    /\ above = TRUE
    /\ checked = FALSE
    /\ declared = FALSE

Pause ==
    /\ phase = "Open"
    /\ phase' = "Paused"
    /\ UNCHANGED <<below, above, checked, declared>>

Bar ==
    /\ phase = "Paused"
    /\ phase' = "Barred"
    /\ UNCHANGED <<below, above, checked, declared>>

Preflight ==
    /\ phase = "Barred"
    /\ ~checked
    /\ checked' = TRUE
    /\ UNCHANGED <<phase, below, above, declared>>

Seal ==
    /\ phase = "Barred"
    /\ (checked \/ Mutation = "SealBeforePreflight")
    /\ phase' = "Sealed"
    /\ UNCHANGED <<below, above, checked, declared>>

Declare ==
    /\ phase = "Sealed"
    /\ phase' = "Declared"
    /\ declared' = TRUE
    /\ UNCHANGED <<below, above, checked>>

HaltIntake ==
    /\ phase = "Declared"
    /\ phase' = "IntakeClosed"
    /\ UNCHANGED <<below, above, checked, declared>>

SettleBelow ==
    /\ (phase = "IntakeClosed" \/ (phase = "Declared" /\ Mutation = "SkipHalt"))
    /\ below
    /\ below' = FALSE
    /\ UNCHANGED <<phase, above, checked, declared>>

Quiesce ==
    /\ (phase = "IntakeClosed" \/ (phase = "Declared" /\ Mutation = "SkipHalt"))
    /\ ~below
    /\ (Mutation # "WaitAbove" \/ ~above)
    /\ phase' = "Quiesced"
    /\ UNCHANGED <<below, above, checked, declared>>

FixCut ==
    /\ phase = "Quiesced"
    /\ phase' = "Fixed"
    /\ above' = FALSE
    /\ UNCHANGED <<below, checked, declared>>

Rest ==
    /\ \/ phase = "Fixed"
       \/ Mutation = "RestBeforeFix" /\ phase = "Quiesced"
       \/ Mutation = "RestBeforeDeclaration" /\ phase = "Paused"
    /\ phase' = "Resting"
    /\ UNCHANGED <<below, above, checked, declared>>

Spec == Init /\ [][Pause \/ Bar \/ Preflight \/ Seal \/ Declare \/ HaltIntake \/ SettleBelow \/ Quiesce \/ FixCut \/ Rest]_vars
SealRequiresPreflight == (phase = "Sealed" \/ declared) => checked
RestRequiresDeclaration == phase = "Resting" => declared
CutWaitDoesNotBlockQuiescence == phase = "IntakeClosed" /\ ~below => ENABLED Quiesce
QuiesceRequiresHalt == [][((phase # "Quiesced" /\ phase' = "Quiesced") => phase = "IntakeClosed")]_vars
RestHasNoCutWait == phase = "Resting" => ~(below \/ above)
==============================================================================
