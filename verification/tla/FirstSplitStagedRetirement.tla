---------------------- MODULE FirstSplitStagedRetirement ----------------------
EXTENDS TLC

CONSTANT SkipOnReadError

VARIABLES serving, recovery, failedRead, skipped

vars == <<serving, recovery, failedRead, skipped>>

Init ==
    /\ serving = FALSE
    /\ recovery = FALSE
    /\ failedRead = FALSE
    /\ skipped = FALSE

Puncture ==
    /\ ~serving
    /\ serving' = TRUE
    /\ UNCHANGED <<recovery, failedRead, skipped>>

Settle ==
    /\ serving /\ ~recovery
    /\ recovery' = TRUE
    /\ UNCHANGED <<serving, failedRead, skipped>>

UnexplainedReadFailure ==
    /\ ~failedRead
    /\ failedRead' = TRUE
    /\ UNCHANGED <<serving, recovery, skipped>>

Skip ==
    /\ ~skipped
    /\ (failedRead \/ serving)
    /\ (SkipOnReadError \/ (serving /\ recovery))
    /\ skipped' = TRUE
    /\ UNCHANGED <<serving, recovery, failedRead>>

Next == Puncture \/ Settle \/ UnexplainedReadFailure \/ Skip

Spec == Init /\ [][Next]_vars

OnlyProvenRetirementSkips == skipped => (serving /\ recovery)

=============================================================================
