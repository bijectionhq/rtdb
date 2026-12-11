----------------------------- MODULE OwnerCopyReseal -------------------------
EXTENDS Naturals

CONSTANTS RetryLanded, PassUnknown
VARIABLES phase, copies, later
vars == <<phase, copies, later>>

Init ==
    /\ phase = "ready"
    /\ copies = 0
    /\ later = FALSE

Unknown ==
    /\ phase = "ready"
    /\ phase' = "unknown"
    /\ copies' \in {0, 1}
    /\ UNCHANGED later

Reseal ==
    /\ phase = "unknown"
    /\ phase' = IF copies = 1 /\ ~RetryLanded THEN "copied" ELSE "missing"
    /\ UNCHANGED <<copies, later>>

Retry ==
    /\ phase = "missing"
    /\ phase' = "copied"
    /\ copies' = copies + 1
    /\ UNCHANGED later

Later ==
    /\ phase = "copied" \/ (PassUnknown /\ phase = "unknown")
    /\ later' = TRUE
    /\ UNCHANGED <<phase, copies>>

Next == Unknown \/ Reseal \/ Retry \/ Later
Spec == Init /\ [][Next]_vars

CopyOnce == copies <= 1
X4CopyBeforeLater == later => copies = 1

=============================================================================
