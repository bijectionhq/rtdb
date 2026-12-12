--------------------------- MODULE XactTakeTerminalBounds ---------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES lease, issued, prepared
vars == <<lease, issued, prepared>>
Decision == 6
LastTerminal == 7

Init ==
    /\ lease \in Decision..LastTerminal
    /\ issued \in Decision..LastTerminal
    /\ prepared = FALSE

Prepare ==
    /\ ~prepared
    /\ lease >= (IF Mutation = "CoordinatorLease" THEN Decision ELSE LastTerminal)
    /\ issued >= (IF Mutation = "CoordinatorIssued" THEN Decision ELSE LastTerminal)
    /\ prepared' = TRUE
    /\ UNCHANGED <<lease, issued>>

Spec == Init /\ [][Prepare]_vars
TerminalFitsLease == prepared => lease >= LastTerminal
TerminalFitsIssued == prepared => issued >= LastTerminal
===============================================================================
