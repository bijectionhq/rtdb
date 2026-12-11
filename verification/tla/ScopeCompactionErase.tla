----------------------------- MODULE ScopeCompactionErase -----------------------------
EXTENDS Integers

CONSTANT IgnoreEraseAtDecision

NoErase == 0
Erases == 1..2
VARIABLES purged, closedBy, pending, compacted
vars == <<purged, closedBy, pending, compacted>>

Init ==
    /\ purged = {1}
    /\ closedBy = 1
    /\ pending = NoErase
    /\ compacted = FALSE

ReadOwner ==
    /\ pending = NoErase
    /\ ~compacted
    /\ closedBy \in purged
    /\ pending' = closedBy
    /\ UNCHANGED <<purged, closedBy, compacted>>

RestoreAndClose ==
    /\ closedBy = 1
    /\ ~compacted
    /\ closedBy' = 2
    /\ UNCHANGED <<purged, pending, compacted>>

Decide ==
    /\ pending # NoErase
    /\ compacted' = compacted \/ IgnoreEraseAtDecision \/ (pending = closedBy)
    /\ pending' = NoErase
    /\ UNCHANGED <<purged, closedBy>>

Next == ReadOwner \/ RestoreAndClose \/ Decide
Spec == Init /\ [][Next]_vars
CompactionRequiresItsPurge == compacted => closedBy \in purged

=============================================================================
