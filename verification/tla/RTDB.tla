------------------------------ MODULE RTDB ------------------------------
EXTENDS Naturals, Sequences

CONSTANT MaxPosition

VARIABLES history, applied, acknowledged, reclaim, compaction, erasure, takeover

LogVars == <<history, applied, acknowledged>>
FragmentVars == <<reclaim, compaction, erasure, takeover>>
Vars == <<LogVars, FragmentVars>>

Erase == INSTANCE RTDBErase WITH state <- erasure, Mutation <- "none"

LogHead == Len(history)
AppliedPrefix == SubSeq(history, 1, applied)

LogInit ==
    /\ history = <<>>
    /\ applied = 0
    /\ acknowledged = {}

ReclaimInit == reclaim = 0
CompactionInit == compaction = 0
EraseInit == erasure = 0
TakeoverInit == takeover = 0

Init ==
    /\ LogInit
    /\ ReclaimInit
    /\ CompactionInit
    /\ EraseInit
    /\ TakeoverInit

AppendEntry ==
    /\ LogHead < MaxPosition
    /\ history' = Append(history, LogHead + 1)
    /\ UNCHANGED <<applied, acknowledged>>

Apply ==
    /\ applied < LogHead
    /\ applied' = applied + 1
    /\ UNCHANGED <<history, acknowledged>>

Acknowledge ==
    /\ \E position \in 1..applied:
        /\ position \notin acknowledged
        /\ acknowledged' = acknowledged \cup {position}
    /\ UNCHANGED <<history, applied>>

\* A fragment action frames the log variables it leaves unchanged.
ReclaimNext == FALSE /\ UNCHANGED <<LogVars, reclaim>>
CompactionNext == FALSE /\ UNCHANGED <<LogVars, compaction>>
EraseNext == FALSE /\ UNCHANGED <<LogVars, erasure>>
TakeoverNext == FALSE /\ UNCHANGED <<LogVars, takeover>>

LogNext ==
    /\ AppendEntry \/ Apply \/ Acknowledge
    /\ UNCHANGED FragmentVars

Next ==
    \/ LogNext
    \/ /\ ReclaimNext
       /\ UNCHANGED <<compaction, erasure, takeover>>
    \/ /\ CompactionNext
       /\ UNCHANGED <<reclaim, erasure, takeover>>
    \/ /\ EraseNext
       /\ UNCHANGED <<reclaim, compaction, takeover>>
    \/ /\ TakeoverNext
       /\ UNCHANGED <<reclaim, compaction, erasure>>
    \/ UNCHANGED Vars

Safety == Init /\ [][Next]_Vars
Fairness == WF_Vars(AppendEntry /\ UNCHANGED FragmentVars)
         /\ WF_Vars(Apply /\ UNCHANGED FragmentVars)
         /\ WF_Vars(Acknowledge /\ UNCHANGED FragmentVars)
Spec == Safety /\ Fairness

TypeOK ==
    /\ LogHead <= MaxPosition
    /\ \A position \in 1..LogHead: history[position] = position
    /\ applied \in 0..LogHead
    /\ acknowledged \subseteq 1..LogHead
    /\ FragmentVars = <<0, 0, 0, 0>>

AcknowledgedIsApplied ==
    \A position \in acknowledged:
        IF position \in 1..applied THEN AppliedPrefix[position] = position ELSE FALSE
Completes == <>(acknowledged = 1..MaxPosition)
\* Smoke configuration before the fragment instances land.
\* @smoke CONSTANT MaxPosition = 3
\* @smoke SPECIFICATION Spec
\* @smoke INVARIANT TypeOK AcknowledgedIsApplied
\* @smoke PROPERTY Completes
=============================================================================
