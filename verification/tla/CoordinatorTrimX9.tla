--------------------------- MODULE CoordinatorTrimX9 ---------------------------
EXTENDS Integers

CONSTANT IgnoreParticipant
Participants == {1, 2}
Decision == 2

VARIABLES durable, published, trimmed
vars == <<durable, published, trimmed>>

Init ==
    /\ durable = [p \in Participants |-> 0]
    /\ published = [p \in Participants |-> 0]
    /\ trimmed = FALSE

Land(p) ==
    /\ durable' = [durable EXCEPT ![p] = Decision]
    /\ UNCHANGED <<published, trimmed>>

Publish(p) ==
    /\ published' = [published EXCEPT ![p] = durable[p]]
    /\ UNCHANGED <<durable, trimmed>>

DropTail(p) ==
    /\ published[p] = Decision
    /\ durable' = [durable EXCEPT ![p] = 0]
    /\ UNCHANGED <<published, trimmed>>

X9 ==
    trimmed => \A p \in Participants : durable[p] >= Decision \/ published[p] >= Decision

Trim ==
    /\ \A p \in (IF IgnoreParticipant THEN {1} ELSE Participants) :
           durable[p] >= Decision \/ published[p] >= Decision
    /\ trimmed' = TRUE
    /\ UNCHANGED <<durable, published>>

Next == Trim \/ \E p \in Participants : Land(p) \/ Publish(p) \/ DropTail(p)
Spec == Init /\ [][Next]_vars

===============================================================================
