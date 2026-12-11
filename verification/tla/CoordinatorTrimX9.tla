--------------------------- MODULE CoordinatorTrimX9 ---------------------------
EXTENDS Integers

CONSTANT IgnoreParticipant, TrustRegistration
Participants == {1, 2}
Decision == 2

VARIABLES durable, published, registered, trimmed
vars == <<durable, published, registered, trimmed>>

Init ==
    /\ durable = [p \in Participants |-> 0]
    /\ published = [p \in Participants |-> 0]
    /\ registered = [p \in Participants |-> 0]
    /\ trimmed = FALSE

Register(p) ==
    /\ registered' = [registered EXCEPT ![p] = Decision]
    /\ UNCHANGED <<durable, published, trimmed>>

Land(p) ==
    /\ durable' = [durable EXCEPT ![p] = Decision]
    /\ UNCHANGED <<published, registered, trimmed>>

Publish(p) ==
    /\ published' = [published EXCEPT ![p] = durable[p]]
    /\ UNCHANGED <<durable, registered, trimmed>>

DropTail(p) ==
    /\ published[p] = Decision
    /\ durable' = [durable EXCEPT ![p] = 0]
    /\ UNCHANGED <<published, registered, trimmed>>

X9 ==
    trimmed => \A p \in Participants : durable[p] >= Decision \/ published[p] >= Decision

Trim ==
    /\ \A p \in (IF IgnoreParticipant THEN {1} ELSE Participants) :
           durable[p] >= Decision \/ published[p] >= Decision
           \/ (TrustRegistration /\ registered[p] >= Decision)
    /\ trimmed' = TRUE
    /\ UNCHANGED <<durable, published, registered>>

Next == Trim \/ \E p \in Participants : Register(p) \/ Land(p) \/ Publish(p) \/ DropTail(p)
Spec == Init /\ [][Next]_vars

===============================================================================
