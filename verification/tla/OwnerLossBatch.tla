------------------- MODULE OwnerLossBatch -------------------
EXTENDS Integers
CONSTANT Mutation
Owners == {1, 2}
VARIABLES pending, sealed, declared, refuted, returned
vars == <<pending, sealed, declared, refuted, returned>>

Init ==
    /\ pending = Owners
    /\ sealed = {}
    /\ declared = {}
    /\ refuted = {}
    /\ ~returned

Seal(s) ==
    /\ s \in pending
    /\ pending' = pending \ {s}
    /\ sealed' = sealed \cup {s}
    /\ UNCHANGED <<declared, refuted, returned>>

Refute(s) ==
    /\ s \in pending
    /\ pending' = pending \ {s}
    /\ refuted' = refuted \cup {s}
    /\ returned' = (Mutation = "AbortAfterRefusal")
    /\ UNCHANGED <<sealed, declared>>

Declare(s) ==
    /\ s \in sealed \ declared
    /\ declared' = declared \cup {s}
    /\ UNCHANGED <<pending, sealed, refuted, returned>>

Answer ==
    /\ pending = {}
    /\ sealed = declared
    /\ returned' = TRUE
    /\ UNCHANGED <<pending, sealed, declared, refuted>>

Next ==
    /\ ~returned
    /\ (Answer \/ \E s \in Owners : Seal(s) \/ Refute(s) \/ Declare(s))

Spec == Init /\ [][Next]_vars
SealsAreDeclared == returned => declared = sealed
BatchAnswersEveryOwner == returned => sealed \cup refuted = Owners
=============================================================
