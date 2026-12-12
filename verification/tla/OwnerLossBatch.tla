------------------- MODULE OwnerLossBatch -------------------
EXTENDS Integers
CONSTANT Mutation
Owners == {1, 2}
VARIABLES pending, sealed, declared, refuted, returned, recovering
vars == <<pending, sealed, declared, refuted, returned, recovering>>

Init ==
    /\ pending = Owners
    /\ sealed = {}
    /\ declared = {}
    /\ refuted = {}
    /\ ~returned
    /\ ~recovering

Seal(s) ==
    /\ s \in pending
    /\ pending' = pending \ {s}
    /\ sealed' = sealed \cup {s}
    /\ UNCHANGED <<declared, refuted, returned, recovering>>

Refute(s) ==
    /\ s \in pending
    /\ pending' = pending \ {s}
    /\ refuted' = refuted \cup {s}
    /\ returned' = (Mutation = "AbortAfterRefusal")
    /\ UNCHANGED <<sealed, declared, recovering>>

Declare(s) ==
    /\ s \in sealed \ declared
    /\ declared' = declared \cup {s}
    /\ UNCHANGED <<pending, sealed, refuted, returned, recovering>>

Answer ==
    /\ pending = {}
    /\ sealed = declared
    /\ returned' = TRUE
    /\ UNCHANGED <<pending, sealed, declared, refuted, recovering>>

Crash ==
    /\ ~recovering
    /\ sealed # declared
    /\ recovering' = TRUE
    /\ UNCHANGED <<pending, sealed, declared, refuted, returned>>

Resume ==
    /\ recovering
    /\ (sealed = declared \/ Mutation = "SkipResume")
    /\ recovering' = FALSE
    /\ UNCHANGED <<pending, sealed, declared, refuted, returned>>

Next ==
    /\ ~returned
    /\ (Crash \/ Resume
        \/ (~recovering /\ (Answer \/ \E s \in Owners : Seal(s) \/ Refute(s)))
        \/ \E s \in Owners : Declare(s))

Spec == Init /\ [][Next]_vars
SealsAreDeclared == returned => declared = sealed
BatchAnswersEveryOwner == returned => sealed \cup refuted = Owners
ResumeFinishesSeals == [][((recovering /\ ~recovering') => sealed = declared)]_vars
=============================================================
