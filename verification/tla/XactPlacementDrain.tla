------------------- MODULE XactPlacementDrain -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES waiting, ticket, ownerReady, elapsed, version
vars == <<waiting, ticket, ownerReady, elapsed, version>>

Init ==
    /\ waiting
    /\ ticket
    /\ ownerReady = FALSE
    /\ elapsed = 0
    /\ version = 20

Tick ==
    /\ waiting
    /\ elapsed = 0
    /\ elapsed' = 1
    /\ UNCHANGED <<waiting, ticket, ownerReady, version>>

OwnerSettles ==
    /\ waiting
    /\ ~ownerReady
    /\ ownerReady' = TRUE
    /\ UNCHANGED <<waiting, ticket, elapsed, version>>

Allocate ==
    /\ waiting
    /\ (ownerReady \/ Mutation = "AllocateBeforeDrain")
    /\ version' = version + 1
    /\ waiting' = FALSE
    /\ ticket' = FALSE
    /\ UNCHANGED <<ownerReady, elapsed>>

Timeout ==
    /\ waiting
    /\ ~ownerReady
    /\ elapsed = 1
    /\ Mutation # "WaitWithoutBound"
    /\ waiting' = FALSE
    /\ ticket' = (Mutation = "KeepTicket")
    /\ UNCHANGED <<ownerReady, elapsed, version>>

Next == Tick \/ OwnerSettles \/ Allocate \/ Timeout
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Allocate \/ Timeout)
NoVersionBeforeDrain == ~ownerReady => version = 20
NoLeakedTicket == ~waiting => ~ticket
DrainYields == <>~waiting
==========================================================================
