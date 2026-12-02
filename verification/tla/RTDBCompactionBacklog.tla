------------------------ MODULE RTDBCompactionBacklog ------------------------
EXTENDS Naturals

CONSTANTS Initial, Burst, Service, Threshold, Mutation
VARIABLE backlog

Init ==
    backlog = [
        queued |-> Initial,
        atOpen |-> Initial,
        arrived |-> 0,
        applied |-> 0,
        publication |-> FALSE
    ]

Arrive ==
    /\ backlog.arrived < Burst
    /\ backlog' = [backlog EXCEPT !.queued = @ + 1, !.arrived = @ + 1]

Compact ==
    /\ 0 < backlog.queued
    /\ backlog.applied < Service
    /\ backlog' = [backlog EXCEPT !.queued = @ - 1, !.applied = @ + 1,
                                 !.publication = ~@]

OpenWindow ==
    /\ 0 < backlog.arrived + backlog.applied
    /\ backlog.queued = 0 \/ backlog.applied = Service \/ Mutation = "reset_early"
    /\ backlog' = [backlog EXCEPT !.atOpen = backlog.queued, !.arrived = 0, !.applied = 0]

Next == Arrive \/ Compact \/ OpenWindow
Spec == Init /\ [][Next]_backlog /\ WF_backlog(Compact) /\ WF_backlog(OpenWindow)

TypeOK ==
    /\ Initial \in Nat
    /\ 0 < Burst
    /\ Burst <= Service
    /\ 0 < Threshold
    /\ backlog.queued \in Nat
    /\ backlog.atOpen \in Nat
    /\ backlog.arrived \in 0..Burst
    /\ backlog.applied \in 0..Service
    /\ backlog.publication \in BOOLEAN

WorkConserved == backlog.queued + backlog.applied = backlog.atOpen + backlog.arrived
BacklogBound == backlog.queued <= Initial + Burst

RecurringPublications ==
    []<>(Threshold <= backlog.queued) =>
        ([]<>backlog.publication /\ []<>~backlog.publication)
=============================================================================
