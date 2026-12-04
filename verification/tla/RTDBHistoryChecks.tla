--------------------------- MODULE RTDBHistoryChecks ---------------------------
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS Requests, MaxTerm, Mutation, CopyOnRead
VARIABLE checked

NoRequest == 0
Prefix(n) == SubSeq(checked.log, 1, n)
Ids(prefix) == {prefix[i].id : i \in 1..Len(prefix)}
Batch(id) == <<[key |-> "debit", value |-> id],
               [key |-> "credit", value |-> id]>>

Init ==
    checked = [log |-> <<>>,
               applied |-> 0,
               acked |-> {},
               term |-> 1,
               pending |-> [id |-> NoRequest, epoch |-> 0],
               up |-> TRUE,
               liveRoot |-> 0,
               objects |-> {0},
               checkpoints |-> [root \in 0..1 |-> 0],
               readBasis |-> -1,
               readRoot |-> -1,
               readHistory |-> <<>>]

Resolve(id) ==
    /\ checked.up
    /\ checked.pending.id = NoRequest
    /\ id \notin Ids(checked.log) \/ Mutation = "duplicate_retry"
    /\ checked' = [checked EXCEPT !.pending = [id |-> id, epoch |-> checked.term]]

DurableAppend ==
    LET pending == checked.pending
        facts == IF Mutation = "torn_batch"
                 THEN SubSeq(Batch(pending.id), 1, 1)
                 ELSE Batch(pending.id)
    IN /\ checked.up
       /\ pending.id \in Requests
       /\ Len(checked.log) < Cardinality(Requests)
       /\ pending.id \notin Ids(checked.log) \/ Mutation = "duplicate_retry"
       /\ pending.epoch = checked.term \/ Mutation = "stale_term"
       /\ checked' = [checked EXCEPT
              !.log = Append(@, [id |-> pending.id, epoch |-> pending.epoch,
                                  authority |-> checked.term, facts |-> facts]),
              !.pending = [id |-> NoRequest, epoch |-> 0]]

Apply ==
    /\ checked.up
    /\ checked.applied < Len(checked.log)
    /\ checked' = [checked EXCEPT
           !.applied = @ + 1,
           !.readHistory = IF Mutation = "move_pin" /\ checked.readBasis # -1
                           THEN Prefix(checked.applied + 1) ELSE @]

Ack(id) ==
    /\ checked.up
    /\ id \notin checked.acked
    /\ id \in Ids(Prefix(checked.applied))
       \/ (Mutation = "early_ack" /\ checked.pending.id = id)
    /\ checked' = [checked EXCEPT !.acked = @ \cup {id}]

Handover ==
    /\ checked.up
    /\ checked.term < MaxTerm
    /\ checked' = [checked EXCEPT !.term = @ + 1]

DiscardStaged ==
    /\ checked.pending.id \in Requests
    /\ checked.pending.epoch < checked.term
    /\ checked' = [checked EXCEPT !.pending = [id |-> NoRequest, epoch |-> 0]]

Crash ==
    /\ checked.up
    /\ checked' = [checked EXCEPT
           !.up = FALSE,
           !.applied = checked.checkpoints[checked.liveRoot]]

Recover ==
    /\ ~checked.up
    /\ checked.liveRoot \in checked.objects
    /\ checked' = [checked EXCEPT !.up = TRUE]

WriteReplacement ==
    /\ checked.up
    /\ checked.liveRoot = 0
    /\ 1 \notin checked.objects
    /\ checked' = [checked EXCEPT
           !.objects = @ \cup {1},
           !.checkpoints[1] = checked.applied]

PublishReplacement ==
    /\ checked.up
    /\ checked.liveRoot = 0
    /\ 1 \in checked.objects \/ Mutation = "undurable_publish"
    /\ checked' = [checked EXCEPT !.liveRoot = 1]

Pin ==
    /\ checked.up
    /\ checked.readBasis = -1
    /\ checked.liveRoot \in checked.objects
    /\ checked' = [checked EXCEPT
           !.readBasis = checked.applied,
           !.readHistory = Prefix(checked.applied),
           !.readRoot = IF CopyOnRead THEN -1 ELSE checked.liveRoot]

Release ==
    /\ checked.readBasis # -1
    /\ checked' = [checked EXCEPT !.readBasis = -1, !.readRoot = -1, !.readHistory = <<>>]

Collect ==
    /\ checked.up
    /\ checked.liveRoot = 1
    /\ 0 \in checked.objects
    /\ checked.readRoot # 0 \/ Mutation = "collect_pinned"
    /\ checked' = [checked EXCEPT !.objects = @ \ {0}]

Next ==
    \/ \E id \in Requests : Resolve(id) \/ Ack(id)
    \/ DurableAppend \/ Apply \/ Handover \/ DiscardStaged \/ Crash \/ Recover
    \/ WriteReplacement \/ PublishReplacement \/ Pin \/ Release \/ Collect

EventuallyAcknowledged ==
    (<>[]checked.up) =>
        \A id \in Requests : ((id \in Ids(checked.log)) ~> (id \in checked.acked))

Bounds ==
    /\ checked.applied \in 0..Len(checked.log)
    /\ checked.readBasis \in {-1} \cup (0..Len(checked.log))
    /\ checked.liveRoot \in 0..1
    /\ checked.objects \subseteq (0..1)

AckHasDurableBatch == checked.acked \subseteq Ids(checked.log)
UniqueRequest == Cardinality(Ids(checked.log)) = Len(checked.log)
WholeBatches == \A i \in 1..Len(checked.log) : checked.log[i].facts = Batch(checked.log[i].id)
Fenced == \A i \in 1..Len(checked.log) : checked.log[i].epoch = checked.log[i].authority
RootDurable == checked.liveRoot \in checked.objects
PinReachable == checked.readRoot = -1 \/ checked.readRoot \in checked.objects
PinStable == checked.readBasis = -1 \/ checked.readHistory = Prefix(checked.readBasis)

=============================================================================
