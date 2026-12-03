--------------------------- MODULE RTDBCompaction ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Mutation
VARIABLE compaction

Source == 0
Outputs == 1..3
OverlapGenerations == 1..2
Buckets == 0..3
Names == {Source} \cup Outputs
Idle == 0
Group(name) == {name} \X Buckets

Init ==
    compaction = [
        live |-> {Source},
        members |-> {},
        staged |-> {},
        data |-> {Source},
        metadata |-> {Source},
        allocated |-> {},
        ended |-> {},
        granted |-> {},
        producer |-> Idle,
        requested |-> Idle,
        pending |-> Idle,
        published |-> Idle,
        unmasked |-> {},
        unmaskedAfterErase |-> {},
        erased |-> FALSE,
        crashed |-> FALSE,
        reader |-> {}
    ]

Allocate(name, masked) ==
    /\ compaction.published = Idle
    /\ compaction.producer = Idle
    /\ compaction.requested = Idle
    /\ compaction.pending = Idle
    /\ name \notin compaction.allocated
    /\ ~masked \/ compaction.erased
    /\ ~compaction.erased \/ masked \/ Mutation = "plan_without_erase_mask"
    /\ compaction' = [compaction EXCEPT
           !.allocated = @ \cup {name},
           !.producer = name,
           !.unmasked = IF masked THEN @ ELSE @ \cup {name},
           !.unmaskedAfterErase = IF compaction.erased /\ ~masked THEN @ \cup {name} ELSE @]

PutData(name) ==
    /\ compaction.producer = name
    /\ name \notin compaction.data
    /\ compaction' = [compaction EXCEPT !.data = @ \cup {name}]

PutMetadata(name) ==
    /\ compaction.producer = name
    /\ name \in compaction.data
    /\ name \notin compaction.metadata
    /\ compaction' = [compaction EXCEPT
           !.metadata = @ \cup {name},
           !.live = IF Mutation = "retire_early_parent" THEN {} ELSE @,
           !.members = IF Mutation = "expose_early_group_member" THEN @ \cup {<<name, 0>>} ELSE @]

EndProducer(name) ==
    /\ compaction.producer = name
    /\ compaction.published = Idle
    /\ ~compaction.crashed
    /\ compaction' = [compaction EXCEPT
           !.producer = Idle,
           !.ended = @ \cup {name},
           !.crashed = TRUE]

Submit(name) ==
    /\ compaction.published = Idle
    /\ compaction.producer = name
    /\ compaction.requested = Idle
    /\ compaction.pending = Idle
    /\ name \in compaction.data
    /\ name \in compaction.metadata \/ Mutation = "publish_before_metadata"
    /\ compaction' = [compaction EXCEPT !.requested = name]

Admit(name) ==
    /\ compaction.requested = name
    /\ (compaction.producer = name /\ name \notin compaction.granted)
       \/ Mutation = "skip_producer_admission"
    /\ compaction' = [compaction EXCEPT !.requested = Idle, !.pending = name]

Discard(name) ==
    /\ compaction.requested = name
    /\ name \in compaction.ended
    /\ compaction' = [compaction EXCEPT !.requested = Idle]

Apply(name) ==
    /\ compaction.pending = name
    /\ Source \in compaction.live
    /\ IF compaction.erased /\ name \in compaction.unmasked /\ Mutation # "skip_erase_freshness"
       THEN compaction' = [compaction EXCEPT
              !.pending = Idle,
              !.producer = Idle,
              !.ended = @ \cup {name}]
       ELSE compaction' = [compaction EXCEPT
              !.live = {name},
              !.members = IF Mutation = "publish_incomplete_group"
                          THEN Group(name) \ {<<name, 3>>}
                          ELSE IF Mutation = "publish_mixed_group"
                               THEN (Group(name) \ {<<name, 3>>})
                                    \cup {<<IF name = 1 THEN 2 ELSE 1, 3>>}
                               ELSE Group(name),
              !.pending = Idle,
              !.producer = Idle,
              !.published = name,
              !.ended = @ \cup {name}]

Erase ==
    /\ ~compaction.erased
    /\ compaction.published = Idle
    /\ compaction.pending = Idle
    /\ compaction' = [compaction EXCEPT !.erased = TRUE]

Capture ==
    /\ compaction.reader = {}
    /\ Cardinality(compaction.live) = 1
    /\ compaction' = [compaction EXCEPT !.reader = compaction.live]

Release ==
    /\ compaction.reader # {}
    /\ compaction' = [compaction EXCEPT !.reader = {}]

Grant(name) ==
    /\ name \notin compaction.live
    /\ name \notin compaction.granted
    /\ compaction.pending = Idle \/ name # compaction.pending
    /\ name \notin compaction.reader
    /\ name = Source \/ name \in compaction.ended
    /\ compaction' = [compaction EXCEPT !.granted = @ \cup {name}]

Settle(name) ==
    /\ name \in compaction.granted
    /\ name \in (compaction.data \cup compaction.metadata)
    /\ compaction' = [compaction EXCEPT !.data = @ \ {name}, !.metadata = @ \ {name}]

Progress == \E name \in Outputs:
    (\E masked \in BOOLEAN: Allocate(name, masked)) \/ PutData(name) \/ PutMetadata(name)
    \/ Submit(name) \/ Admit(name) \/ Apply(name) \/ Discard(name)
Next ==
    \/ Progress
    \/ \E name \in Outputs: EndProducer(name)
    \/ \E name \in Names: Grant(name) \/ Settle(name)
    \/ Capture
    \/ Release
    \/ Erase

Spec == Init /\ [][Next]_compaction /\ WF_compaction(Progress)

StageMember(generation, bucket) ==
    /\ ~ (\E later \in OverlapGenerations:
              later >= generation /\ <<later, bucket>> \in compaction.staged)
    /\ compaction' = [compaction EXCEPT !.staged = @ \cup {<<generation, bucket>>}]

ActivateStaged(generation) ==
    /\ generation > compaction.published
    /\ IF Mutation = "trust_bucket_watermark"
        THEN \A bucket \in Buckets: \E later \in OverlapGenerations:
                 later >= generation /\ <<later, bucket>> \in compaction.staged
        ELSE Group(generation) \subseteq compaction.staged
    /\ compaction' = [compaction EXCEPT
           !.live = {generation},
           !.members = compaction.staged \cap Group(generation),
           !.data = @ \cup {generation},
           !.metadata = @ \cup {generation},
           !.allocated = @ \cup {generation},
           !.unmasked = @ \cup {generation},
           !.published = generation]

OverlapNext ==
    \/ \E generation \in OverlapGenerations, bucket \in Buckets: StageMember(generation, bucket)
    \/ \E generation \in OverlapGenerations: ActivateStaged(generation)

OverlapSpec == Init /\ [][OverlapNext]_compaction

TypeOK ==
    /\ compaction.live \in SUBSET Names
    /\ compaction.members \in SUBSET (Outputs \X Buckets)
    /\ compaction.staged \in SUBSET (OverlapGenerations \X Buckets)
    /\ compaction.data \in SUBSET Names
    /\ compaction.metadata \in SUBSET Names
    /\ compaction.allocated \in SUBSET Outputs
    /\ compaction.ended \in SUBSET compaction.allocated
    /\ compaction.granted \in SUBSET Names
    /\ compaction.producer \in {Idle} \cup compaction.allocated
    /\ compaction.requested \in {Idle} \cup compaction.allocated
    /\ compaction.pending \in {Idle} \cup compaction.allocated
    /\ compaction.published \in {Idle} \cup compaction.allocated
    /\ compaction.unmasked \in SUBSET compaction.allocated
    /\ compaction.unmaskedAfterErase \in SUBSET compaction.unmasked
    /\ compaction.erased \in BOOLEAN
    /\ compaction.crashed \in BOOLEAN
    /\ compaction.reader \in SUBSET Names
    /\ Cardinality(compaction.reader) <= 1

AtomicReplacement ==
    IF compaction.published = Idle
    THEN compaction.live = {Source}
    ELSE compaction.live = {compaction.published}

PublishedOutputReadable == compaction.live \subseteq (compaction.data \cap compaction.metadata)
NoGrantedInCatalog == compaction.live \cap compaction.granted = {}
NoPendingGrant == compaction.pending = Idle \/ compaction.pending \notin compaction.granted
ErasureFresh ==
    compaction.erased /\ compaction.published # Idle =>
        compaction.published \notin compaction.unmasked
EraseMaskBeforeWrite == compaction.data \cap compaction.unmaskedAfterErase = {}
Keys(name) ==
    IF name \notin compaction.data THEN {}
    ELSE IF name = Source THEN
        IF compaction.erased THEN {"retained"} ELSE {"retained", "erased"}
    ELSE IF name \in compaction.unmasked THEN {"retained", "erased"} ELSE {"retained"}
CopiesFor(bucket) ==
    (IF Source \in compaction.live THEN 1 ELSE 0) +
    Cardinality({member \in compaction.members: member[2] = bucket})
ExactCoverage ==
    /\ UNION {Keys(name): name \in compaction.live} =
        (IF compaction.erased THEN {"retained"} ELSE {"retained", "erased"})
    /\ \A bucket \in Buckets: CopiesFor(bucket) = 1
    /\ compaction.members = (IF compaction.published = Idle THEN {} ELSE Group(compaction.published))
HeldInputReadable ==
    compaction.reader \subseteq ((compaction.data \cap compaction.metadata) \ compaction.granted)

OnlyParentsCaptured == compaction.reader \subseteq {Source}
NoReplacementActivated == compaction.published = Idle

EventuallyCompacted == (Source \in compaction.live) ~> (compaction.published # Idle)
=============================================================================
