--------------------------- MODULE RTDBCompaction ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Mutation
VARIABLE compaction

Source == 0
Outputs == 1..3
Names == {Source} \cup Outputs
Idle == 0

Init ==
    compaction = [
        live |-> {Source},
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
        erased |-> FALSE,
        crashed |-> FALSE,
        reader |-> FALSE
    ]

Allocate(name) ==
    /\ compaction.published = Idle
    /\ compaction.producer = Idle
    /\ compaction.requested = Idle
    /\ compaction.pending = Idle
    /\ name \notin compaction.allocated
    /\ compaction' = [compaction EXCEPT
           !.allocated = @ \cup {name},
           !.producer = name,
           !.unmasked = IF compaction.erased THEN @ ELSE @ \cup {name}]

PutData(name) ==
    /\ compaction.producer = name
    /\ name \notin compaction.data
    /\ compaction' = [compaction EXCEPT !.data = @ \cup {name}]

PutMetadata(name) ==
    /\ compaction.producer = name
    /\ name \in compaction.data
    /\ name \notin compaction.metadata
    /\ compaction' = [compaction EXCEPT !.metadata = @ \cup {name}]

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
    /\ Source \in compaction.live
    /\ ~compaction.reader
    /\ compaction' = [compaction EXCEPT !.reader = TRUE]

Release ==
    /\ compaction.reader
    /\ compaction' = [compaction EXCEPT !.reader = FALSE]

Grant(name) ==
    /\ name \notin compaction.live
    /\ name \notin compaction.granted
    /\ compaction.pending = Idle \/ name # compaction.pending
    /\ IF name = Source THEN ~compaction.reader ELSE name \in compaction.ended
    /\ compaction' = [compaction EXCEPT !.granted = @ \cup {name}]

Settle(name) ==
    /\ name \in compaction.granted
    /\ name \in (compaction.data \cup compaction.metadata)
    /\ compaction' = [compaction EXCEPT !.data = @ \ {name}, !.metadata = @ \ {name}]

Progress == \E name \in Outputs:
    Allocate(name) \/ PutData(name) \/ PutMetadata(name)
    \/ Submit(name) \/ Admit(name) \/ Apply(name) \/ Discard(name)
Next ==
    \/ Progress
    \/ \E name \in Outputs: EndProducer(name)
    \/ \E name \in Names: Grant(name) \/ Settle(name)
    \/ Capture
    \/ Release
    \/ Erase

Spec == Init /\ [][Next]_compaction /\ WF_compaction(Progress)

TypeOK ==
    /\ compaction.live \in SUBSET Names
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
    /\ compaction.erased \in BOOLEAN
    /\ compaction.crashed \in BOOLEAN
    /\ compaction.reader \in BOOLEAN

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
Keys(name) ==
    IF name \notin compaction.data THEN {}
    ELSE IF name = Source THEN
        IF compaction.erased THEN {"retained"} ELSE {"retained", "erased"}
    ELSE IF name \in compaction.unmasked THEN {"retained", "erased"} ELSE {"retained"}
ExactCoverage ==
    UNION {Keys(name): name \in compaction.live} =
        (IF compaction.erased THEN {"retained"} ELSE {"retained", "erased"})
HeldInputReadable ==
    compaction.reader => Source \in ((compaction.data \cap compaction.metadata) \ compaction.granted)

EventuallyCompacted == (Source \in compaction.live) ~> (compaction.published # Idle)
=============================================================================
