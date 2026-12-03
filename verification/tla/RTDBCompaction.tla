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

RetirementActors == 1..2
ArchivedVersion == 0
OldVersions == {ArchivedVersion} \cup RetirementActors

RetirementInit ==
    compaction = [
        closed |-> FALSE,
        replacement |-> "pending",
        uploads |-> {},
        readers |-> {},
        copies |-> {},
        versions |-> {ArchivedVersion},
        granted |-> FALSE,
        discovered |-> FALSE,
        owed |-> {},
        acknowledged |-> FALSE
    ]

RetirementAdmitUpload(writer) ==
    /\ ~compaction.closed
    /\ writer \notin compaction.uploads
    /\ compaction' = [compaction EXCEPT !.uploads = @ \cup {writer}]

RetirementFinishUpload(writer) ==
    /\ writer \in compaction.uploads
    /\ compaction' = [compaction EXCEPT
           !.uploads = @ \ {writer},
           !.versions = @ \cup {writer}]

RetirementCapture(reader) ==
    /\ ~compaction.closed \/ (compaction.acknowledged /\ Mutation = "forget_definition_fence")
    /\ reader \notin compaction.readers
    /\ compaction' = [compaction EXCEPT !.readers = @ \cup {reader}]

RetirementDecode(reader) ==
    /\ reader \in compaction.readers
    /\ reader \notin compaction.copies
    /\ ArchivedVersion \in compaction.versions
    /\ compaction' = [compaction EXCEPT !.copies = @ \cup {reader}]

RetirementRelease(reader) ==
    /\ reader \in compaction.readers
    /\ compaction' = [compaction EXCEPT !.readers = @ \ {reader}, !.copies = @ \ {reader}]

RetirementReplay(masked) ==
    LET result == IF masked THEN "clean" ELSE "tainted" IN
    /\ compaction.replacement # result
    /\ masked \/ Mutation = "replay_unscrubbed_replacement"
    /\ compaction' = [compaction EXCEPT !.replacement = result]

RetirementSwitch ==
    /\ ~compaction.closed
    /\ compaction.replacement # "pending"
    /\ compaction' = [compaction EXCEPT !.closed = TRUE]

RetirementGrant ==
    /\ compaction.closed
    /\ ~compaction.granted
    /\ compaction.readers = {} \/ Mutation = "skip_reader_drain"
    /\ compaction.uploads = {} \/ Mutation = "skip_upload_settlement"
    /\ compaction' = [compaction EXCEPT !.granted = TRUE]

RetirementInventory ==
    /\ compaction.granted
    /\ ~compaction.discovered
    /\ compaction' = [compaction EXCEPT
           !.discovered = TRUE,
           !.owed = IF Mutation = "skip_noncurrent_versions"
                    THEN compaction.versions \ {ArchivedVersion}
                    ELSE compaction.versions]

RetirementSettle ==
    /\ compaction.owed # {}
    /\ compaction' = [compaction EXCEPT !.versions = @ \ compaction.owed, !.owed = {}]

RetirementAcknowledge ==
    /\ compaction.discovered
    /\ compaction.owed = {}
    /\ ~compaction.acknowledged
    /\ compaction' = [compaction EXCEPT !.acknowledged = TRUE]

RetirementNext ==
    \/ \E actor \in RetirementActors:
        \/ RetirementAdmitUpload(actor) \/ RetirementFinishUpload(actor)
        \/ RetirementCapture(actor) \/ RetirementDecode(actor) \/ RetirementRelease(actor)
    \/ \E masked \in BOOLEAN: RetirementReplay(masked)
    \/ RetirementSwitch \/ RetirementGrant \/ RetirementInventory
    \/ RetirementSettle \/ RetirementAcknowledge

RetirementSpec ==
    /\ RetirementInit /\ [][RetirementNext]_compaction
    /\ WF_compaction(RetirementReplay(TRUE))
    /\ WF_compaction(RetirementSwitch)
    /\ \A actor \in RetirementActors: WF_compaction(RetirementFinishUpload(actor))
    /\ \A actor \in RetirementActors: WF_compaction(RetirementRelease(actor))
    /\ WF_compaction(RetirementGrant) /\ WF_compaction(RetirementInventory)
    /\ WF_compaction(RetirementSettle) /\ WF_compaction(RetirementAcknowledge)

RetirementTypeOK ==
    /\ compaction.closed \in BOOLEAN
    /\ compaction.replacement \in {"pending", "clean", "tainted"}
    /\ compaction.uploads \subseteq RetirementActors
    /\ compaction.readers \subseteq RetirementActors
    /\ compaction.copies \subseteq compaction.readers
    /\ compaction.versions \subseteq OldVersions
    /\ compaction.owed \subseteq compaction.versions
    /\ compaction.granted \in BOOLEAN
    /\ compaction.discovered \in BOOLEAN
    /\ compaction.acknowledged \in BOOLEAN

NoRetiredStorage == compaction.acknowledged => compaction.versions = {}
NoRetiredReaderCopy == compaction.acknowledged => compaction.copies = {}
NoReopenedDefinition == compaction.acknowledged => compaction.readers = {}
NoRestoredErasedPayload == compaction.replacement # "tainted"
PreservesScrubbedReplacement == compaction.closed => compaction.replacement = "clean"
CompletesRetirement == <>compaction.acknowledged

PackEvidenceInit ==
    compaction = [
        staged |-> FALSE,
        published |-> FALSE,
        present |-> FALSE,
        cached |-> FALSE,
        checked |-> FALSE,
        presentAtCheck |-> FALSE,
        submitted |-> FALSE,
        presentAtSubmit |-> FALSE
    ]

PackStage ==
    /\ ~compaction.staged /\ ~compaction.published
    /\ compaction' = [compaction EXCEPT !.staged = TRUE]

PackPublish ==
    /\ compaction.staged
    /\ compaction' = [compaction EXCEPT !.staged = FALSE, !.published = TRUE, !.present = TRUE]

PackCache ==
    /\ compaction.present /\ ~compaction.cached
    /\ compaction' = [compaction EXCEPT !.cached = TRUE]

PackCollect ==
    /\ compaction.present
    /\ ~compaction.checked \/ compaction.submitted \/ Mutation = "release_pack_before_submit"
    /\ compaction' = [compaction EXCEPT !.present = FALSE]

PackObserve ==
    /\ ~compaction.checked
    /\ compaction.present
       \/ (Mutation = "trust_staged_pack" /\ compaction.staged)
       \/ (Mutation = "trust_cached_pack" /\ compaction.cached)
    /\ compaction' = [compaction EXCEPT !.checked = TRUE, !.presentAtCheck = compaction.present]

PackSubmit ==
    /\ compaction.checked /\ ~compaction.submitted
    /\ compaction' = [compaction EXCEPT !.submitted = TRUE, !.presentAtSubmit = compaction.present]

PackEvidenceNext == PackStage \/ PackPublish \/ PackCache \/ PackCollect \/ PackObserve \/ PackSubmit
PackEvidenceSpec == PackEvidenceInit /\ [][PackEvidenceNext]_compaction
PackEvidenceFairSpec == PackEvidenceSpec /\ WF_compaction(PackSubmit)

CheckRequiresStoredPack == compaction.checked => compaction.presentAtCheck
SubmitRequiresStoredPack == compaction.submitted => compaction.presentAtSubmit
PackHeldObjectReadable == compaction.checked /\ ~compaction.submitted => compaction.present
NeverSubmitsStoredPack == ~(compaction.submitted /\ compaction.presentAtSubmit)
PackObservationCompletes == compaction.checked ~> compaction.submitted

PublicationTagInit ==
    compaction = [oldKey |-> "original", freshKey |-> FALSE, request |-> "open"]

PublicationTagSubmit ==
    /\ compaction.request = "open" /\ compaction.oldKey = "original"
    /\ compaction' = [compaction EXCEPT !.request = "pending"]

PublicationTagReplace ==
    /\ Mutation \in {"reusable_name_exact_identity", "retire_by_tag"}
    /\ compaction.oldKey = "original"
    /\ \E replacement \in {"equal_tag_replacement", "distinct_tag_replacement"}:
        compaction' = [compaction EXCEPT !.oldKey = replacement]

PublicationTagPublishFresh ==
    /\ ~compaction.freshKey
    /\ compaction' = [compaction EXCEPT !.freshKey = TRUE]

PublicationTagApply ==
    LET matches == compaction.oldKey = "original"
                \/ (Mutation = "retire_by_tag" /\ compaction.oldKey = "equal_tag_replacement")
    IN /\ compaction.request = "pending"
       /\ compaction' = [compaction EXCEPT
              !.request = "applied",
              !.oldKey = IF matches THEN "retired" ELSE @]

PublicationTagNext ==
    PublicationTagSubmit \/ PublicationTagReplace \/ PublicationTagPublishFresh \/ PublicationTagApply
PublicationTagSpec == PublicationTagInit /\ [][PublicationTagNext]_compaction

SameKeyReplacementSurvives ==
    compaction.oldKey \in {"equal_tag_replacement", "distinct_tag_replacement"} =>
        compaction'.oldKey = compaction.oldKey
TagReplacementSafe == [][SameKeyReplacementSurvives]_compaction
NeverRetiresAndPublishes == ~(compaction.oldKey = "retired" /\ compaction.freshKey)
NeverFinishesAfterSameTagReplacement ==
    ~(compaction.oldKey = "equal_tag_replacement" /\ compaction.request = "applied")

PackAbsent == 0
PackOriginal == 1
PackReplacement == 2
PackForkCopy == 3

PackBindingInit ==
    \E cached \in {PackAbsent, PackOriginal}:
        compaction = [current |-> PackOriginal, cached |-> cached, head |-> PackAbsent,
                      trailer |-> PackAbsent, index |-> PackAbsent, body |-> PackAbsent]

PackBindingReplace ==
    /\ compaction.current = PackOriginal
    /\ \E version \in {PackAbsent, PackReplacement, PackForkCopy}:
        compaction' = [compaction EXCEPT !.current = version]

PackBindingObserve ==
    LET reuse == compaction.cached = compaction.current
        reuseCopy == compaction.cached = PackOriginal /\ compaction.current = PackForkCopy
                    /\ Mutation = "reuse_copied_index"
    IN /\ compaction.head = PackAbsent /\ compaction.current # PackAbsent
       /\ compaction.cached = PackAbsent \/ reuse \/ compaction.current = PackForkCopy
          \/ Mutation = "rebind_same_path"
       /\ compaction' = [compaction EXCEPT
              !.head = compaction.current,
              !.trailer = IF reuse THEN compaction.current ELSE PackAbsent,
              !.index = IF reuse \/ reuseCopy THEN compaction.cached ELSE PackAbsent]

PackBindingReadTrailer ==
    /\ compaction.head # PackAbsent /\ compaction.current # PackAbsent
    /\ compaction.trailer = PackAbsent /\ compaction.index = PackAbsent
    /\ compaction.current = compaction.head \/ Mutation = "ignore_trailer_version"
    /\ compaction' = [compaction EXCEPT !.trailer = compaction.current]

PackBindingReadIndex ==
    /\ compaction.trailer # PackAbsent /\ compaction.current # PackAbsent
    /\ compaction.index = PackAbsent
    /\ compaction.current = compaction.head \/ Mutation = "ignore_index_version"
    /\ compaction' = [compaction EXCEPT !.index = compaction.current]

PackBindingReadMember ==
    /\ compaction.index # PackAbsent /\ compaction.current # PackAbsent
    /\ compaction.body = PackAbsent
    /\ compaction.current = compaction.index \/ Mutation = "ignore_member_version"
    /\ compaction' = [compaction EXCEPT !.body = compaction.current]

PackBindingNext == PackBindingReplace \/ PackBindingObserve \/ PackBindingReadTrailer
                   \/ PackBindingReadIndex \/ PackBindingReadMember
PackBindingSpec == PackBindingInit /\ [][PackBindingNext]_compaction

TrailerCoherent == compaction.trailer # PackAbsent => compaction.trailer = compaction.head
IndexCoherent == compaction.index # PackAbsent =>
    compaction.index = compaction.trailer /\ compaction.index = compaction.head
MemberCoherent == compaction.body # PackAbsent => compaction.body = compaction.index
CachedPathStable == compaction.cached = PackOriginal => compaction.head # PackReplacement
NeverReadsCopy == ~(compaction.cached = PackOriginal /\ compaction.body = PackForkCopy)
NeverReadsOriginal == ~(compaction.cached = PackAbsent /\ compaction.body = PackOriginal)

PublicationVersionInit ==
    compaction = [latest |-> 0, acknowledged |-> FALSE, checkedBody |-> 0,
                  matchedAttempt |-> FALSE, catalog |-> 0, retirement |-> 0]

PublicationVersionWrite ==
    /\ compaction.latest = 0
    /\ \E acknowledged \in BOOLEAN:
        compaction' = [compaction EXCEPT !.latest = 1, !.acknowledged = acknowledged]

PublicationVersionReplace ==
    /\ compaction.latest = 1
    /\ \E version \in {2, 3}: compaction' = [compaction EXCEPT !.latest = version]

PublicationVersionVerify ==
    /\ compaction.catalog = 0 /\ compaction.checkedBody = 0
    /\ compaction.latest \in {1, 3}
    /\ compaction' = [compaction EXCEPT !.checkedBody = compaction.latest]

PublicationVersionBindAcknowledged ==
    /\ compaction.catalog = 0 /\ compaction.acknowledged
    /\ compaction' = [compaction EXCEPT
           !.catalog = IF Mutation = "head_after_write" THEN compaction.latest ELSE 1]

PublicationVersionBindVerified ==
    /\ compaction.catalog = 0 /\ compaction.checkedBody # 0
    /\ compaction' = [compaction EXCEPT
           !.catalog = IF Mutation = "head_after_read" THEN compaction.latest ELSE compaction.checkedBody]

PublicationVersionRecoverAttempt ==
    /\ compaction.catalog = 0 /\ ~compaction.acknowledged /\ compaction.latest # 0
    /\ compaction.latest = 1 \/ Mutation = "ignore_attempt"
    /\ compaction' = [compaction EXCEPT !.matchedAttempt = (compaction.latest = 1), !.catalog = compaction.latest]

PublicationVersionRetire ==
    /\ compaction.catalog # 0 /\ compaction.retirement = 0
    /\ compaction.latest = compaction.catalog \/ Mutation = "ignore_publication"
    /\ compaction' = [compaction EXCEPT !.retirement = compaction.latest]

PublicationVersionNext ==
    \/ PublicationVersionWrite \/ PublicationVersionReplace \/ PublicationVersionVerify
    \/ PublicationVersionBindAcknowledged \/ PublicationVersionBindVerified
    \/ PublicationVersionRecoverAttempt \/ PublicationVersionRetire
PublicationVersionSpec == PublicationVersionInit /\ [][PublicationVersionNext]_compaction

VerifiedVersions == {compaction.checkedBody} \cup
    (IF compaction.acknowledged \/ compaction.matchedAttempt THEN {1} ELSE {})
BindsCheckedVersion == compaction.catalog = 0 \/ compaction.catalog \in VerifiedVersions
RetirementMatchesBinding == compaction.retirement = 0 \/ compaction.retirement = compaction.catalog
LostReplyWitness == ~(compaction.matchedAttempt /\ compaction.retirement = 1)
VerifiedRetryWitness == ~(compaction.checkedBody = 3 /\ compaction.retirement = 3)
=============================================================================
