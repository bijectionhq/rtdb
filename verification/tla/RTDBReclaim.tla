---------------------------- MODULE RTDBReclaim ----------------------------
EXTENDS Integers, FiniteSets

CONSTANTS Profile, Mutation

VARIABLE state

Vars == <<state>>
BaseResidenceReplay == Profile = "residence-replay"
ExtendedResidenceReplay == Profile = "residence-authority-replay"
ResidenceReplay == BaseResidenceReplay \/ ExtendedResidenceReplay
AuthorityComposition == Profile = "authority-composition"
LogicalFloorProfile == Profile = "residence-logical-floor"
ResidenceProfile == Profile = "residence" \/ LogicalFloorProfile \/ AuthorityComposition

ledger == state.ledger
term == state.term
head == state.head
hold == state.hold
installedAtAppend == state.installedAtAppend
reader == state.reader
secondReader == state.secondReader
secondIO == state.secondIO
io == state.io
fork == state.fork
attempt == state.attempt
present == state.present
latePut == state.latePut
grantEpoch == state.grantEpoch
grantUnder == state.grantUnder
orphanGrantEpoch == state.orphanGrantEpoch
Serving == state.residence = "live"
ForkNeedsSource == fork = "live" /\ ~state.forkRetargeted
ForkCut == state.forkCut
cache == state.cache
retryScan == state.retryScan
RetryProfile == Profile = "retry"
body == state.bodyDependency
repair == state.repairInventory
prefix == state.prefix
clock == state.receiptClock
transport == state.transport
ordered == state.orderedDelivery
OrderedProfile == Profile = "ordered-reader"
ReplicaProfile == Profile \in {"replica-reader", "replica-archive"}
ReplicaReaders == {1, 2}
ReplicaOffsets == 0..2
NoPin == 3
replica == state.replica
retirement == state.retirement
RetirementProfile == Profile = "residence-retirement"
NoGeneration == 3
RetirementObjects == {"old", "shared", "new", "retirement-replacement"}
RetirementNeeds(cut) == CASE cut = 0 -> {"old", "shared"}
                             [] cut = 1 -> {"shared", "new"}
                             [] cut = 2 -> {"new", "retirement-replacement"}
                             [] OTHER -> {}
RetiredAt(name) == CASE name = "old" -> 1
                        [] name = "shared" -> IF Mutation = "retire-shared-early" THEN 1 ELSE 2
                        [] OTHER -> NoGeneration
RetirementReaderCuts == {retirement.reader, retirement.io, retirement.recovery,
                         retirement.checkpoint, retirement.fork} \ {NoGeneration}
AccountedRetirementCuts ==
    ({retirement.reader}
    \cup (IF Mutation = "retirement-forgets-io" THEN {} ELSE {retirement.io})
    \cup (IF Mutation = "retirement-forgets-recovery" THEN {} ELSE {retirement.recovery})
    \cup (IF Mutation = "retirement-forgets-checkpoint" THEN {} ELSE {retirement.checkpoint})
    \cup (IF Mutation = "retirement-forgets-fork" THEN {} ELSE {retirement.fork})) \ {NoGeneration}
RetirementClaimedNeeds(cut) == RetirementNeeds(cut) \
    (IF Mutation = "retire-shared-early" /\ RetiredAt("shared") <= cut THEN {"shared"} ELSE {})
RetirementRoots == UNION {RetirementNeeds(cut) : cut \in RetirementReaderCuts \cup {retirement.head}}
PublicationRetirementProfile == Profile = "retirement-publication"
publicationRetirement == state.publicationRetirement
OriginalPublication == "retirement-publication-original"
ReplacementPublication == "retirement-publication-replacement"
PublicationNames == {OriginalPublication, ReplacementPublication}
PublicationReaderNames == IF publicationRetirement.reader <= 0 /\ publicationRetirement.reader # -2
    THEN {OriginalPublication} ELSE IF publicationRetirement.reader = 2 THEN {ReplacementPublication} ELSE {}
PublicationHeadNames == CASE publicationRetirement.installed = 0 -> {OriginalPublication}
                             [] publicationRetirement.installed = 2 -> {ReplacementPublication}
                             [] OTHER -> {}

RepairAnchorProfile == Profile = "repair-anchor-retention"
repairAnchor == state.repairAnchor
RepairAnchorFiles == [cut \in 0..2 |-> CASE cut = 0 -> {"repair-catalog-0", "repair-table-0", "repair-offload-0"}
    [] cut = 1 -> {"repair-catalog-1", "repair-table-1", "repair-offload-1"}
    [] OTHER -> {"repair-catalog-2", "repair-table-2", "repair-offload-2"}]
RepairFiles == UNION {RepairAnchorFiles[cut] : cut \in 0..2}
RepairFileCut(file) == CHOOSE cut \in 0..2 : file \in RepairAnchorFiles[cut]
NoRepairSelection == "none"
NoRepairAnchor == 3
RepairRequired(anchor) == UNION {RepairAnchorFiles[cut] : cut \in anchor..repairAnchor.head}

reference == state.reference
offloaded == state.offloaded
OffloadedProfile == Profile = "offloaded-replica"
OffloadedSource == "orphan"
OffloadedReplacement == "new"
OffloadedGranted == OffloadedSource \in ledger.granted
OffloadedSettled == OffloadedSource \in ledger.dead
OffloadedPresent == OffloadedSource \in present
sharedReferences == state.sharedReferences
ReferenceNames == {"reference-one", "reference-two", "reference-three"}
NoSequence == 4
ReferenceProfile == Profile = "reference-manifest"
SharedProfile == Profile = "shared-reference-revision"
archive == state.archive
ReplicaRecord(position) == CASE position = 0 -> "journal-zero"
                                [] position = 1 -> "journal-one"
                                [] OTHER -> "journal-two"
ReplicaNames == {ReplicaRecord(position) : position \in ReplicaOffsets}
ReplicaPrefix(first) == {ReplicaRecord(position) : position \in {p \in ReplicaOffsets : p < first}}
ReaderReplicaRoots == UNION {IF replica.readers[readerId].pin = NoPin THEN {}
    ELSE ReplicaNames \ ReplicaPrefix(replica.readers[readerId].pin) : readerId \in ReplicaReaders}
ArchiveReplicaRoots == IF archive.pin = "journal" \/ archive.copying THEN {ReplicaRecord(0)} ELSE {}
OriginalReceipt == [history |-> "origin", position |-> 1, frontier |-> 7]
SubstitutedReceipt == [history |-> "other", position |-> 1, frontier |-> 7]
TransportProfile == Profile = "erasure-transport" \/ ExtendedResidenceReplay \/ AuthorityComposition
TransportActive == transport.phase \in {"admitted", "writing"}
PrefixProfile == Profile = "certified-prefix" \/ ExtendedResidenceReplay \/ AuthorityComposition
DecisionVisible == Cardinality(prefix.publications) >= 2

ReplicaPositions == {1, 2}
BodyPosition == 2
UsesDetachedSteps(name) == Profile = "dependencies" \/ (ExtendedResidenceReplay /\ name = "orphan")
DetachedRoot == UsesDetachedSteps("orphan") /\
    (body.coverage = {} \/ BodyPosition \in body.holds \/ body.read \/ body.upload)

handoff == state.handoff
HandoffProfile == Profile \in {"handoff-exact", "handoff-residence"}

RecoveryProfile == Profile = "recovery"

owners == state.owners
replayCopy == state.replayCopy
PhysicalOwnersProfile == Profile \in {"physical-owners", "physical-owners-atomic"}
ReplayCopyProfile == Profile = "checkpoint-replay-copy"

PhysicalOwners == {"serving", "archive"}
ReplayPrimary == {"data", "metadata"}
ReplaySource == {"l0-data", "l0-metadata"}
ReplayArtefact == {"shared-search"}
ReplayFiles == ReplayPrimary \cup ReplaySource \cup ReplayArtefact

reset == state.reset
ResetProfile == Profile = "reset-retirement"
release == state.retainedRelease
ReleaseReceiptProfile == Profile = "retained-release-receipt"
FragmentProfile == Profile = "fragment-residence"
fragment == state.fragment
FragmentOrigin == [storage |-> 0, epoch |-> 0]
FragmentMoved == [storage |-> 1, epoch |-> 0]
FragmentNewJournal == [storage |-> 0, epoch |-> 1]
FragmentAbsent == [storage |-> 2, epoch |-> 2]
FragmentReplacements == {FragmentMoved, FragmentNewJournal}
ReleaseTarget == IF release.receipt = "matching" THEN "old" ELSE "new"
ReleaseAuthorized(x) ==
    /\ release.phase = "queued" /\ release.marker
    /\ (~release.reader \/ Mutation = "release-ignores-marker-reader")
    /\ x = ReleaseTarget
    /\ \/ release.receipt = "matching"
       \/ release.receipt = "other-cut" /\ Mutation = "release-ignores-cut"
       \/ release.receipt = "unsigned" /\ Mutation = "release-ignores-signature"
ResetCanAuthorize(x) ==
    /\ x = "old" /\ reset.receipt /\ reset.adopted
    /\ (reset.floor \/ Mutation = "reset-skips-floor")
ResetReaderRoots == IF reset.reader THEN {"old"} ELSE {}
ReleaseReaderRoots == IF release.reader THEN {"retained-marker"} ELSE {}

unversioned == state.unversioned
UnversionedProfile == Profile = "unversioned-retirement"

copyEvidence == state.copyEvidence
CopyEvidenceProfile == Profile = "checkpoint-copy-evidence"
\* Zero represents an unversioned response. Versions 1 and 2 share an inherited path.
\* Version 3 is materialized, and version 4 is archived.
CopyIdentities == 0..4
MissingCopyEvidence == 5
OpaqueCopyVersion(identity) == IF identity \in {1, 3, 4} THEN 1 ELSE identity

readerSweep == state.readerSweep
ReaderSweepProfile == Profile \in {"reader-sweep-floor", "reader-sweep-exact"}
ExactReaderSweep == Profile = "reader-sweep-exact"
ReaderSweepCuts == 0..2
ReaderSweepReaders == 1..2
ReaderSweepIdle == 3
ReaderSweepNames == {"old", "overlap", "later", "live"}
ReaderSweepNeeds(cut) == CASE cut = 0 -> {"old", "overlap"}
                              [] cut = 1 -> {"overlap", "later", "live"}
                              [] cut = 2 -> {"live"}
                              [] OTHER -> {}
ReaderSweepRetired(name) == CASE name = "old" -> 1
                                 [] name \in {"overlap", "later"} -> 2
                                 [] OTHER -> ReaderSweepIdle
NoSweepReader == [catalog |-> ReaderSweepIdle, open |-> FALSE, reading |-> FALSE]
NoReaderSweep == [head |-> ReaderSweepIdle, floor |-> ReaderSweepIdle, protected |-> {}]
CurrentSweepReaders == {readerSweep.readers[id].catalog : id \in ReaderSweepReaders} \ {ReaderSweepIdle}
NominalReaderSweepRoots == UNION {ReaderSweepNeeds(cut) : cut \in CurrentSweepReaders \cup {readerSweep.current}}
CapturedReaderSweepRoots == IF ExactReaderSweep THEN readerSweep.plan.protected ELSE
    {name \in ReaderSweepNames : readerSweep.plan.floor < ReaderSweepRetired(name) /\ Mutation # "sweep-trusts-late-release"}

\* Version 0 is hidden older data. The durable decision closes version 1.
\* Versions 2 and 3 are newer publications at the same key.
exactRetry == state.exactRetry
ExactRetryProfile == Profile = "exact-retirement-retry"

localPack == state.localPack
LocalPackProfile == Profile = "local-replay-pack"

LocalPackNeedsSource ==
    \/ localPack.source # "exact-replay"
    \/ localPack.reader = "original" /\ Mutation # "local-pack-ignores-reader"
    \/ localPack.copy = "active" /\ Mutation # "local-pack-ignores-copy"
    \/ localPack.descendant = "live" /\ Mutation # "local-pack-ignores-descendant"
    \/ ~localPack.covered /\ Mutation # "local-pack-ignores-journal"

hostedPack == state.hostedPack
HostedPackProfile == Profile = "hosted-replay-pack"

HostedArchives == {"a", "b"}
HostedSource == "host-original"
HostedSuccessor == "host-successor"
HostedReplacement == "host-replacement"
HostedSourcePresent == HostedSource \in present
HostedPhysicalReach == {HostedSuccessor, HostedReplacement} \cup hostedPack.retained
    \cup (IF hostedPack.phase \in {"open", "reserved"} THEN {HostedSource} ELSE {})

terminalPack == state.terminalPack
TerminalPackProfile == Profile = "terminal-replay-pack"

catalog == state.catalog
CatalogCutProfile == Profile = "catalog-cut"
CatalogAdmitted == catalog.readState = "admitted"

catalogFloor == state.catalogFloor
CatalogFloorProfile == Profile = "catalog-floor"
CatalogCuts == 0..2
OpaqueView == 3
MaxFloorRevision == 6

metadata == state.metadata
MetadataProfile == Profile = "checkpoint-metadata"

MetadataNames == <<"initial-metadata", "middle-metadata", "current-metadata">>
MetadataReaders == 1..2
MetadataIdle == 0
Names == IF PublicationRetirementProfile THEN PublicationNames
    ELSE IF RepairAnchorProfile THEN RepairFiles
    ELSE IF LocalPackProfile THEN {"replay-pack"}
    ELSE IF HostedPackProfile THEN HostedArchives \cup {HostedSource, HostedSuccessor, HostedReplacement}
    ELSE IF ReaderSweepProfile THEN ReaderSweepNames
    ELSE IF PhysicalOwnersProfile THEN PhysicalOwners
    ELSE IF MetadataProfile THEN {MetadataNames[g] : g \in 1..3}
    ELSE {"old", "new", "shared"} \cup (IF BaseResidenceReplay THEN {} ELSE {"orphan"})
        \cup (IF ReplicaProfile THEN ReplicaNames ELSE {})
        \cup (IF ReferenceProfile THEN ReferenceNames ELSE {})
        \cup (IF ReleaseReceiptProfile THEN {"retained-marker"} ELSE {})
        \cup (IF HandoffProfile THEN {"inherited-pack", "relocated-pack"} ELSE {})
        \cup (IF RecoveryProfile THEN {"new-root"} ELSE {})
        \cup (IF RetirementProfile THEN {"retirement-replacement"} ELSE {})
MetadataCuts == {metadata.held[r] : r \in
    {readerId \in MetadataReaders : metadata.held[readerId] \in 1..3}}

HeldMetadata == {MetadataNames[g] : g \in UNION {first..3 : first \in MetadataCuts}}
CurrentAndFutureMetadata == {MetadataNames[g] : g \in metadata.published..3}
MetadataReach == CurrentAndFutureMetadata \cup
    (CASE Mutation = "ignore-metadata-readers" -> {}
          [] Mutation = "retain-selected-metadata-only" -> {MetadataNames[c] : c \in MetadataCuts}
          [] OTHER -> HeldMetadata)
Needs(c) == (IF c = 0 THEN {"old", "shared"} ELSE {"new", "shared"})
    \cup (IF HandoffProfile THEN {IF c = 0 THEN "inherited-pack" ELSE "relocated-pack"} ELSE {})
    \cup (IF c = 1 /\ RecoveryProfile THEN {"new-root"} ELSE {})
ReplacementObjects == Needs(1) \ Needs(0)
HandoffCover(c) == IF Profile = "handoff-residence" THEN Names ELSE Needs(c)
HandoffNeeds == handoff.cover
HandoffRetirementCover == IF Mutation = "handoff-ignores-inherited" THEN HandoffNeeds \ {"inherited-pack"}
    ELSE HandoffNeeds
DurableRecoveryNeeds == IF Serving THEN UNION {Needs(c) : c \in ledger.recovery} ELSE {}
AdmittedRecoveryNeeds == IF state.activeRecovery \in 0..1 THEN Needs(state.activeRecovery) ELSE {}
RecoveryNeeds == DurableRecoveryNeeds \cup AdmittedRecoveryNeeds
RecoveryInventoryNeeds == IF RecoveryProfile
    THEN UNION {Needs(cut) : cut \in state.recoveryImages} ELSE {}
RecoveryNeedsBody == 0 \in ledger.recovery \/ state.activeRecovery = 0
CatalogReadAllowed(c, floor) == floor = 0 \/ (c \in CatalogCuts /\ floor <= c)
CatalogFloorHold == IF catalogFloor.readPhase = "held" THEN
    IF catalogFloor.cut = OpaqueView THEN Names ELSE Needs(catalogFloor.cut)
    ELSE {}
NoAttempt == [epoch |-> 0, version |-> 0, candidates |-> {}]
SecondReaderNeedsOld == secondReader = "open" \/ secondIO = "active"
OldReaderNeeds == IF reader = "open" \/ io = "active" \/ SecondReaderNeedsOld THEN Needs(0) ELSE {}
CurrentReaderNeeds == IF state.currentQuery = "open" \/ state.currentIO = "active" THEN Needs(1) ELSE {}
OldPrefixHold == prefix.readHeld /\ prefix.captureCut = 0
OldCutHeld == OldReaderNeeds # {} \/ OldPrefixHold \/ TransportActive

ReachWithoutFork == CASE PublicationRetirementProfile -> (PublicationHeadNames \cup PublicationReaderNames)
    [] RepairAnchorProfile -> RepairAnchorFiles[repairAnchor.head] \cup
        (IF Mutation = "repair-grant-ignores-anchor" THEN {} ELSE RepairRequired(repairAnchor.visible))
    [] LocalPackProfile -> (IF LocalPackNeedsSource THEN {"replay-pack"} ELSE {})
    [] HostedPackProfile -> HostedPhysicalReach
    [] ReaderSweepProfile -> CapturedReaderSweepRoots
    [] PhysicalOwnersProfile -> owners.held
    [] MetadataProfile -> MetadataReach
    [] ResetProfile -> (Names \ {"old"}) \cup (IF Mutation = "reset-ignores-reader" THEN {} ELSE ResetReaderRoots)
    [] ReleaseReceiptProfile -> (Names \ {"old", "new", "retained-marker"})
        \cup (IF release.marker THEN {"retained-marker"} ELSE {})
        \cup (IF ReleaseAuthorized("new") THEN {} ELSE {"new"})
    [] RetirementProfile ->
        UNION {RetirementClaimedNeeds(cut) : cut \in AccountedRetirementCuts \cup {retirement.head}}
    [] OTHER ->
    (IF Serving THEN Needs(head)
        \cup (IF head = 0 THEN ReplacementObjects ELSE {}) ELSE {})
    \cup (CASE Mutation = "ignore-recovery-on-grant" -> {}
          [] Mutation \in {"ignore-admitted-recovery-on-grant", "ignore-selected-checkpoint"} -> DurableRecoveryNeeds
          [] OTHER -> RecoveryNeeds)
    \cup (IF ResidenceProfile /\ (RecoveryNeedsBody \/ state.bodyIO = "active")
        THEN {"orphan"} ELSE {})
    \cup (IF ledger.reader THEN Needs(0) ELSE {})
    \cup (IF prefix.readHeld THEN Needs(prefix.captureCut) ELSE {})
    \cup (IF TransportActive THEN Needs(0) ELSE {})
    \cup CurrentReaderNeeds
    \cup (IF ordered.hold THEN Needs(1) ELSE {})
    \cup (IF ReplicaProfile THEN ReaderReplicaRoots \cup ArchiveReplicaRoots ELSE {})
    \cup (IF ReferenceProfile THEN reference.current ELSE {})
    \cup (IF OffloadedProfile /\ (~offloaded.fenced \/ offloaded.read) THEN {OffloadedSource} ELSE {})
    \cup (IF SecondReaderNeedsOld /\ Mutation # "ignore-second-reader" THEN Needs(0) ELSE {})
    \cup (IF hold = "live" THEN {"old"} ELSE {})
    \cup (IF ledger.producer \/ DetachedRoot THEN {"orphan"} ELSE {})
    \cup RecoveryInventoryNeeds
    \cup HandoffRetirementCover
    \cup CatalogFloorHold
    \cup (IF CatalogAdmitted THEN Needs(catalog.stamp) ELSE {})

Reach == ReachWithoutFork \cup
    (IF ForkNeedsSource \/ state.forkPreparation \in {"selected", "verified"}
        THEN Needs(ForkCut) \ (IF ResidenceReplay THEN state.forkCopy ELSE {}) ELSE {})

ReaderNeeds == OldReaderNeeds \cup CurrentReaderNeeds
ActualReach == IF PublicationRetirementProfile THEN PublicationHeadNames \cup PublicationReaderNames
    ELSE IF RepairAnchorProfile THEN Reach \cup RepairRequired(repairAnchor.durable)
    ELSE IF RetirementProfile THEN Reach \cup RetirementRoots
    ELSE IF ReaderSweepProfile THEN NominalReaderSweepRoots
    ELSE IF PhysicalOwnersProfile THEN owners.held
    ELSE IF MetadataProfile THEN Reach \cup HeldMetadata
    ELSE Reach \cup ReaderNeeds \cup (IF ResetProfile \/ ReleaseReceiptProfile THEN {} ELSE RecoveryNeeds)
        \cup HandoffNeeds \cup (IF CatalogAdmitted THEN Needs(catalog.capture) ELSE {}) \cup ResetReaderRoots \cup ReleaseReaderRoots
Candidates == Names \ (ledger.granted \cup
    (IF CatalogCutProfile /\ catalog.floor = 0 THEN {"old"} ELSE {}) \cup
    (IF Mutation = "ignore-fork" THEN ReachWithoutFork ELSE Reach))

Init ==
    \E releaseReceipt \in (IF ReleaseReceiptProfile THEN {"matching", "other-cut", "unsigned"} ELSE {"matching"}) :
    \E initialObject \in (IF UnversionedProfile THEN {"original", "missing"} ELSE {"original"}) :
    \E initialCopySource \in (IF CopyEvidenceProfile THEN {0, 1, 3, 4} ELSE {1}) :
    \E initialVersions \in (IF ExactRetryProfile THEN {{1}, {0, 1}} ELSE {{1}}) :
    state = [ledger |-> [epoch |-> 1, version |-> 0, reader |-> FALSE,
                  recovery |-> (IF RetryProfile THEN {1} ELSE {0}), producer |-> ~ResidenceReplay, floor |-> 0,
                  granted |-> {}, dead |-> {}],
             term |-> 1,
             head |-> (IF RetryProfile THEN 1 ELSE 0),
             hold |-> (IF RetryProfile THEN "live" ELSE "none"),
             installedAtAppend |-> TRUE,
             reader |-> "none",
             secondReader |-> "none",
             secondIO |-> "idle",
             io |-> "idle",
             fork |-> "none",
             attempt |-> NoAttempt,
             present |-> (IF PublicationRetirementProfile THEN {OriginalPublication}
                          ELSE IF RepairAnchorProfile THEN RepairAnchorFiles[0]
                          ELSE IF HostedPackProfile THEN {HostedSource, HostedSuccessor}
                          ELSE IF ReaderSweepProfile THEN ReaderSweepNeeds(0)
                          ELSE IF RecoveryProfile THEN Names \ ReplacementObjects ELSE Names),
             latePut |-> FALSE,
             grantEpoch |-> 0,
             grantUnder |-> 0,
             orphanGrantEpoch |-> 0,
             handoff |-> [phase |-> "idle", selected |-> 2, hold |-> 2, reading |-> FALSE,
                          cover |-> {}, copied |-> FALSE, durable |-> FALSE, cancelledWithRead |-> FALSE,
                          orphanRemovedDuringRead |-> FALSE],
             owners |-> [phase |-> "idle", held |-> {}, reading |-> FALSE,
                         accepted |-> FALSE, partialRefusal |-> FALSE],
             replayCopy |-> [table |-> 1, hasArtefact |-> TRUE, planned |-> 0,
                             copiedTable |-> 0, copiedFiles |-> {}, published |-> FALSE],
             reset |-> [prepared |-> FALSE, published |-> FALSE, adopted |-> FALSE, receipt |-> FALSE,
                       floor |-> FALSE, reader |-> FALSE, restarted |-> FALSE],
             retainedRelease |-> [receipt |-> releaseReceipt, marker |-> TRUE, reader |-> FALSE,
                                  phase |-> "queued", resumed |-> FALSE],
             fragment |-> [route |-> FragmentOrigin, opened |-> FragmentOrigin, requested |-> FragmentAbsent,
                            captured |-> FragmentAbsent, phase |-> "planning", answer |-> FragmentAbsent],
             unversioned |-> [object |-> initialObject, expected |-> "none", phase |-> "open",
                              held |-> FALSE, fenced |-> FALSE, versioned |-> FALSE, hidden |-> FALSE,
                              requests |-> 0, pending |-> 0, lateCreate |-> FALSE, witnessed |-> FALSE],
             copyEvidence |-> [source |-> initialCopySource, metadata |-> 1, changed |-> FALSE,
                                planned |-> MissingCopyEvidence, supplied |-> MissingCopyEvidence,
                                copied |-> MissingCopyEvidence, copiedMetadata |-> 0, published |-> FALSE],
             readerSweep |-> [current |-> 0, readers |-> [id \in ReaderSweepReaders |-> NoSweepReader],
                              released |-> {}, plan |-> NoReaderSweep],
             exactRetry |-> [versions |-> initialVersions, published |-> {}, issued |-> {}, pending |-> {},
                             acknowledged |-> FALSE, observedAbsent |-> FALSE,
                             settled |-> FALSE, completedAfterSettlement |-> FALSE],
             localPack |-> [source |-> "original", reader |-> "idle", copy |-> "idle",
                            descendant |-> "idle", covered |-> FALSE, openedAfterErasure |-> FALSE],
             terminalPack |-> [
                 object |-> "original", proof |-> "none", phase |-> "open",
                 capture |-> "first", firstRetained |-> TRUE, pin |-> FALSE,
                 journal |-> "required", reader |-> FALSE, copying |-> FALSE,
                 upload |-> 0, writer |-> FALSE, witnessed |-> FALSE
             ],
             hostedPack |-> [proof |-> "none", archive |-> "none", retained |-> {}, journal |-> "required",
                             reader |-> "closed", preparation |-> FALSE, descendant |-> FALSE,
                             phase |-> "open", pinned |-> "none", pending |-> 0, reopened |-> FALSE],
             catalog |-> [received |-> 0, transactionHead |-> 0, floor |-> 0,
                          capture |-> 0, stamp |-> 0, readState |-> "idle"],
             catalogFloor |-> [head |-> 0, receipt |-> 0, floor |-> 0, readPhase |-> "idle", cut |-> OpaqueView,
                               readRevision |-> 0, proposedFloor |-> OpaqueView,
                               floorRevision |-> 0, floorEpoch |-> 0],
             metadata |-> [published |-> 1, held |-> [r \in MetadataReaders |-> MetadataIdle],
                           republished |-> FALSE],
             residence |-> "live",
             forkPreparation |-> "none",
             forkCut |-> 0,
             forkInventoryComplete |-> FALSE,
             forkRetargeted |-> FALSE,
             forkCopy |-> {},
             stalePublication |-> FALSE,
             bodyIO |-> "idle",
             activeRecovery |-> 2,
             recoveryImages |-> (IF RecoveryProfile THEN {0} ELSE {}),
             recoveredAfterCollection |-> FALSE,
             finishedRecovery |-> FALSE,
             cutFloor |-> 0,
             currentQuery |-> "none",
             currentIO |-> "idle",
             bodyDependency |-> [holds |-> {}, coverage |-> {}, inherited |-> {}, released |-> {},
                 read |-> FALSE, upload |-> FALSE, historicalJournal |-> TRUE,
                 certified |-> FALSE, publications |-> {}, phase |-> "unseen"],
             repairInventory |-> "empty",
             prefix |-> [certified |-> FALSE, publications |-> {}, acknowledged |-> FALSE,
                 activationFloor |-> 0, indexEpoch |-> 0, indexThrough |-> 0,
                 captureEpoch |-> 0, captureIndex |-> 0, captureCut |-> 0, readHeld |-> FALSE,
                 closureAcknowledged |-> FALSE, fence |-> FALSE],
             namingEpoch |-> 0,
             erasure |-> "open",
             cacheOutcome |-> "unset",
             transport |-> [phase |-> "unset", now |-> 0, deadline |-> 0, writes |-> {}],
             replica |-> [authorized |-> 0, physical |-> 0,
                 readers |-> [readerId \in ReplicaReaders |-> [phase |-> "idle", request |-> "none",
                     first |-> NoPin, pin |-> NoPin, stopped |-> FALSE, timedOut |-> FALSE]]],
             archive |-> [pin |-> "none", copying |-> FALSE, verified |-> FALSE],
             retirement |-> [head |-> 0, intent |-> NoGeneration, accepted |-> 0, receipt |-> 0, floor |-> 0,
                 checkpoint |-> 0, reader |-> NoGeneration, io |-> NoGeneration,
                 recovery |-> NoGeneration, fork |-> NoGeneration],
             publicationRetirement |-> [queued |-> FALSE, installed |-> 0, certified |-> FALSE,
                                        floor |-> 0, reader |-> -2],
             repairAnchor |-> [head |-> 0, visible |-> NoRepairAnchor, durable |-> NoRepairAnchor,
                 acknowledged |-> NoRepairAnchor, selected |-> NoRepairSelection, crashed |-> FALSE,
                 advanced |-> FALSE, restartGrants |-> {}],

             reference |-> [head |-> 0, current |-> ReferenceNames, withdrawn |-> {}, writer |-> "idle",
                 plannedAt |-> 0, planned |-> {}, backfilled |-> NoSequence, listed |-> NoSequence,
                 readStale |-> FALSE, advancedAfterBackfill |-> FALSE],
             sharedReferences |-> [referrers |-> {}, revision |-> 0, independent |-> FALSE, scan |-> "idle",
                 startRevision |-> 0, inventory |-> {}, authorizedIncomplete |-> FALSE],
             offloaded |-> [append |-> "pending", acknowledged |-> FALSE, bound |-> FALSE,
                 successor |-> "unprepared", fenced |-> FALSE, read |-> FALSE, reopened |-> FALSE,
                 journalTrimmed |-> FALSE, pending |-> FALSE, keyWithdrawn |-> FALSE, crashStage |-> "never"],
             orderedDelivery |-> [origin |-> TRUE, witness |-> {}, enrolled |-> FALSE,
                 hold |-> FALSE, lease |-> FALSE, applied |-> FALSE, evidence |-> {},
                 released |-> FALSE, releasedAfterClosure |-> FALSE, everHeld |-> FALSE, now |-> 0],
             receiptClock |-> [chosen |-> 0, observed |-> 0, high |-> 0, regressed |-> FALSE,
                 mode |-> "unset", requested |-> 0, decision |-> "unset", retained |-> FALSE,
                 redemption |-> "unset", body |-> "unset", expired |-> FALSE],
             retryScan |-> FALSE,
             cache |-> [generation |-> 0, canonical |-> "none", oldEntry |-> "none",
                        loading |-> FALSE, freshLease |-> FALSE]]

Seal ==
    /\ Serving
    /\ (Profile \in {"turnover", "composition", "reader", "certified-prefix", "retry", "catalog-floor"}
        \/ AuthorityComposition)
    /\ term = 1
    /\ state' = [state EXCEPT !.term = 2]

Install ==
    /\ ledger.epoch < term
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT
        !.epoch = term,
        !.version = @ + 1,
        !.reader = (ledger.reader /\ Mutation # "lose-reader-on-install")],
        !.prefix.activationFloor = IF PrefixProfile /\ DecisionVisible /\ Mutation # "lose-decision-on-activation"
                                  THEN 1 ELSE @,
        !.retryScan = IF RetryProfile THEN TRUE ELSE @]

AppendHold ==
    /\ Profile \in {"turnover", "composition"}
    /\ term = 2
    /\ hold = "none"
    /\ "old" \notin ledger.granted
    /\ (term = ledger.epoch \/ Mutation = "append-before-install")
    /\ (attempt.epoch # term \/ attempt = NoAttempt)
    /\ state' = [state EXCEPT !.hold = "live",
                         !.installedAtAppend = (term = ledger.epoch)]

ReleaseHold ==
    /\ hold = "live"
    /\ state' = [state EXCEPT !.hold = "ended"]

PrepareGrant(e) ==
    /\ ~ResidenceProfile
    /\ attempt = NoAttempt
    /\ Candidates # {}
    /\ state' = [state EXCEPT !.attempt = [epoch |-> e, version |-> ledger.version, candidates |-> Candidates]]

CommitGrant ==
    /\ attempt # NoAttempt
    /\ (attempt.version = ledger.version \/ Mutation = "stale-snapshot")
    /\ (attempt.epoch = ledger.epoch \/ Mutation = "no-epoch-fence")
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.granted = @ \cup attempt.candidates,
                                 !.version = @ + 1],
                         !.grantEpoch = attempt.epoch,
                         !.grantUnder = ledger.epoch,
                         !.orphanGrantEpoch = IF "orphan" \in attempt.candidates THEN attempt.epoch ELSE @,
                         !.attempt = NoAttempt]

DiscardGrant ==
    /\ attempt # NoAttempt
    /\ state' = [state EXCEPT !.attempt = NoAttempt]

Publish ==
    /\ Serving
    /\ ledger.epoch = term
    /\ head = 0
    /\ (~CatalogCutProfile \/ catalog.received = 1)
    /\ Needs(1) \cap ledger.granted = {}
    /\ (~RecoveryProfile \/ Needs(1) \subseteq present
        \/ (Mutation = "publish-incomplete-checkpoint" /\ "new-root" \in present))
    /\ state' = [state EXCEPT !.head = 1,
                         !.recoveryImages = IF RecoveryProfile THEN @ \cup {1} ELSE @,
                         !.namingEpoch = IF Mutation = "reuse-naming-epoch" THEN @ ELSE 1,
                         !.ledger = [ledger EXCEPT !.recovery = IF PrefixProfile \/ TransportProfile THEN @ ELSE @ \cup {1},
                                                   !.version = @ + 1]]

PriorRecoveryMayRelease == 0 \in ledger.recovery /\ (1 \in ledger.recovery \/ Mutation = "release-last-recovery")

ReleasePriorRecovery == [ledger EXCEPT !.recovery = @ \ {0}, !.version = @ + 1]

ReleaseRecovery ==
    /\ PriorRecoveryMayRelease
    /\ state' = [state EXCEPT !.ledger = ReleasePriorRecovery]

Trim ==
    /\ Serving
    /\ ledger.floor = 0
    /\ (~PrefixProfile \/ prefix.fence \/ Mutation = "trim-without-fence")
    /\ (0 \notin ledger.recovery \/ Mutation = "trim-past-recovery")
    /\ (state.activeRecovery # 0 \/ Mutation \in {"trim-ignores-active-recovery", "trim-for-head-only"})
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.floor = 1, !.version = @ + 1]]

OpenReader ==
    /\ Serving
    /\ (Profile \in {"turnover", "reader", "composition", "authority", "residence", "erasure-transport"}
        \/ ResidenceReplay \/ LogicalFloorProfile)
    /\ reader = "none"
    /\ \/ /\ (Profile # "authority" \/ head = 0)
          /\ state.cutFloor = 0
          /\ Needs(0) \cap ledger.granted = {}
       \/ /\ Mutation = "admit-stale-after-grant"
          /\ head = 1
          /\ Needs(0) \subseteq present
       \/ Mutation = "admit-below-cut-floor" /\ state.cutFloor = 1
    /\ state' = [state EXCEPT !.reader = "open",
                         !.ledger = [ledger EXCEPT !.reader = TRUE, !.version = @ + 1]]

OpenSecondReader ==
    /\ Profile = "authority"
    /\ secondReader = "none"
    /\ head = 0
    /\ Needs(0) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.secondReader = "open",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

BeginSecondIO ==
    /\ secondReader = "open"
    /\ secondIO = "idle"
    /\ state' = [state EXCEPT !.secondIO = "active"]

CloseSecondReader ==
    /\ secondReader = "open"
    /\ state' = [state EXCEPT !.secondReader = "closed",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

DrainSecondIO ==
    /\ secondIO = "active"
    /\ state' = [state EXCEPT !.secondIO = "drained",
                         !.ledger = IF secondReader = "closed"
        THEN [ledger EXCEPT !.version = @ + 1] ELSE ledger]

BeginIO ==
    /\ (reader = "open" \/ (AuthorityComposition /\ OldPrefixHold))
    /\ io = "idle"
    /\ state' = [state EXCEPT !.io = "active",
        !.ledger = IF AuthorityComposition /\ ~ledger.reader /\ Mutation # "drop-certified-io-root"
                   THEN [ledger EXCEPT !.reader = TRUE, !.version = @ + 1] ELSE ledger]

CloseReader ==
    /\ reader = "open"
    /\ state' = [state EXCEPT !.reader = "closed",
                         !.ledger = [ledger EXCEPT
          !.reader = (io = "active" /\ Mutation # "release-during-io"),
          !.version = @ + 1]]

DrainIO ==
    /\ io = "active"
    /\ state' = [state EXCEPT !.io = "drained",
                         !.ledger = IF reader # "open"
        THEN [ledger EXCEPT !.reader = FALSE, !.version = @ + 1]
        ELSE ledger]

RetainFork ==
    /\ Profile = "composition"
    /\ fork = "none"
    /\ Needs(0) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.fork = "live",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

EndFork ==
    /\ fork = "live"
    /\ state' = [state EXCEPT !.fork = "ended",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

EndSession ==
    /\ ledger.producer
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.producer = FALSE, !.version = @ + 1]]

Collect(x) ==
    /\ x \notin ledger.granted
    /\ (~LocalPackProfile \/ localPack.reader \in {"idle", "drained"} \/ Mutation = "local-pack-ignores-reader")
    /\ (~ResetProfile \/ ResetCanAuthorize(x))
    /\ (~ReleaseReceiptProfile \/ ReleaseAuthorized(x))
    /\ (~PublicationRetirementProfile \/ (x = OriginalPublication /\ publicationRetirement.certified))
    /\ (~RepairAnchorProfile \/ repairAnchor.selected = x)
    /\ (~ReaderSweepProfile \/ (readerSweep.plan # NoReaderSweep /\ x \in readerSweep.released \cap present
        /\ (~ExactReaderSweep \/ ReaderSweepRetired(x) <= readerSweep.plan.head \/ Mutation = "sweep-trusts-late-release")))
    /\ (~UsesDetachedSteps(x) \/ (x = "orphan" /\ body.phase = "candidate"))
    /\ (~PrefixProfile \/ UsesDetachedSteps(x) \/ (AuthorityComposition /\ ~Serving)
        \/ (x = "old" /\ (prefix.fence \/ Mutation = "grant-without-fence")))
    /\ (AuthorityComposition /\ Serving /\ x = "old" => state.cutFloor = 1)
    /\ (~RetirementProfile \/ (x \in (present \cap RetirementObjects) /\ RetiredAt(x) <= retirement.floor
        /\ (\A cut \in AccountedRetirementCuts : cut >= RetiredAt(x))))
    /\ (~OffloadedProfile \/
        (x = OffloadedSource /\ offloaded.bound /\ offloaded.fenced /\ Mutation # "offloaded-global-floor"))
    /\ \/ x \in Candidates
       \/ Mutation = "grant-reachable"
       \/ HandoffProfile /\ Mutation = "handoff-authorizes-current" /\ x \in Needs(head)
       \/ RecoveryProfile /\ Mutation = "omit-shared-checkpoint-edge" /\ x = "shared" /\ 0 \notin ledger.recovery
       \/ RetryProfile /\ Mutation = "omit-retry-hold" /\ x = "old" /\ hold = "live"
       \/ ReferenceProfile /\ Mutation = "remove-before-unlink" /\ x = "reference-one"
       \/ OffloadedProfile /\ Mutation = "offloaded-ignore-live-read" /\ offloaded.read
       \/ Mutation = "grant-held-body" /\ x = "orphan" /\ 0 \in ledger.recovery
       \/ Mutation = "grant-active-recovery-body" /\ Profile = "residence" /\ x = "orphan"
          /\ 0 \notin ledger.recovery /\ state.activeRecovery = 0
          /\ ~ledger.producer /\ state.bodyIO # "active"
       \/ Mutation = "grant-held-detached-body" /\ Profile = "dependencies"
          /\ x = "orphan" /\ BodyPosition \in body.holds
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.granted = @ \cup {x}, !.version = @ + 1],
                         !.grantEpoch = ledger.epoch,
                         !.grantUnder = ledger.epoch,
                         !.orphanGrantEpoch = IF x = "orphan" THEN ledger.epoch ELSE @,
                         !.bodyDependency.phase = IF UsesDetachedSteps(x) THEN "granted" ELSE @,
                         !.offloaded.pending = IF OffloadedProfile THEN TRUE ELSE @,
                         !.retainedRelease.phase = IF ReleaseReceiptProfile THEN "authorized" ELSE @,
                         !.repairAnchor = IF RepairAnchorProfile THEN [repairAnchor EXCEPT
                             !.selected = NoRepairSelection,
                             !.durable = IF Mutation = "repair-skip-anchor-sync" THEN @ ELSE repairAnchor.visible]
                             ELSE @]

Delete(x) ==
    /\ x \in ledger.granted \cap present
    /\ (~ResetProfile \/ reset.adopted)
    /\ (~UsesDetachedSteps(x) \/ body.phase = "key-withdrawn")
    /\ (~OffloadedProfile \/
        (offloaded.pending /\ (offloaded.keyWithdrawn \/ Mutation = "offloaded-delete-before-key")
         /\ Mutation # "offloaded-wait-for-absent-journal"))
    /\ state' = [state EXCEPT !.present = present \ ({x} \cup
        (IF (Mutation = "reuse-generation-path" /\ x = "old") \/ Mutation = "offloaded-delete-by-path"
         THEN {OffloadedReplacement} ELSE {}) \cup
        (IF Mutation = "retirement-delete-by-key" /\ x = "old" THEN {"retirement-replacement"} ELSE {})),
        !.bodyDependency.phase = IF UsesDetachedSteps(x) THEN "removed" ELSE @,
        !.handoff.orphanRemovedDuringRead = (@ \/ (handoff.reading /\ x = "orphan")),
        !.retainedRelease.resumed = (@ \/ (ReleaseReceiptProfile /\ release.receipt = "missing"))]

SettlementDue(x) == x \in ledger.granted \ (ledger.dead \cup present)

Settle(x) ==
    /\ Mutation # "withhold-settlement"
    /\ SettlementDue(x)
    /\ (~UsesDetachedSteps(x) \/ body.phase = "removed")
    /\ (~OffloadedProfile \/ offloaded.pending)
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.dead = @ \cup {x}, !.version = @ + 1],
                             !.bodyDependency.phase = IF UsesDetachedSteps(x) THEN "settled" ELSE @,
                             !.offloaded.pending = IF OffloadedProfile THEN FALSE ELSE @,
        !.retainedRelease.phase = IF ReleaseReceiptProfile THEN "settled" ELSE @,
        !.retainedRelease.marker = IF ReleaseReceiptProfile THEN FALSE ELSE @,
        !.present = IF ReleaseReceiptProfile THEN @ \ {"retained-marker"} ELSE @]

LatePut ==
    /\ Profile = "composition"
    /\ ~latePut
    /\ "orphan" \in ledger.dead \ present
    /\ state' = [state EXCEPT !.latePut = TRUE,
                         !.present = present \cup {"orphan"}]
PrepareFork ==
    /\ (Profile \in {"residence", "dependencies"} \/ ResidenceReplay \/ LogicalFloorProfile)
    /\ Serving
    /\ state.forkPreparation = "none"
    /\ Needs(head) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.forkPreparation = "selected", !.forkCut = head,
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

VerifyForkInventory ==
    /\ state.forkPreparation = "selected"
    /\ Needs(ForkCut) \subseteq present
    /\ state' = [state EXCEPT !.forkPreparation = "verified"]

PublishFork ==
    /\ \/ state.forkPreparation = "verified"
       \/ state.forkPreparation = "selected" /\ Mutation = "publish-unverified-fork"
    /\ (Serving \/ Mutation = "publish-fork-after-close")
    /\ state' = [state EXCEPT !.fork = "live", !.forkPreparation = "used",
                         !.forkInventoryComplete = (state.forkPreparation = "verified"),
                         !.stalePublication = ~Serving]

CancelForkPreparation ==
    /\ state.forkPreparation \in {"selected", "verified"}
    /\ state' = [state EXCEPT !.forkPreparation = "cancelled",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

BeginBodyIO ==
    /\ ResidenceProfile
    /\ Serving
    /\ state.bodyIO = "idle"
    /\ \/ RecoveryNeedsBody /\ "orphan" \notin ledger.granted
       \/ Mutation = "reopen-body-dependency" /\ "orphan" \in ledger.granted
    /\ state' = [state EXCEPT !.bodyIO = "active",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

DrainBodyIO ==
    /\ state.bodyIO = "active"
    /\ state' = [state EXCEPT !.bodyIO = "drained",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

AdmitRecovery(cut) ==
    /\ (ResidenceProfile \/ RecoveryProfile \/ ResidenceReplay) /\ Serving
    /\ state.activeRecovery = 2 /\ (~state.finishedRecovery \/ RecoveryProfile)
    /\ cut \in (IF RecoveryProfile THEN state.recoveryImages ELSE ledger.recovery)
    /\ (ledger.floor <= cut \/ (RecoveryProfile /\ Mutation = "select-checkpoint-below-floor"))
    /\ Needs(cut) \subseteq present \ ledger.granted
    /\ state' = [state EXCEPT !.activeRecovery = cut,
        !.ledger.version = IF RecoveryProfile THEN @ ELSE @ + 1]

CompletedRecovery(releasePrior, reopened) ==
    [state EXCEPT !.activeRecovery = 2, !.finishedRecovery = TRUE, !.recoveredAfterCollection = reopened,
        !.ledger = IF releasePrior THEN ReleasePriorRecovery
                   ELSE IF RecoveryProfile THEN ledger ELSE [ledger EXCEPT !.version = @ + 1]]

FinishRecovery(releasePrior) ==
    /\ state.activeRecovery \in 0..1
    /\ (~releasePrior \/ (state.activeRecovery = 0 /\ PriorRecoveryMayRelease))
    /\ state' = CompletedRecovery(releasePrior, FALSE)

OpenRecoveryCheckpoint ==
    /\ RecoveryProfile
    /\ state.activeRecovery \in 0..1
    /\ ledger.floor <= state.activeRecovery
    /\ Needs(state.activeRecovery) \subseteq present
    /\ state' = CompletedRecovery(FALSE, state.activeRecovery = 1 /\ "old" \notin present /\ ledger.floor = 1)

OpenCurrentQuery ==
    /\ ResidenceProfile
    /\ Serving
    /\ head = 1
    /\ state.currentQuery = "none"
    /\ state' = [state EXCEPT !.currentQuery = "open"]

CloseCurrentQuery ==
    /\ state.currentQuery = "open"
    /\ state' = [state EXCEPT !.currentQuery = "closed"]

BeginCurrentIO ==
    /\ Serving /\ state.currentIO = "idle"
    /\ (state.currentQuery = "open" \/ (prefix.readHeld /\ prefix.captureCut = 1))
    /\ state' = [state EXCEPT !.currentIO = "active"]

DrainCurrentIO ==
    /\ state.currentIO = "active"
    /\ state' = [state EXCEPT !.currentIO = "drained"]

AdvanceCutFloor ==
    /\ ResidenceProfile
    /\ Serving
    /\ head = 1
    /\ state.cutFloor = 0
    /\ \/ (OldReaderNeeds = {} /\ ~OldPrefixHold
          /\ (~TransportActive \/ Mutation = "floor-ignores-transport"))
       \/ LogicalFloorProfile
       \/ Mutation = "ignore-live-cuts"
    /\ state' = [state EXCEPT !.cutFloor = 1,
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

DisposeResidence ==
    /\ (ResidenceProfile \/ TransportProfile \/ ResidenceReplay)
    /\ Serving
    /\ ledger.epoch = term
    /\ reader # "open"
    /\ state.currentQuery # "open" /\ state.currentIO # "active"
    /\ (~prefix.readHeld \/ Mutation = "dispose-ignores-certified-query")
    /\ ((io # "active" /\ state.bodyIO # "active") \/ Mutation = "dispose-before-drain")
    /\ (~TransportActive \/ Mutation = "dispose-ignores-answer")
    /\ (state.activeRecovery = 2 \/ Mutation = "dispose-ignores-recovery-drain")
    /\ (state.forkPreparation \notin {"selected", "verified"} \/ Mutation = "publish-fork-after-close")
    /\ state' = [state EXCEPT !.residence = "disposing",
                         !.ledger = [ledger EXCEPT !.reader = FALSE, !.recovery = {},
                                                   !.producer = FALSE, !.version = @ + 1]]

CopyForkName(x) ==
    /\ (state.residence = "disposing" \/ Profile = "dependencies")
    /\ ForkNeedsSource
    /\ x \in (Needs(ForkCut) \cap present) \ state.forkCopy
    /\ state' = [state EXCEPT !.forkCopy = @ \cup
        {IF Mutation = "copy-wrong-identity" THEN (IF ForkCut = 0 THEN "new" ELSE "old") ELSE x}]

RetargetFork ==
    /\ (state.residence = "disposing" \/ Profile = "dependencies")
    /\ ForkNeedsSource
    /\ (Needs(ForkCut) \subseteq state.forkCopy \/ Mutation = "erase-before-fork-copy")
    /\ state' = [state EXCEPT !.forkRetargeted = TRUE,
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

SettleResidence ==
    /\ state.residence = "disposing"
    /\ ((present = {} /\ ledger.dead = Names) \/ Mutation = "settle-residence-before-absence")
    /\ state' = [state EXCEPT !.residence = "settled"]

WriteRecoveryObject(x) ==
    /\ RecoveryProfile
    /\ head = 0
    /\ x \in ReplacementObjects \ present
    /\ state' = [state EXCEPT !.present = @ \cup {x}]

WithdrawRecoveryAdvertisement ==
    /\ 0 \in state.recoveryImages /\ 0 \notin ledger.recovery
    /\ state' = [state EXCEPT !.recoveryImages = @ \ {0}]

RecoveryCollectionNext ==
    \/ Publish \/ ReleaseRecovery \/ WithdrawRecoveryAdvertisement \/ Trim
    \/ FinishRecovery(FALSE) \/ OpenRecoveryCheckpoint \/ EndSession
    \/ \E cut \in 0..head : AdmitRecovery(cut)
    \/ \E x \in Names : WriteRecoveryObject(x) \/ Collect(x) \/ Delete(x) \/ Settle(x)

AdmitHandoff(c) ==
    /\ HandoffProfile
    /\ handoff.phase = "idle"
    /\ c <= head
    /\ Needs(c) \subseteq present
    /\ (HandoffCover(c) \cap ledger.granted \cap present = {} \/ Mutation = "handoff-admits-granted-source")
    /\ LET heldCut == IF Mutation = "handoff-holds-wrong-cut" THEN 1 - c ELSE c
       IN state' = [state EXCEPT !.handoff = [handoff EXCEPT !.phase = "copying", !.selected = c,
            !.hold = heldCut, !.cover = HandoffCover(heldCut) \cap present],
        !.ledger = [ledger EXCEPT !.version = @ + 1]]

BeginHandoffRead ==
    /\ handoff.phase = "copying"
    /\ ~handoff.reading /\ ~handoff.copied
    /\ state' = [state EXCEPT !.handoff.reading = TRUE]

FinishHandoffRead ==
    /\ handoff.reading
    /\ Needs(handoff.selected) \subseteq present
    /\ state' = [state EXCEPT !.handoff = [handoff EXCEPT !.reading = FALSE, !.copied = (handoff.phase = "copying")]]

AcceptHandoffDestination ==
    /\ handoff.phase = "copying"
    /\ handoff.copied /\ ~handoff.durable
    /\ state' = [state EXCEPT !.handoff.durable = TRUE]

PublishHandoff ==
    /\ handoff.phase = "copying"
    /\ ~handoff.reading
    /\ Mutation # "handoff-omits-publication"
    /\ (handoff.durable \/ (handoff.copied /\ Mutation = "handoff-publishes-staged"))
    /\ state' = [state EXCEPT !.handoff = [handoff EXCEPT !.phase = "published", !.hold = 2, !.cover = {}],
        !.ledger = [ledger EXCEPT !.version = @ + 1]]

CancelHandoff ==
    /\ handoff.phase = "copying"
    /\ state' = [state EXCEPT !.handoff = [handoff EXCEPT !.phase = "closing",
        !.hold = IF Mutation = "handoff-releases-before-drain" THEN 2 ELSE @,
        !.cover = IF Mutation = "handoff-releases-before-drain" THEN {} ELSE @,
        !.cancelledWithRead = handoff.reading],
        !.ledger = [ledger EXCEPT !.version = @ + 1]]

DrainHandoff ==
    /\ handoff.phase = "closing"
    /\ ~handoff.reading
    /\ state' = [state EXCEPT !.handoff = [handoff EXCEPT !.phase = "cancelled", !.hold = 2, !.cover = {}],
        !.ledger = [ledger EXCEPT !.version = @ + 1]]

HandoffNext ==
    \/ Publish \/ ReleaseRecovery \/ EndSession
    \/ \E c \in 0..head : AdmitHandoff(c)
    \/ BeginHandoffRead \/ FinishHandoffRead \/ AcceptHandoffDestination \/ PublishHandoff
    \/ CancelHandoff \/ DrainHandoff
    \/ \E x \in Names : Collect(x) \/ Delete(x) \/ Settle(x)

HandoffFair ==
    /\ WF_Vars(BeginHandoffRead) /\ WF_Vars(FinishHandoffRead) /\ WF_Vars(AcceptHandoffDestination)
    /\ WF_Vars(PublishHandoff) /\ WF_Vars(DrainHandoff)

ReceiveCatalog ==
    /\ CatalogCutProfile
    /\ catalog.received = 0
    /\ state' = [state EXCEPT !.catalog.received = 1]

CompleteCatalogTransaction ==
    /\ CatalogCutProfile
    /\ catalog.transactionHead = 0
    /\ state' = [state EXCEPT !.catalog.transactionHead = 1]

PublishCatalogFloor ==
    /\ CatalogCutProfile
    /\ head = 1
    /\ catalog.floor = 0
    /\ state' = [state EXCEPT !.catalog.floor = 1,
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

CaptureCatalog ==
    /\ CatalogCutProfile
    /\ catalog.readState = "idle"
    /\ LET recorded == CASE Mutation = "catalog-uses-receipt" -> catalog.received
                          [] Mutation = "catalog-uses-transaction" -> catalog.transactionHead
                          [] OTHER -> head
       IN state' = [state EXCEPT !.catalog = [catalog EXCEPT !.readState = "captured",
                                        !.capture = head, !.stamp = recorded]]

CandidateStamp == IF Mutation = "catalog-samples-late" THEN head ELSE catalog.stamp

AdmitCatalog ==
    /\ catalog.readState = "captured"
    /\ catalog.floor <= CandidateStamp
    /\ state' = [state EXCEPT !.catalog = [catalog EXCEPT !.readState = "admitted", !.stamp = CandidateStamp],
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

RefuseCatalog ==
    /\ catalog.readState = "captured"
    /\ CandidateStamp < catalog.floor
    /\ state' = [state EXCEPT !.catalog.readState = "refused"]

FinishCatalog ==
    /\ CatalogAdmitted
    /\ state' = [state EXCEPT !.catalog.readState = "finished",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

InstallCatalogCut ==
    /\ catalogFloor.head < 2
    /\ state' = [state EXCEPT !.catalogFloor.head = @ + 1]

RecordCatalogReceipt(c) ==
    /\ catalogFloor.receipt < c /\ c <= catalogFloor.head
    /\ state' = [state EXCEPT !.catalogFloor.receipt = c]

PrepareCatalogRead(c) ==
    /\ catalogFloor.readPhase = "idle"
    /\ (c = OpaqueView \/ c <= catalogFloor.head)
    /\ (CatalogReadAllowed(c, catalogFloor.floor) \/ Mutation = "catalog-floor-ignores-admission")
    /\ state' = [state EXCEPT !.catalogFloor = [catalogFloor EXCEPT
        !.readPhase = "prepared", !.cut = c, !.readRevision = ledger.version]]

CommitCatalogRead ==
    /\ catalogFloor.readPhase = "prepared"
    /\ ledger.epoch = term /\ ledger.version < MaxFloorRevision
    /\ (catalogFloor.readRevision = ledger.version \/ Mutation = "catalog-read-skips-cas")
    /\ state' = [state EXCEPT !.catalogFloor.readPhase = "held", !.ledger.version = @ + 1]

ReleaseCatalogRead ==
    /\ catalogFloor.readPhase = "held"
    /\ ledger.version < MaxFloorRevision
    /\ state' = [state EXCEPT !.catalogFloor.readPhase = "idle", !.ledger.version = @ + 1]

PrepareCatalogFloor(c) ==
    /\ catalogFloor.floor < c /\ c <= catalogFloor.receipt
    /\ catalogFloor.proposedFloor = OpaqueView
    /\ \/ catalogFloor.readPhase # "held"
       \/ CatalogReadAllowed(catalogFloor.cut, c)
       \/ Mutation = "catalog-floor-ignores-opaque" /\ catalogFloor.cut = OpaqueView
    /\ state' = [state EXCEPT !.catalogFloor = [catalogFloor EXCEPT
        !.proposedFloor = c, !.floorRevision = ledger.version, !.floorEpoch = ledger.epoch]]

CommitCatalogFloor ==
    /\ catalogFloor.proposedFloor \in CatalogCuts
    /\ ledger.epoch = term /\ ledger.version < MaxFloorRevision
    /\ catalogFloor.floorEpoch = ledger.epoch
    /\ (catalogFloor.floorRevision = ledger.version \/ Mutation = "catalog-floor-skips-cas")
    /\ state' = [state EXCEPT !.catalogFloor.floor = catalogFloor.proposedFloor,
        !.catalogFloor.proposedFloor = OpaqueView, !.ledger.version = @ + 1]

CancelCatalogProposal ==
    /\ catalogFloor.readPhase = "prepared" \/ catalogFloor.proposedFloor \in CatalogCuts
    /\ state' = [state EXCEPT !.catalogFloor = [catalogFloor EXCEPT !.proposedFloor = OpaqueView,
        !.readPhase = IF @ = "prepared" THEN "idle" ELSE @]]

CatalogFloorNext ==
    \/ InstallCatalogCut \/ Seal \/ (ledger.version < MaxFloorRevision /\ Install)
    \/ CommitCatalogRead \/ ReleaseCatalogRead \/ CommitCatalogFloor \/ CancelCatalogProposal
    \/ \E c \in CatalogCuts : RecordCatalogReceipt(c) \/ PrepareCatalogFloor(c)
    \/ \E c \in CatalogCuts \cup {OpaqueView} : PrepareCatalogRead(c)

NextAt(applied) ==
    \/ Seal \/ Install \/ AppendHold \/ ReleaseHold \/ CommitGrant \/ DiscardGrant
    \/ (head < applied /\ Publish) \/ ReleaseRecovery \/ Trim \/ OpenReader \/ BeginIO \/ CloseReader \/ DrainIO
    \/ OpenSecondReader \/ BeginSecondIO \/ CloseSecondReader \/ DrainSecondIO
    \/ RetainFork \/ EndFork \/ EndSession \/ LatePut
    \/ ReceiveCatalog \/ CompleteCatalogTransaction \/ PublishCatalogFloor \/ CaptureCatalog
    \/ AdmitCatalog \/ RefuseCatalog \/ FinishCatalog
    \/ PrepareFork \/ VerifyForkInventory \/ PublishFork \/ CancelForkPreparation
    \/ BeginBodyIO \/ DrainBodyIO \/ DisposeResidence \/ RetargetFork \/ SettleResidence
    \/ \E cut \in 0..1 : AdmitRecovery(cut)
    \/ FinishRecovery(FALSE) \/ OpenCurrentQuery \/ CloseCurrentQuery \/ AdvanceCutFloor
    \/ \E x \in Names : CopyForkName(x)
    \/ \E e \in 1..term : PrepareGrant(e)
    \/ \E x \in Names : Collect(x) \/ Delete(x) \/ Settle(x)

StartCacheLoad ==
    /\ cache.generation = 0
    /\ cache.oldEntry = "none"
    /\ ~cache.loading
    /\ state' = [state EXCEPT !.cache.loading = TRUE]

InvalidateCache ==
    /\ cache.generation = 0
    /\ state' = [state EXCEPT !.cache = [cache EXCEPT !.generation = 1,
        !.canonical = "none", !.oldEntry = IF @ = "canonical" THEN "private" ELSE @]]

FinishOldCacheLoad ==
    /\ cache.loading
    /\ LET mayPublish == cache.generation = 0 \/ Mutation = "late-cache-publication"
       IN state' = [state EXCEPT !.cache = [cache EXCEPT !.loading = FALSE,
            !.oldEntry = IF mayPublish THEN "canonical" ELSE "private",
            !.canonical = IF mayPublish THEN "old" ELSE @]]

PublishFreshCache ==
    /\ cache.generation = 1
    /\ ~cache.freshLease
    /\ state' = [state EXCEPT !.cache = [cache EXCEPT !.freshLease = TRUE, !.canonical = "fresh"]]

ReleaseOldCache ==
    /\ cache.generation = 1
    /\ cache.oldEntry # "none"
    /\ state' = [state EXCEPT !.cache = [cache EXCEPT !.oldEntry = "none",
        !.canonical = IF cache.oldEntry = "canonical" THEN "none" ELSE @]]

CacheNext == StartCacheLoad \/ InvalidateCache \/ FinishOldCacheLoad \/ PublishFreshCache \/ ReleaseOldCache

HoldReplica(position) ==
    /\ position \in ReplicaPositions \ body.holds
    /\ (position \notin body.coverage \/ Mutation = "reopen-detached-dependency")
    /\ state' = [state EXCEPT !.bodyDependency.holds = @ \cup {position}]

ReleaseReplica(position) ==
    /\ position \in body.holds
    /\ state' = [state EXCEPT !.bodyDependency.holds = @ \ {position},
                         !.bodyDependency.released = @ \cup ({position} \cap body.coverage)]

LoseHistoricalJournal ==
    /\ body.historicalJournal /\ body.coverage = {}
    /\ state' = [state EXCEPT !.bodyDependency.historicalJournal = FALSE]

CertifyCheckpoint ==
    /\ head = 1 /\ ~body.certified
    /\ state' = [state EXCEPT !.bodyDependency.certified = TRUE]

PublishCheckpointDecision(peer) ==
    /\ body.certified /\ peer \in {1, 2} \ body.publications
    /\ state' = [state EXCEPT !.bodyDependency.publications = @ \cup {peer}]

InstallBodyCensus ==
    /\ IF ExtendedResidenceReplay
       THEN prefix.certified /\ DecisionVisible /\ 1 \in ledger.recovery
       ELSE body.publications = {1, 2}
    /\ body.coverage = {}
    /\ state' = [state EXCEPT !.bodyDependency.coverage = ReplicaPositions,
                 !.bodyDependency.inherited = body.holds, !.bodyDependency.phase = "candidate"]

RedeemBodyHold ==
    /\ body.phase = "candidate" /\ ~body.read
    /\ BodyPosition \in body.holds \cap body.inherited
    /\ state' = [state EXCEPT !.bodyDependency.read = TRUE]

DrainDetachedRead ==
    /\ body.read
    /\ state' = [state EXCEPT !.bodyDependency.read = FALSE]

BeginBodyUpload ==
    /\ body.coverage = {} /\ ~body.upload
    /\ state' = [state EXCEPT !.bodyDependency.upload = TRUE]

FinishBodyUpload ==
    /\ body.upload
    /\ state' = [state EXCEPT !.bodyDependency.upload = FALSE]

WithdrawBodyKey ==
    /\ body.phase = "granted" /\ "orphan" \in ledger.granted
    /\ state' = [state EXCEPT !.bodyDependency.phase = "key-withdrawn"]

EnrollRepairInventory ==
    /\ repair = "empty"
    /\ state' = [state EXCEPT !.repairInventory = "enrolled"]

VerifyRepairInventory ==
    /\ head = 1 /\ repair = "enrolled"
    /\ state' = [state EXCEPT !.repairInventory = "verified"]

ReplayRepairInventory ==
    /\ (repair = "verified" \/ (repair = "enrolled" /\ Mutation = "replay-unverified-primary"))
    /\ state' = [state EXCEPT !.repairInventory = IF repair = "verified" THEN "replayed" ELSE "unverified"]

DependencyNext ==
    \/ \E position \in ReplicaPositions : HoldReplica(position) \/ ReleaseReplica(position)
    \/ Publish \/ CertifyCheckpoint
    \/ \E peer \in {1, 2} : PublishCheckpointDecision(peer)
    \/ LoseHistoricalJournal \/ InstallBodyCensus \/ RedeemBodyHold \/ DrainDetachedRead
    \/ BeginBodyUpload \/ FinishBodyUpload \/ WithdrawBodyKey \/ EndSession
    \/ Collect("orphan") \/ Delete("orphan") \/ Settle("orphan")
    \/ PrepareFork \/ VerifyForkInventory \/ PublishFork \/ RetargetFork
    \/ \E member \in Names : CopyForkName(member)
    \/ EnrollRepairInventory \/ VerifyRepairInventory \/ ReplayRepairInventory

PublishRecoveryClosure ==
    /\ head = 1 /\ 1 \notin ledger.recovery /\ Needs(1) \subseteq present
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.recovery = @ \cup {1}, !.version = @ + 1]]

CertifyDecision ==
    /\ (~AuthorityComposition \/ Serving)
    /\ head = 1 /\ ~prefix.certified /\ ledger.epoch = term
    /\ state' = [state EXCEPT !.prefix.certified = TRUE]

PublishDecision(peer) ==
    /\ (~AuthorityComposition \/ Serving)
    /\ prefix.certified /\ peer \in {1, 2, 3} \ prefix.publications
    /\ state' = [state EXCEPT !.prefix.publications = @ \cup {peer},
        !.prefix.activationFloor = IF ledger.epoch = 2 /\ prefix.publications # {} THEN 1 ELSE @]

AcknowledgeDecision ==
    /\ (~AuthorityComposition \/ Serving)
    /\ prefix.certified /\ ~prefix.acknowledged /\ ledger.epoch = term
    /\ (DecisionVisible \/ Mutation = "ack-payload-quorum")
    /\ state' = [state EXCEPT !.prefix.acknowledged = TRUE]

ConfirmReadIndex ==
    /\ (~AuthorityComposition \/ Serving)
    /\ prefix.indexEpoch # term /\ ledger.epoch = term
    /\ \/ head = 0
       \/ DecisionVisible /\ (term = 1 \/ prefix.activationFloor >= head)
       \/ Mutation = "read-unpublished-decision"
    /\ state' = [state EXCEPT !.prefix.indexEpoch = term, !.prefix.indexThrough = head]

CaptureFresh ==
    /\ (~AuthorityComposition \/ Serving)
    /\ prefix.captureEpoch = 0 /\ prefix.indexEpoch # 0 /\ ledger.epoch = term
    /\ (prefix.indexEpoch = term \/ Mutation = "use-stale-index")
    /\ head >= ledger.floor /\ head >= prefix.indexThrough
    /\ Needs(head) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.prefix.captureEpoch = term, !.prefix.captureIndex = prefix.indexEpoch,
                          !.prefix.captureCut = head, !.prefix.readHeld = TRUE]

ReleaseFresh ==
    /\ prefix.readHeld
    /\ state' = [state EXCEPT !.prefix.readHeld = FALSE]

AcknowledgeClosure ==
    /\ (~AuthorityComposition \/ Serving)
    /\ head = 1 /\ ~prefix.closureAcknowledged /\ ledger.epoch = term
    /\ ((1 \in ledger.recovery /\ Needs(1) \subseteq present) \/ Mutation = "ack-before-closure")
    /\ state' = [state EXCEPT !.prefix.closureAcknowledged = TRUE]

InstallRecoveryFence ==
    /\ (~AuthorityComposition \/ Serving)
    /\ ~prefix.fence /\ ledger.epoch = term /\ DecisionVisible
    /\ ledger.recovery = {1} /\ Needs(1) \subseteq present
    /\ state' = [state EXCEPT !.prefix.fence = TRUE, !.ledger.version = @ + 1]

PrefixNext ==
    \/ Seal \/ Install \/ Publish \/ PublishRecoveryClosure \/ ReleaseRecovery
    \/ CertifyDecision \/ (\E peer \in {1, 2, 3} : PublishDecision(peer))
    \/ AcknowledgeDecision \/ ConfirmReadIndex \/ CaptureFresh \/ ReleaseFresh
    \/ AcknowledgeClosure \/ InstallRecoveryFence \/ Trim
    \/ Collect("old") \/ Delete("old") \/ Settle("old")

AppendAttempt(mode, requested, decision) ==
    /\ Serving /\ head = 0
    /\ mode \in {"ordinary", "external"} /\ requested \in {1, 3} /\ decision \in {"accepted", "refused"}
    /\ clock.decision = "unset"
    /\ (mode = "external" \/ requested <= 2 \/ Mutation = "accept-future-time")
    /\ state' = [state EXCEPT !.receiptClock = [clock EXCEPT
        !.chosen = IF mode = "external" /\ requested > 2 /\ Mutation # "unclamped-external" THEN 2 ELSE requested,
        !.observed = 2, !.high = 2, !.mode = mode, !.requested = requested,
        !.decision = decision, !.retained = TRUE]]

ObserveReceiptClock(sample) ==
    /\ Serving
    /\ clock.decision # "unset"
    /\ ((sample = 3 /\ clock.high < 3) \/ (sample = 0 /\ clock.high = 3 /\ ~clock.regressed))
    /\ state' = [state EXCEPT !.receiptClock.high = IF sample > @ \/ Mutation = "rewind-receipt-clock" THEN sample ELSE @,
                          !.receiptClock.regressed = (sample = 0)]

CollectReceipt ==
    /\ Serving
    /\ clock.retained /\ (clock.high >= 3 \/ Mutation = "collect-live-receipt")
    /\ state' = [state EXCEPT !.receiptClock.retained = FALSE]

ReceiptAnswer(bodyTag, expired, decision) ==
    IF expired THEN "expired" ELSE IF bodyTag = "original" THEN decision ELSE "conflict"

RedeemReceipt(bodyTag, answer) ==
    /\ Serving
    /\ bodyTag \in {"original", "other"}
    /\ clock.decision # "unset" /\ clock.redemption = "unset"
    /\ LET expired == clock.high >= 3 IN
        /\ (answer = ReceiptAnswer(bodyTag, expired, clock.decision)
            \/ (Mutation = "replace-receipt-outcome" /\ answer = "accepted"))
        /\ state' = [state EXCEPT !.receiptClock.redemption = answer, !.receiptClock.body = bodyTag,
                              !.receiptClock.expired = expired]

ClockNext ==
    \/ \E mode \in {"ordinary", "external"}, requested \in {1, 3}, decision \in {"accepted", "refused"} :
          AppendAttempt(mode, requested, decision)
    \/ \E sample \in {0, 3} : ObserveReceiptClock(sample)
    \/ CollectReceipt
    \/ \E bodyTag \in {"original", "other"}, answer \in {"accepted", "refused", "expired", "conflict"} :
          RedeemReceipt(bodyTag, answer)

PrepareErasure ==
    /\ Serving /\ head = 1 /\ state.erasure = "open"
    /\ state' = [state EXCEPT !.erasure = "prepared"]

ArmErasure ==
    /\ Serving /\ state.erasure = "prepared"
    /\ ((1 \in ledger.recovery /\ Needs(1) \subseteq present) \/ Mutation = "arm-before-successor")
    /\ state' = [state EXCEPT !.erasure = "armed"]

AdmitTransport ==
    /\ Serving /\ (reader = "open" \/ (AuthorityComposition /\ OldPrefixHold)) /\ transport.phase = "unset"
    /\ state.erasure \in {"open", "prepared"}
    /\ state' = [state EXCEPT !.transport.phase = "admitted", !.transport.deadline = 1]

AdvanceTransportTime ==
    /\ TransportActive /\ transport.now = 0
    /\ state' = [state EXCEPT !.transport.now = 1]

WriteTransport(complete) ==
    /\ TransportActive
    /\ (transport.now < transport.deadline \/ Mutation = "skip-transport-deadline")
    /\ state' = [state EXCEPT !.transport.phase = IF complete THEN "delivered" ELSE "writing",
                          !.transport.writes = @ \cup {transport.now}]

RefuseTransport ==
    /\ TransportActive /\ transport.now >= transport.deadline
    /\ state' = [state EXCEPT !.transport.phase = "refused"]

RevokeOldKey ==
    /\ Serving /\ state.erasure = "armed"
    /\ (~TransportActive \/ transport.now >= transport.deadline)
    /\ state' = [state EXCEPT !.erasure = "revoked"]

ReadOldCache(outcome) ==
    /\ Serving /\ reader = "open" /\ state.erasure = "revoked"
    /\ state.cacheOutcome = "unset"
    /\ (outcome = "erased-under-view" \/ (Mutation = "use-revoked-cache" /\ outcome = "page"))
    /\ state' = [state EXCEPT !.cacheOutcome = outcome]

TransportNext ==
    \/ OpenReader \/ CloseReader \/ BeginIO \/ DrainIO
    \/ Publish \/ PublishRecoveryClosure \/ ReleaseRecovery
    \/ PrepareErasure \/ ArmErasure \/ RevokeOldKey
    \/ AdmitTransport \/ AdvanceTransportTime \/ RefuseTransport
    \/ \E complete \in BOOLEAN : WriteTransport(complete)
    \/ \E outcome \in {"erased-under-view", "page"} : ReadOldCache(outcome)
    \/ DisposeResidence \/ EndSession
    \/ \E name \in Names : Collect(name) \/ Delete(name) \/ Settle(name)

ReadOriginProof ==
    /\ ordered.origin /\ ordered.witness = {}
    /\ state' = [state EXCEPT !.orderedDelivery.witness = {OriginalReceipt}]

CloseOrigin ==
    /\ ordered.origin
    /\ state' = [state EXCEPT !.orderedDelivery.origin = FALSE]

ProtectOrderedDelivery(enrolled) ==
    /\ head = 1 /\ ~ordered.everHeld /\ Needs(1) \cap ledger.granted = {}
    /\ (enrolled \/ Mutation = "route-only-enrollment")
    /\ state' = [state EXCEPT !.orderedDelivery.enrolled = enrolled,
        !.orderedDelivery.hold = TRUE, !.orderedDelivery.everHeld = TRUE, !.ledger.version = @ + 1]

LeaseOrderedDelivery ==
    /\ ordered.hold /\ ordered.now < 2 /\ ~ordered.lease
    /\ state' = [state EXCEPT !.orderedDelivery.lease = TRUE]

ApplyOrderedDelivery ==
    /\ ordered.lease /\ ordered.now < 2 /\ ~ordered.applied
    /\ state' = [state EXCEPT !.orderedDelivery.applied = TRUE]

ValidateOrderedReceipt(proof) ==
    /\ ordered.applied /\ ordered.evidence = {}
    /\ \/ proof \in ordered.witness
       \/ Mutation = "ordered-same-offset" /\
          (\E observed \in ordered.witness : observed.position = proof.position)
    /\ state' = [state EXCEPT !.orderedDelivery.evidence = {proof}]

DropOrderedHold ==
    /\ ordered.hold /\ ~ordered.released
    /\ (ordered.now = 2 \/ Mutation = "drop-delivery-hold")
    /\ state' = [state EXCEPT !.orderedDelivery.hold = FALSE, !.orderedDelivery.lease = FALSE,
                          !.ledger.version = @ + 1]

ReleaseOrderedDelivery ==
    /\ ordered.evidence # {} /\ ~ordered.released
    /\ (ordered.now < 2 \/ Mutation = "ignore-delivery-cutoff")
    /\ ((ordered.lease /\ ordered.hold) \/ Mutation = "drop-delivery-hold")
    /\ state' = [state EXCEPT !.orderedDelivery.released = TRUE,
                         !.orderedDelivery.releasedAfterClosure = ~ordered.origin]

TickOrdered ==
    /\ ordered.now < 2 /\ ~ordered.released
    /\ state' = [state EXCEPT !.orderedDelivery.now = @ + 1]

OrderedNext ==
    \/ Publish \/ ReadOriginProof \/ CloseOrigin
    \/ \E enrolled \in BOOLEAN : ProtectOrderedDelivery(enrolled)
    \/ LeaseOrderedDelivery \/ ApplyOrderedDelivery \/ DropOrderedHold \/ ReleaseOrderedDelivery \/ TickOrdered
    \/ \E proof \in {OriginalReceipt, SubstitutedReceipt} : ValidateOrderedReceipt(proof)

RetryRescan ==
    /\ ledger.epoch = 2 /\ ~retryScan /\ "old" \notin ledger.granted
    /\ Mutation # "only-block-signals"
    /\ state' = [state EXCEPT !.retryScan = TRUE]

RetryBlockedScan ==
    /\ retryScan /\ hold = "live" /\ "old" \notin ledger.granted
    /\ state' = [state EXCEPT !.retryScan = FALSE]

RetryCollect == retryScan /\ Collect("old")

RetryNext ==
    \/ Seal \/ Install \/ ReleaseHold
    \/ RetryRescan \/ RetryBlockedScan \/ RetryCollect \/ Delete("old") \/ Settle("old")

RetryFair ==
    /\ WF_Vars(RetryRescan) /\ WF_Vars(RetryCollect) /\ WF_Vars(Delete("old")) /\ WF_Vars(Settle("old"))

EditReplicaReader(readerId, value) ==
    state' = [state EXCEPT !.replica.readers[readerId] = value]

RequestReplicaReader(readerId, first) ==
    /\ replica.readers[readerId].phase = "idle"
    /\ EditReplicaReader(readerId, [replica.readers[readerId] EXCEPT
        !.phase = "opening", !.request = "pending", !.first = first])

ApplyReplicaReader(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.request = "pending" /\ current.first >= replica.authorized
    /\ EditReplicaReader(readerId, [current EXCEPT !.request = "applied", !.pin = current.first])

ReceiveReplicaReader(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase = "opening" /\ current.request = "applied"
    /\ EditReplicaReader(readerId, [current EXCEPT !.phase = "open"])

BeginReplicaRead(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase = "open"
    /\ EditReplicaReader(readerId, [current EXCEPT !.phase = "reading"])

CancelReplicaReader(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase \in {"opening", "open", "reading"}
    /\ EditReplicaReader(readerId, [current EXCEPT !.phase = IF current.phase = "reading" THEN "draining" ELSE "drained"])

CompleteReplicaRead(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase \in {"reading", "draining"}
    /\ EditReplicaReader(readerId, [current EXCEPT !.phase = IF current.phase = "draining" THEN "drained" ELSE "open"])

LostReplicaProcess(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase \in {"opening", "open", "reading", "draining", "drained"}
    /\ EditReplicaReader(readerId, [current EXCEPT !.phase = "gone"])

ConfirmReplicaStop(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase = "gone"
    /\ EditReplicaReader(readerId, [current EXCEPT !.stopped = TRUE])

ObserveReplicaTimeout(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ current.phase \in {"opening", "open", "reading", "draining", "drained", "gone"}
    /\ EditReplicaReader(readerId, [current EXCEPT !.timedOut = TRUE])

CloseReplicaReader(readerId) ==
    LET current == replica.readers[readerId] IN
    /\ \/ current.phase = "drained"
       \/ current.phase = "gone" /\ current.stopped
       \/ Mutation = "close-replica-on-cancel" /\ current.phase = "draining"
       \/ Mutation = "replica-timeout-as-stop" /\ current.timedOut /\ current.phase # "released"
    /\ EditReplicaReader(readerId, [current EXCEPT !.phase = "released", !.pin = NoPin,
        !.request = IF Mutation = "skip-empty-replica-close" /\ current.pin = NoPin THEN @ ELSE "fenced"])

AuthorizeReplicaTrim(first) ==
    /\ replica.authorized < first
    /\ \/ ReplicaPrefix(first) \cap Reach = {}
       \/ Profile = "replica-archive" /\ Mutation = "ignore-pending-archive" /\ ~archive.copying
       \/ Profile = "replica-archive" /\ Mutation = "ignore-copy-drain" /\ archive.pin # "journal"
    /\ state' = [state EXCEPT !.replica.authorized = first]

ApplyReplicaTrim(first) ==
    /\ replica.physical < first /\ first <= replica.authorized
    /\ state' = [state EXCEPT !.replica.physical = first, !.present = @ \ ReplicaPrefix(first)]

ReplicaReaderNext ==
    \/ \E readerId \in ReplicaReaders :
        \/ \E first \in ReplicaOffsets : RequestReplicaReader(readerId, first)
        \/ ApplyReplicaReader(readerId) \/ ReceiveReplicaReader(readerId) \/ BeginReplicaRead(readerId)
        \/ CancelReplicaReader(readerId) \/ CompleteReplicaRead(readerId) \/ LostReplicaProcess(readerId)
        \/ ConfirmReplicaStop(readerId) \/ ObserveReplicaTimeout(readerId) \/ CloseReplicaReader(readerId)
    \/ \E first \in ReplicaOffsets : AuthorizeReplicaTrim(first) \/ ApplyReplicaTrim(first)

PinArchiveJournal ==
    /\ archive.pin = "none" /\ replica.authorized = 0
    /\ state' = [state EXCEPT !.archive.pin = "journal"]

StartArchiveCopy ==
    /\ archive.pin = "journal" /\ ~archive.copying /\ replica.authorized = 0
    /\ state' = [state EXCEPT !.archive.copying = TRUE]

FinishArchiveCopy ==
    /\ archive.copying
    /\ state' = [state EXCEPT !.archive.copying = FALSE]

VerifyArchiveInventory ==
    /\ archive.pin = "journal" /\ archive.copying /\ ~archive.verified
    /\ ReplicaRecord(0) \in present
    /\ state' = [state EXCEPT !.archive.verified = TRUE]

PublishArchiveInventory ==
    /\ archive.pin = "journal" /\ (archive.verified \/ Mutation = "publish-unverified-archive")
    /\ state' = [state EXCEPT !.archive.pin = "archive"]

EndArchivePin ==
    /\ archive.pin \in {"journal", "archive"}
    /\ state' = [state EXCEPT !.archive.pin = "closed"]

ReplicaArchiveNext ==
    \/ PinArchiveJournal \/ StartArchiveCopy \/ FinishArchiveCopy \/ VerifyArchiveInventory \/ PublishArchiveInventory
    \/ EndArchivePin \/ AuthorizeReplicaTrim(1) \/ ApplyReplicaTrim(1)

PlanUnlink ==
    /\ reference.writer \in {"idle", "submitted"}
    /\ "reference-one" \in reference.current
    /\ state' = [state EXCEPT !.reference.writer = "prepared", !.reference.plannedAt = reference.head,
                         !.reference.planned = reference.current \ {"reference-one"}]

UnlinkOther(name) ==
    /\ name \in reference.current \ {"reference-one"}
    /\ state' = [state EXCEPT !.reference.head = @ + 1, !.reference.current = @ \ {name},
                         !.reference.withdrawn = @ \cup {name}, !.reference.backfilled = NoSequence]

WriteUnlinkedManifest ==
    /\ reference.writer = "prepared"
    /\ LET sequence == IF Mutation = "append-stale-manifest" THEN reference.head + 1 ELSE reference.plannedAt + 1
           advances == sequence > reference.head
       IN state' = [state EXCEPT !.reference.writer = "submitted",
            !.reference.head = IF advances THEN sequence ELSE @,
            !.reference.current = IF advances THEN reference.planned ELSE @,
            !.reference.backfilled = IF sequence < reference.head THEN sequence ELSE NoSequence,
            !.reference.withdrawn = IF advances THEN @ \cup (reference.current \ reference.planned) ELSE @,
            !.reference.advancedAfterBackfill = @ \/ (reference.backfilled # NoSequence /\ advances)]

ConfirmUnlink ==
    /\ reference.writer = "submitted"
    /\ ("reference-one" \notin reference.current \/ Mutation = "confirm-unlink-put-reply")
    /\ state' = [state EXCEPT !.reference.writer = "confirmed"]

ReadReferenceHead ==
    /\ reference.listed # reference.head
    /\ state' = [state EXCEPT !.reference.listed = reference.head]

ReadReferenceManifest ==
    /\ reference.listed # NoSequence
    /\ (reference.listed = reference.head \/
        (reference.listed = reference.backfilled /\ Mutation = "trust-backfilled-reference"))
    /\ state' = [state EXCEPT !.reference.listed = NoSequence,
                         !.reference.readStale = @ \/ (reference.listed # reference.head)]

ReferenceManifestNext ==
    \/ PlanUnlink \/ WriteUnlinkedManifest \/ ConfirmUnlink \/ ReadReferenceHead \/ ReadReferenceManifest
    \/ \E name \in ReferenceNames : UnlinkOther(name)
    \/ Collect("reference-one") \/ Delete("reference-one") \/ Settle("reference-one")

PublishSharedReference(child) ==
    /\ child \in {1, 2} \ sharedReferences.referrers
    /\ (child = 1 \/ 1 \in sharedReferences.referrers)
    /\ state' = [state EXCEPT !.sharedReferences.referrers = @ \cup {child},
        !.sharedReferences.revision = IF Mutation = "count-direct-parent-only" /\ child = 2 THEN @ ELSE @ + 1]

PublishIndependentReference ==
    /\ ~sharedReferences.independent
    /\ state' = [state EXCEPT !.sharedReferences.independent = TRUE,
        !.sharedReferences.revision = IF Mutation = "count-independent-reference" THEN @ + 1 ELSE @]

RefuseSharedReference ==
    /\ sharedReferences.revision < 2
    /\ state' = [state EXCEPT !.sharedReferences.revision = IF Mutation = "count-refused-reference" THEN @ + 1 ELSE @]

ScanReferences ==
    /\ sharedReferences.scan = "idle"
    /\ state' = [state EXCEPT !.sharedReferences.scan = "reading",
        !.sharedReferences.startRevision = sharedReferences.revision]

TakeReferenceInventory ==
    /\ sharedReferences.scan = "reading"
    /\ state' = [state EXCEPT !.sharedReferences.scan = "ready",
        !.sharedReferences.inventory = sharedReferences.referrers]

AuthorizeReferenceInventory ==
    /\ sharedReferences.scan = "ready"
    /\ (sharedReferences.revision = sharedReferences.startRevision \/ Mutation = "skip-reference-revision")
    /\ state' = [state EXCEPT !.sharedReferences.scan = "accepted",
        !.sharedReferences.authorizedIncomplete = (sharedReferences.inventory # sharedReferences.referrers)]

RetryReferenceInventory ==
    /\ sharedReferences.scan = "ready" /\ sharedReferences.revision # sharedReferences.startRevision
    /\ state' = [state EXCEPT !.sharedReferences.scan = "idle"]

SharedReferenceNext ==
    \/ \E child \in {1, 2} : PublishSharedReference(child)
    \/ PublishIndependentReference \/ RefuseSharedReference \/ ScanReferences \/ TakeReferenceInventory
    \/ AuthorizeReferenceInventory \/ RetryReferenceInventory

CommitOffloaded(acknowledged) ==
    /\ offloaded.append = "pending"
    /\ state' = [state EXCEPT !.offloaded.append = "committed", !.offloaded.acknowledged = acknowledged]

SealAbsentOffloaded ==
    /\ offloaded.append = "pending"
    /\ state' = [state EXCEPT !.offloaded.append = "sealed-absent"]

BindOffloadedPublication ==
    /\ ~offloaded.bound
    /\ \/ offloaded.append = "committed"
       \/ offloaded.append = "pending" /\ Mutation = "offloaded-trust-pending-append"
    /\ state' = [state EXCEPT !.offloaded.bound = TRUE, !.ledger.producer = FALSE]

AdmitOffloadedRead ==
    /\ offloaded.append = "committed" /\ ~offloaded.read
    /\ (~offloaded.fenced \/ Mutation = "offloaded-reopen-fenced-route")
    /\ state' = [state EXCEPT !.offloaded.read = TRUE, !.offloaded.reopened = offloaded.fenced]

DrainOffloadedRead ==
    /\ offloaded.read
    /\ state' = [state EXCEPT !.offloaded.read = FALSE]

PrepareOffloadedSuccessor ==
    /\ offloaded.successor = "unprepared"
    /\ state' = [state EXCEPT !.offloaded.successor =
        IF Mutation = "offloaded-incomplete-successor" THEN "incomplete" ELSE "complete"]

ExcludeOffloadedDependencies ==
    /\ ~offloaded.fenced /\ Needs(1) \subseteq present
    /\ \/ offloaded.successor = "complete"
       \/ offloaded.successor = "incomplete" /\ Mutation = "offloaded-incomplete-successor"
    /\ state' = [state EXCEPT !.offloaded.fenced = TRUE, !.ledger.version = @ + 1]

TrimOffloadedActiveJournal ==
    /\ offloaded.fenced /\ ~offloaded.read /\ ~offloaded.journalTrimmed
    /\ state' = [state EXCEPT !.offloaded.journalTrimmed = TRUE]

WithdrawOffloadedKey ==
    /\ offloaded.pending /\ ~offloaded.keyWithdrawn
    /\ state' = [state EXCEPT !.offloaded.keyWithdrawn = TRUE]

CrashOffloadedCollector ==
    /\ OffloadedGranted /\ ~OffloadedSettled /\ offloaded.crashStage = "never"
    /\ LET stage == IF ~OffloadedPresent THEN "after-delete"
                    ELSE IF offloaded.keyWithdrawn THEN "after-key" ELSE "before-key"
       IN state' = [state EXCEPT !.offloaded.crashStage = stage,
            !.offloaded.pending = IF Mutation = "offloaded-lose-grant-on-crash" THEN FALSE ELSE @]

OffloadedNext ==
    \/ \E acknowledged \in BOOLEAN : CommitOffloaded(acknowledged)
    \/ SealAbsentOffloaded \/ BindOffloadedPublication \/ AdmitOffloadedRead \/ DrainOffloadedRead
    \/ PrepareOffloadedSuccessor \/ ExcludeOffloadedDependencies \/ TrimOffloadedActiveJournal
    \/ Collect(OffloadedSource) \/ WithdrawOffloadedKey \/ CrashOffloadedCollector
    \/ Delete(OffloadedSource) \/ Settle(OffloadedSource)

OffloadedFair ==
    /\ WF_Vars(Collect(OffloadedSource)) /\ WF_Vars(WithdrawOffloadedKey)
    /\ WF_Vars(Delete(OffloadedSource)) /\ WF_Vars(Settle(OffloadedSource))

AdvancePublishedMetadata(g) ==
    /\ metadata.published < g /\ g <= 3
    /\ MetadataNames[g] \in present \ ledger.granted
    /\ state' = [state EXCEPT !.metadata.published = g]

RepublishMetadata ==
    /\ Mutation = "publish-metadata-backwards"
    /\ metadata.published > 1
    /\ ~metadata.republished
    /\ state' = [state EXCEPT !.metadata = [metadata EXCEPT !.published = 1, !.republished = TRUE],
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

AdmitMetadataReader(r, generation) ==
    /\ metadata.held[r] = MetadataIdle
    /\ (generation = metadata.published \/ Mutation = "admit-stale-metadata")
    /\ state' = [state EXCEPT !.metadata.held[r] = generation]

CloseMetadataReader(r) ==
    /\ metadata.held[r] \in 1..3
    /\ state' = [state EXCEPT !.metadata.held[r] = MetadataIdle]

MetadataNext ==
    \/ (\E g \in 2..3 : AdvancePublishedMetadata(g)) \/ RepublishMetadata
    \/ \E r \in MetadataReaders : CloseMetadataReader(r) \/ (\E g \in 1..3 : AdmitMetadataReader(r, g))
    \/ \E x \in Names : Collect(x) \/ Delete(x) \/ Settle(x)

AuthorityCompositionNext ==
    \/ PrefixNext
    \/ BeginIO \/ DrainIO
    \/ \E cut \in 0..1 : AdmitRecovery(cut)
    \/ FinishRecovery(FALSE) \/ BeginBodyIO \/ DrainBodyIO
    \/ OpenCurrentQuery \/ CloseCurrentQuery \/ BeginCurrentIO \/ DrainCurrentIO
    \/ AdmitTransport \/ AdvanceTransportTime \/ RefuseTransport
    \/ \E complete \in BOOLEAN : WriteTransport(complete)
    \/ AdvanceCutFloor \/ DisposeResidence \/ EndSession \/ SettleResidence
    \/ \E name \in Names : Collect(name) \/ Delete(name) \/ Settle(name)

AuthorityCompositionState == [state EXCEPT !.ledger.version = 0,
    !.prefix.publications = Cardinality(@)]

StartOwnerAcquisition ==
    /\ owners.phase = "idle"
    /\ state' = [state EXCEPT !.owners.phase = "acquiring"]

PinOwnersTogether ==
    /\ Profile = "physical-owners-atomic"
    /\ owners.phase = "acquiring"
    /\ owners.held = {}
    /\ PhysicalOwners \subseteq present \ ledger.granted
    /\ state' = [state EXCEPT !.owners.held = PhysicalOwners,
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

PinOneOwner(x) ==
    /\ Profile = "physical-owners"
    /\ owners.phase = "acquiring"
    /\ x \in (IF owners.held = {} THEN {"serving"} ELSE PhysicalOwners \ owners.held)
    /\ x \in present
    /\ (x \notin ledger.granted \/ Mutation = "owner-ignores-prior-grant")
    /\ state' = [state EXCEPT !.owners.held = @ \cup {x},
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

BeginOwnerRead ==
    /\ owners.phase = "acquiring"
    /\ (owners.held = PhysicalOwners \/ (owners.held # {} /\ Mutation = "read-with-one-owner"))
    /\ state' = [state EXCEPT !.owners = [owners EXCEPT !.phase = "reading", !.reading = TRUE]]

AcceptOwnerDestination ==
    /\ owners.phase = "reading"
    /\ PhysicalOwners \subseteq present
    /\ state' = [state EXCEPT !.owners = [owners EXCEPT !.phase = "durable", !.reading = FALSE, !.accepted = TRUE]]

PublishOwnerCopy ==
    /\ owners.phase = "durable"
    /\ owners.accepted
    /\ state' = [state EXCEPT !.owners = [owners EXCEPT !.phase = "published", !.held = {}],
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

CancelOwnerCopy ==
    /\ owners.phase \in {"acquiring", "reading", "durable"}
    /\ state' = [state EXCEPT !.owners = [owners EXCEPT !.phase = "closing",
        !.partialRefusal = (owners.phase = "acquiring" /\ owners.held = {"serving"} /\ "archive" \in ledger.granted)]]

DrainOwnerRead ==
    /\ owners.phase = "closing"
    /\ owners.reading
    /\ state' = [state EXCEPT !.owners.reading = FALSE]

ReleaseOwner(x) ==
    /\ owners.phase = "closing"
    /\ (~owners.reading \/ Mutation = "owner-releases-before-drain")
    /\ x \in owners.held
    /\ state' = [state EXCEPT !.owners.held = @ \ {x},
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

CloseOwnerAcquisition ==
    /\ owners.phase = "closing" /\ owners.held = {} /\ ~owners.reading
    /\ state' = [state EXCEPT !.owners.phase = "cancelled"]

PhysicalOwnersNext ==
    \/ StartOwnerAcquisition \/ PinOwnersTogether \/ BeginOwnerRead \/ AcceptOwnerDestination \/ PublishOwnerCopy
    \/ CancelOwnerCopy \/ DrainOwnerRead \/ CloseOwnerAcquisition
    \/ \E x \in PhysicalOwners : PinOneOwner(x) \/ ReleaseOwner(x) \/ Collect(x) \/ Delete(x) \/ Settle(x)

ReplaceReplayTable ==
    /\ replayCopy.table = 1
    /\ state' = [state EXCEPT !.replayCopy.table = 2]

LoseReplayArtefact ==
    /\ replayCopy.hasArtefact
    /\ state' = [state EXCEPT !.replayCopy.hasArtefact = FALSE]

ObserveReplayTable ==
    /\ replayCopy.planned = 0
    /\ (replayCopy.table = 1 \/ Mutation = "replay-ignores-root-digest")
    /\ state' = [state EXCEPT !.replayCopy.planned = replayCopy.table]

CopyReplayTable ==
    /\ replayCopy.planned # 0
    /\ replayCopy.copiedTable = 0
    /\ (replayCopy.table = replayCopy.planned \/ Mutation = "replay-ignores-copy-digest")
    /\ state' = [state EXCEPT !.replayCopy.copiedTable = replayCopy.table]

CopyReplayMember(x) ==
    /\ replayCopy.planned # 0
    /\ x \in ReplayFiles \ replayCopy.copiedFiles
    /\ (x \notin ReplayArtefact \/ replayCopy.hasArtefact)
    /\ state' = [state EXCEPT !.replayCopy.copiedFiles = @ \cup {x}]

PublishReplayCopy ==
    /\ ~replayCopy.published
    /\ replayCopy.planned # 0
    /\ LET expected == ReplayPrimary
          \cup (IF Mutation = "replay-omits-retained-source" THEN {} ELSE ReplaySource)
          \cup (IF Mutation = "replay-omits-artefact" THEN {} ELSE ReplayArtefact)
       IN ((replayCopy.copiedTable # 0 /\ expected \subseteq replayCopy.copiedFiles) \/ Mutation = "replay-publishes-early")
    /\ state' = [state EXCEPT !.replayCopy.published = TRUE]

ReplayCopyNext ==
    \/ ReplaceReplayTable \/ LoseReplayArtefact \/ ObserveReplayTable \/ CopyReplayTable \/ PublishReplayCopy
    \/ \E x \in ReplayFiles : CopyReplayMember(x)

StageReset ==
    /\ ~reset.prepared
    /\ state' = [state EXCEPT !.reset.prepared = TRUE]

PublishReset ==
    /\ reset.prepared /\ ~reset.published
    /\ state' = [state EXCEPT !.reset.published = TRUE]

AdoptReset ==
    /\ reset.published /\ ~reset.adopted
    /\ state' = [state EXCEPT !.reset.adopted = TRUE]

RestartReset ==
    /\ ~reset.restarted /\ "old" \in present
    /\ state' = [state EXCEPT !.reset.restarted = TRUE, !.reset.adopted = FALSE]

AdmitResetReader ==
    /\ ~reset.reader /\ ~reset.floor /\ ~reset.adopted
    /\ state' = [state EXCEPT !.reset.reader = TRUE]

DrainResetReader ==
    /\ reset.reader
    /\ state' = [state EXCEPT !.reset.reader = FALSE]

InstallResetReceipt ==
    /\ reset.prepared /\ ~reset.receipt
    /\ (reset.adopted \/ Mutation = "reset-skips-adoption")
    /\ state' = [state EXCEPT !.reset.receipt = TRUE]

AdvanceResetFloor ==
    /\ reset.receipt /\ ~reset.floor
    /\ (~reset.reader \/ Mutation = "reset-ignores-reader")
    /\ state' = [state EXCEPT !.reset.floor = TRUE]

ResetNext ==
    \/ StageReset \/ PublishReset \/ AdoptReset \/ RestartReset
    \/ AdmitResetReader \/ DrainResetReader \/ InstallResetReceipt \/ AdvanceResetFloor
    \/ Collect("old") \/ Delete("old") \/ Settle("old")

AdmitRetainedMarkerRead ==
    /\ release.marker /\ ~release.reader /\ release.phase = "queued"
    /\ state' = [state EXCEPT !.retainedRelease.reader = TRUE]

DrainRetainedMarkerRead ==
    /\ release.reader
    /\ state' = [state EXCEPT !.retainedRelease.reader = FALSE]

ForgetRetainedMarker ==
    /\ Mutation = "release-forgets-hidden-marker" /\ release.phase = "queued" /\ release.marker
    /\ state' = [state EXCEPT !.retainedRelease.marker = FALSE, !.present = @ \ {"retained-marker"}]

LoseReleaseReceipt ==
    /\ release.receipt # "missing"
    /\ state' = [state EXCEPT !.retainedRelease.receipt = "missing"]

RetainedReleaseNext ==
    \/ AdmitRetainedMarkerRead \/ DrainRetainedMarkerRead \/ ForgetRetainedMarker \/ LoseReleaseReceipt
    \/ \E x \in {"old", "new"} : Collect(x) \/ Delete(x) \/ Settle(x)

ReplaceFragmentRoute(route) ==
    /\ fragment.route = FragmentOrigin /\ route \in FragmentReplacements
    /\ state' = [state EXCEPT !.fragment.route = route]

OpenFragmentRoute ==
    /\ fragment.opened # fragment.route
    /\ state' = [state EXCEPT !.fragment.opened = fragment.route]

PlanFragment ==
    /\ fragment.phase = "planning"
    /\ LET requested == IF Mutation = "fragment-rebinds" THEN fragment.route ELSE FragmentOrigin
           sent == requested = fragment.route
       IN state' = [state EXCEPT !.fragment = [fragment EXCEPT !.requested = requested,
            !.phase = IF sent THEN "sent" ELSE "fallback",
            !.answer = IF sent THEN FragmentAbsent ELSE FragmentOrigin]]

ReceiveFragment ==
    /\ fragment.phase = "sent"
    /\ LET matches == CASE Mutation = "fragment-trusts-plan" -> TRUE
                         [] Mutation = "fragment-ignores-epoch" -> fragment.opened.storage = fragment.requested.storage
                         [] OTHER -> fragment.opened = fragment.requested
       IN state' = [state EXCEPT !.fragment = [fragment EXCEPT !.captured = fragment.opened,
             !.phase = IF matches THEN "reading" ELSE "fallback",
             !.answer = IF matches THEN FragmentAbsent ELSE FragmentOrigin]]

CompleteFragment ==
    /\ fragment.phase = "reading"
    /\ state' = [state EXCEPT !.fragment = [fragment EXCEPT !.phase = "answered", !.answer = fragment.captured]]

FragmentNext == \E route \in FragmentReplacements : ReplaceFragmentRoute(route)
    \/ OpenFragmentRoute \/ PlanFragment \/ ReceiveFragment \/ CompleteFragment

OpenUnversionedRead ==
    /\ ~unversioned.held
    /\ (~unversioned.fenced \/ Mutation = "unversioned-skips-read-fence")
    /\ unversioned.object = "original"
    /\ state' = [state EXCEPT !.unversioned.held = TRUE]

ReleaseUnversionedRead ==
    /\ unversioned.held
    /\ state' = [state EXCEPT !.unversioned.held = FALSE]

AdmitUnversionedCreate ==
    /\ unversioned.phase = "open" /\ ~unversioned.lateCreate
    /\ state' = [state EXCEPT !.unversioned.lateCreate = TRUE]

ApplyUnversionedCreate ==
    /\ unversioned.lateCreate
    /\ state' = [state EXCEPT !.unversioned.lateCreate = FALSE,
        !.unversioned.object = IF @ = "missing" THEN "replacement" ELSE @]

AuthorizeUnversionedRetirement ==
    /\ unversioned.phase = "open" /\ ~unversioned.held /\ ~unversioned.versioned
    /\ unversioned.object \in {"original", "missing"}
    /\ state' = [state EXCEPT !.unversioned = [unversioned EXCEPT
        !.expected = unversioned.object, !.phase = "authorized", !.fenced = TRUE]]

SendUnversionedReplacement ==
    /\ unversioned.phase = "authorized" /\ unversioned.requests < 2 /\ ~unversioned.versioned
    /\ state' = [state EXCEPT !.unversioned.requests = @ + 1, !.unversioned.pending = @ + 1]

ApplyUnversionedReplacement ==
    /\ unversioned.pending > 0
    /\ LET matches == unversioned.object = unversioned.expected \/ Mutation = "unversioned-replaces-unconditionally"
       IN state' = [state EXCEPT !.unversioned.pending = @ - 1,
            !.unversioned.object = IF matches THEN "tombstone" ELSE @,
            !.unversioned.hidden = @ \/ (matches /\ unversioned.versioned /\ unversioned.object \in {"original", "replacement"})]

ChangeUnversionedBucket ==
    /\ Mutation = "unversioned-allows-versioning" /\ ~unversioned.versioned
    /\ state' = [state EXCEPT !.unversioned.versioned = TRUE]

WitnessUnversionedReplacement ==
    /\ unversioned.phase = "authorized" /\ ~unversioned.witnessed /\ ~unversioned.versioned
    /\ \/ unversioned.object = "tombstone"
       \/ Mutation = "unversioned-settles-on-missing" /\ unversioned.object = "missing"
    /\ state' = [state EXCEPT !.unversioned.witnessed = TRUE]

SettleUnversionedRetirement ==
    /\ unversioned.phase = "authorized" /\ unversioned.witnessed
    /\ (~unversioned.versioned \/ Mutation = "unversioned-allows-versioning")
    /\ state' = [state EXCEPT !.unversioned.phase = "settled",
        !.unversioned.fenced = (Mutation = "unversioned-leaves-owner-closed")]

PurgeUnversionedTombstone ==
    /\ Mutation = "unversioned-purges-before-disposal" /\ unversioned.phase = "settled"
    /\ unversioned.object = "tombstone"
    /\ state' = [state EXCEPT !.unversioned.object = "missing"]

UnversionedNext ==
    \/ OpenUnversionedRead \/ ReleaseUnversionedRead \/ AdmitUnversionedCreate \/ ApplyUnversionedCreate
    \/ AuthorizeUnversionedRetirement \/ SendUnversionedReplacement \/ ApplyUnversionedReplacement
    \/ ChangeUnversionedBucket \/ WitnessUnversionedReplacement \/ SettleUnversionedRetirement \/ PurgeUnversionedTombstone

ChangeCopyEvidence(identity, metadataDigest) ==
    /\ ~copyEvidence.changed
    /\ identity \in CopyIdentities /\ metadataDigest \in 1..2
    /\ state' = [state EXCEPT !.copyEvidence = [copyEvidence EXCEPT
        !.source = identity, !.metadata = metadataDigest, !.changed = TRUE]]

PlanCopyEvidence ==
    /\ copyEvidence.planned = MissingCopyEvidence
    /\ state' = [state EXCEPT !.copyEvidence.planned = copyEvidence.source]

CopyWithEvidence ==
    /\ copyEvidence.planned # MissingCopyEvidence /\ copyEvidence.copied = MissingCopyEvidence
    /\ \/ copyEvidence.planned = copyEvidence.source
       \/ Mutation = "copy-trusts-version-token" /\ OpaqueCopyVersion(copyEvidence.planned) = OpaqueCopyVersion(copyEvidence.source)
       \/ Mutation = "copy-accepts-lost-evidence" /\ copyEvidence.source = 0
       \/ Mutation = "copy-fabricates-receipt"
    /\ (copyEvidence.metadata = 1 \/ Mutation = "copy-ignores-metadata")
    /\ state' = [state EXCEPT !.copyEvidence = [copyEvidence EXCEPT !.supplied = copyEvidence.source,
        !.copied = IF Mutation = "copy-fabricates-receipt" THEN copyEvidence.planned ELSE copyEvidence.source,
        !.copiedMetadata = copyEvidence.metadata]]

PublishCopyWithEvidence ==
    /\ ~copyEvidence.published /\ copyEvidence.copied # MissingCopyEvidence
    /\ state' = [state EXCEPT !.copyEvidence.published = TRUE]

CopyEvidenceNext ==
    \/ PlanCopyEvidence \/ CopyWithEvidence \/ PublishCopyWithEvidence
    \/ \E identity \in CopyIdentities, metadataDigest \in 1..2 : ChangeCopyEvidence(identity, metadataDigest)

AdvanceReaderSweepCatalog ==
    /\ readerSweep.current < 2
    /\ state' = [state EXCEPT !.readerSweep.current = @ + 1,
        !.present = @ \cup (ReaderSweepNeeds(readerSweep.current + 1) \ ReaderSweepNeeds(readerSweep.current))]

AdmitSweepReader(id, cut) ==
    /\ readerSweep.readers[id] = NoSweepReader
    /\ cut <= readerSweep.current
    /\ (cut = readerSweep.current \/ Mutation = "sweep-admits-stale")
    /\ state' = [state EXCEPT !.readerSweep.readers[id] = [catalog |-> cut, open |-> TRUE, reading |-> FALSE]]

BeginSweepRead(id) ==
    /\ readerSweep.readers[id].open /\ ~readerSweep.readers[id].reading
    /\ state' = [state EXCEPT !.readerSweep.readers[id].reading = TRUE]

CloseSweepReader(id) ==
    /\ readerSweep.readers[id].open
    /\ state' = [state EXCEPT !.readerSweep.readers[id] =
        IF @.reading THEN [@ EXCEPT !.open = FALSE] ELSE NoSweepReader]

DrainSweepRead(id) ==
    /\ readerSweep.readers[id].reading
    /\ state' = [state EXCEPT !.readerSweep.readers[id] =
        IF @.open THEN [@ EXCEPT !.reading = FALSE] ELSE NoSweepReader]

PublishSweepRelease(name) ==
    /\ ReaderSweepRetired(name) <= readerSweep.current
    /\ name \notin readerSweep.released
    /\ state' = [state EXCEPT !.readerSweep.released = @ \cup {name}]

CaptureReaderSweep ==
    /\ readerSweep.plan = NoReaderSweep
    /\ LET active == IF Mutation = "sweep-ignores-holds" THEN {}
            ELSE {readerSweep.readers[r].catalog : r \in {id \in ReaderSweepReaders :
                readerSweep.readers[id].open \/ Mutation # "sweep-ignores-drain"}} \ {ReaderSweepIdle}
           reachable == active \cup {readerSweep.current}
       IN state' = [state EXCEPT !.readerSweep.plan = [head |-> readerSweep.current,
            floor |-> CHOOSE cut \in reachable : \A other \in reachable : cut <= other,
            protected |-> UNION {ReaderSweepNeeds(cut) : cut \in reachable}]]

EndReaderSweep ==
    /\ readerSweep.plan # NoReaderSweep
    /\ state' = [state EXCEPT !.readerSweep.plan = NoReaderSweep]

ReaderSweepNext ==
    \/ AdvanceReaderSweepCatalog \/ CaptureReaderSweep \/ EndReaderSweep
    \/ \E id \in ReaderSweepReaders : BeginSweepRead(id) \/ CloseSweepReader(id) \/ DrainSweepRead(id)
        \/ (\E cut \in ReaderSweepCuts : AdmitSweepReader(id, cut))
    \/ \E name \in ReaderSweepNames : PublishSweepRelease(name) \/ Collect(name) \/ Delete(name) \/ Settle(name)

StageCatalogRetirement ==
    /\ retirement.head < 2 /\ retirement.intent = NoGeneration /\ retirement.accepted = retirement.head
    /\ state' = [state EXCEPT !.retirement.intent = retirement.head + 1, !.retirement.accepted = retirement.head + 1]

InstallRetirementCatalog ==
    /\ retirement.intent = retirement.head + 1 /\ retirement.intent # NoGeneration
    /\ RetirementNeeds(retirement.intent) \subseteq present
    /\ state' = [state EXCEPT !.retirement.head = retirement.intent, !.ledger.version = @ + 1]

AcknowledgeRetirement ==
    /\ retirement.intent # NoGeneration /\ retirement.receipt < retirement.intent
    /\ (retirement.head = retirement.intent \/ Mutation = "retirement-reply-before-install")
    /\ state' = [state EXCEPT !.retirement.receipt = retirement.intent]

ConfirmRetirementFloor ==
    /\ retirement.receipt = retirement.intent /\ retirement.receipt > retirement.floor
    /\ state' = [state EXCEPT !.retirement.floor = retirement.receipt, !.retirement.intent = NoGeneration]

SelectRetirementCheckpoint ==
    /\ retirement.checkpoint < retirement.head
    /\ state' = [state EXCEPT !.retirement.checkpoint = retirement.head, !.ledger.version = @ + 1]

OpenRetirementReader(cut) ==
    /\ retirement.reader = NoGeneration /\ cut \in 0..retirement.head
    /\ (retirement.floor <= cut \/ Mutation = "retirement-ignore-admission-floor")
    /\ state' = [state EXCEPT !.retirement.reader = cut]

CloseRetirementReader ==
    /\ retirement.reader # NoGeneration
    /\ state' = [state EXCEPT !.retirement.reader = NoGeneration]

BeginRetirementIO ==
    /\ retirement.reader # NoGeneration /\ retirement.io = NoGeneration
    /\ state' = [state EXCEPT !.retirement.io = retirement.reader]

DrainRetirementIO ==
    /\ retirement.io # NoGeneration
    /\ state' = [state EXCEPT !.retirement.io = NoGeneration]

OpenRetirementRecovery ==
    /\ retirement.recovery = NoGeneration
    /\ state' = [state EXCEPT !.retirement.recovery = retirement.checkpoint]

CloseRetirementRecovery ==
    /\ retirement.recovery # NoGeneration
    /\ state' = [state EXCEPT !.retirement.recovery = NoGeneration]

PublishRetirementFork ==
    /\ retirement.fork = NoGeneration /\ retirement.reader # NoGeneration
    /\ state' = [state EXCEPT !.retirement.fork = retirement.reader]

ReleaseRetirementFork ==
    /\ retirement.fork # NoGeneration
    /\ state' = [state EXCEPT !.retirement.fork = NoGeneration]

CrashRetirement ==
    state' = [state EXCEPT !.retirement.reader = NoGeneration, !.retirement.io = NoGeneration,
        !.retirement.recovery = NoGeneration, !.retirement.intent =
        IF Mutation = "retirement-forget-intent" \/
            (Mutation = "retirement-forget-installed-intent" /\ retirement.head = retirement.intent)
        THEN NoGeneration ELSE @]

ResidenceRetirementNext ==
    \/ StageCatalogRetirement \/ InstallRetirementCatalog \/ AcknowledgeRetirement \/ ConfirmRetirementFloor
    \/ SelectRetirementCheckpoint \/ CloseRetirementReader \/ BeginRetirementIO \/ DrainRetirementIO
    \/ OpenRetirementRecovery \/ CloseRetirementRecovery \/ PublishRetirementFork \/ ReleaseRetirementFork
    \/ CrashRetirement
    \/ \E cut \in 0..2 : OpenRetirementReader(cut)
    \/ \E name \in RetirementObjects : Collect(name) \/ Delete(name) \/ Settle(name)

QueuePublicationRetirement ==
    /\ ~publicationRetirement.queued
    /\ state' = [state EXCEPT !.publicationRetirement.queued = TRUE]

InstallPublicationRetirement ==
    /\ publicationRetirement.queued /\ publicationRetirement.installed = 0
    /\ state' = [state EXCEPT !.publicationRetirement.installed = 1]

CertifyPublicationRetirement ==
    /\ publicationRetirement.queued /\ ~publicationRetirement.certified
    /\ publicationRetirement.installed >= 1 \/ Mutation = "retirement-publication-premature"
    /\ state' = [state EXCEPT !.publicationRetirement.certified = TRUE,
        !.publicationRetirement.floor = IF Mutation = "retirement-publication-missing-floor" THEN @ ELSE 1]

OpenPublicationReader(cut) ==
    /\ publicationRetirement.reader = -2
    /\ cut >= publicationRetirement.floor \/ (cut = -1 /\ publicationRetirement.floor = 0)
    /\ state' = [state EXCEPT !.publicationRetirement.reader = cut]

ReleasePublicationReader ==
    /\ publicationRetirement.reader # -2
    /\ state' = [state EXCEPT !.publicationRetirement.reader = -2]

ReusePublishedKey ==
    /\ publicationRetirement.installed = 1 /\ OriginalPublication \in ledger.granted \ present
    /\ state' = [state EXCEPT !.publicationRetirement.installed = 2, !.present = @ \cup {ReplacementPublication}]

RepeatPublicationDeletion ==
    /\ OriginalPublication \in ledger.granted \ present /\ ReplacementPublication \in present
    /\ state' = [state EXCEPT !.present = IF Mutation = "retirement-publication-delete-by-key"
        THEN @ \ {ReplacementPublication} ELSE @]

PublicationRetirementNext ==
    \/ QueuePublicationRetirement \/ InstallPublicationRetirement \/ CertifyPublicationRetirement
    \/ ReleasePublicationReader \/ ReusePublishedKey \/ RepeatPublicationDeletion
    \/ \E cut \in -1..publicationRetirement.installed : OpenPublicationReader(cut)
    \/ Collect(OriginalPublication) \/ Delete(OriginalPublication) \/ Settle(OriginalPublication)

PublishRepairGeneration ==
    /\ repairAnchor.head < 2
    /\ state' = [state EXCEPT !.present = @ \cup RepairAnchorFiles[repairAnchor.head + 1], !.repairAnchor.head = @ + 1]

StageRepairAnchor(cut) ==
    /\ cut = repairAnchor.head \/ (Mutation = "repair-stale-anchor" /\ cut < repairAnchor.head)
    /\ cut # repairAnchor.visible
    /\ state' = [state EXCEPT !.repairAnchor.visible = cut,
        !.repairAnchor.advanced = (@ \/ repairAnchor.visible # NoRepairAnchor)]

ConfirmRepairAnchor ==
    /\ repairAnchor.visible # NoRepairAnchor /\ repairAnchor.acknowledged # repairAnchor.visible
    /\ state' = [state EXCEPT !.repairAnchor.acknowledged = repairAnchor.visible,
        !.repairAnchor.durable = repairAnchor.visible]

SelectRepairDeletion(file) ==
    /\ repairAnchor.selected = NoRepairSelection /\ file \notin ledger.granted
    /\ RepairFileCut(file) < repairAnchor.head
    /\ state' = [state EXCEPT !.repairAnchor.selected = file]

RestartRepair ==
    /\ ~repairAnchor.crashed
    /\ LET durable == IF Mutation = "repair-forget-anchor" THEN NoRepairAnchor ELSE repairAnchor.durable
       IN state' = [state EXCEPT !.repairAnchor.crashed = TRUE, !.repairAnchor.selected = NoRepairSelection,
            !.repairAnchor.durable = durable, !.repairAnchor.visible = durable,
            !.repairAnchor.restartGrants = ledger.granted \cap present]

RepairAnchorNext ==
    \/ PublishRepairGeneration \/ ConfirmRepairAnchor \/ RestartRepair
    \/ \E cut \in 0..2 : StageRepairAnchor(cut)
    \/ \E file \in present : SelectRepairDeletion(file)
    \/ \E file \in RepairFiles : Collect(file) \/ Delete(file) \/ Settle(file)

SubmitExactVersionRemoval(request) ==
    /\ ~exactRetry.settled /\ request \in {1, 2} \ exactRetry.issued
    /\ (0 \notin exactRetry.versions \/ exactRetry.published # {} \/ Mutation = "exact-retry-skips-current-version")
    /\ state' = [state EXCEPT !.exactRetry.issued = @ \cup {request}, !.exactRetry.pending = @ \cup {request}]

PublishExactVersionReplacement(version) ==
    /\ version \in {2, 3} \ exactRetry.published
    /\ state' = [state EXCEPT !.exactRetry.versions = @ \cup {version}, !.exactRetry.published = @ \cup {version}]

AcknowledgeExactVersionRemoval ==
    /\ exactRetry.pending # {} /\ ~exactRetry.acknowledged
    /\ state' = [state EXCEPT !.exactRetry.acknowledged = TRUE]

ApplyExactVersionRemoval(request) ==
    /\ request \in exactRetry.pending
    /\ state' = [state EXCEPT !.exactRetry.pending = @ \ {request},
        !.exactRetry.versions = IF Mutation = "exact-retry-removes-path" THEN {} ELSE @ \ {1},
        !.exactRetry.completedAfterSettlement = (@ \/ (exactRetry.settled /\ 2 \in exactRetry.versions))]

ObserveExactVersionAbsence ==
    /\ exactRetry.issued # {} /\ ~exactRetry.observedAbsent
    /\ (1 \notin exactRetry.versions \/ Mutation = "exact-retry-trusts-partial-inventory")
    /\ state' = [state EXCEPT !.exactRetry.observedAbsent = TRUE]

SettleExactVersionRemoval ==
    /\ ~exactRetry.settled
    /\ (exactRetry.observedAbsent \/ (exactRetry.acknowledged /\ Mutation = "exact-retry-trusts-reply"))
    /\ state' = [state EXCEPT !.exactRetry.settled = TRUE]

ExactRetryNext ==
    \/ \E request \in {1, 2} : SubmitExactVersionRemoval(request) \/ ApplyExactVersionRemoval(request)
    \/ \E version \in {2, 3} : PublishExactVersionReplacement(version)
    \/ AcknowledgeExactVersionRemoval \/ ObserveExactVersionAbsence \/ SettleExactVersionRemoval

InstallLocalPackReplacement ==
    /\ localPack.source = "original"
    /\ state' = [state EXCEPT !.localPack.source = "exact-replay"]

RestorePrimaryOnly ==
    /\ Mutation = "local-pack-restores-primary-only"
    /\ localPack.source = "exact-replay"
    /\ state' = [state EXCEPT !.localPack.source = "primary-only"]

AdmitLocalPackReader ==
    /\ localPack.reader \in {"idle", "drained"}
    /\ state' = [state EXCEPT !.localPack = [localPack EXCEPT !.reader = localPack.source,
        !.openedAfterErasure = (@ \/ "replay-pack" \notin present)]]

DrainLocalPackReader ==
    /\ localPack.reader \in {"original", "exact-replay", "primary-only"}
    /\ state' = [state EXCEPT !.localPack.reader = "drained"]

PublishLocalPackDescendant ==
    /\ localPack.source = "original"
    /\ localPack.descendant \in {"idle", "ended"} /\ localPack.copy # "active"
    /\ "replay-pack" \in present \ ledger.granted
    /\ state' = [state EXCEPT !.localPack.descendant = "live"]

DrainLocalPackDescendant ==
    /\ localPack.descendant = "live" /\ localPack.copy # "active"
    /\ state' = [state EXCEPT !.localPack.descendant = "ended"]

BeginLocalPackCopy ==
    /\ localPack.copy \in {"idle", "drained"}
    /\ "replay-pack" \in present \ ledger.granted
    /\ state' = [state EXCEPT !.localPack.copy = "active"]

DrainLocalPackCopy ==
    /\ localPack.copy = "active"
    /\ state' = [state EXCEPT !.localPack.copy = "drained"]

CertifyLocalPackPrefix ==
    /\ ~localPack.covered
    /\ state' = [state EXCEPT !.localPack.covered = TRUE]

LocalPackNext ==
    \/ InstallLocalPackReplacement \/ RestorePrimaryOnly \/ AdmitLocalPackReader \/ DrainLocalPackReader
    \/ PublishLocalPackDescendant \/ DrainLocalPackDescendant \/ BeginLocalPackCopy \/ DrainLocalPackCopy
    \/ CertifyLocalPackPrefix \/ Collect("replay-pack") \/ Delete("replay-pack") \/ Settle("replay-pack")

TerminalPackAdmitReader ==
    /\ ~terminalPack.reader /\ terminalPack.object \in {"original", "replacement"}
    /\ terminalPack.phase = "open" \/ Mutation = "ignore_read_fence"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.reader = TRUE]]

TerminalPackDrainReader == terminalPack.reader /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.reader = FALSE]]

TerminalPackPrepareCopy ==
    /\ terminalPack.phase = "open" /\ ~terminalPack.copying /\ terminalPack.object = "original"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.copying = TRUE]]

TerminalPackFinishCopy == terminalPack.copying /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.copying = FALSE]]

TerminalPackCertifyPrefix ==
    /\ terminalPack.journal = "required" /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.journal = "covered"]]

TerminalPackVerify ==
    /\ terminalPack.phase = "open" /\ terminalPack.proof = "none"
    /\ terminalPack.capture = "first" /\ terminalPack.firstRetained /\ terminalPack.object = "original"
    /\ \E proof \in {"exact", "mismatched-member", "missing-member"}:
        state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.proof = proof]]

TerminalPackAuthorize ==
    /\ terminalPack.phase = "open" /\ terminalPack.capture = "first" /\ terminalPack.firstRetained
    /\ ~terminalPack.reader /\ ~terminalPack.copying
    /\ terminalPack.journal = "covered" \/ Mutation = "ignore_prefix"
    /\ terminalPack.proof = "exact"
        \/ (Mutation = "unconditioned_member" /\ terminalPack.proof = "mismatched-member")
        \/ (Mutation = "ignore_member" /\ terminalPack.proof = "missing-member")
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.phase = "authorized", !.pin = TRUE]]

TerminalPackSelectNewCapture ==
    /\ terminalPack.capture = "first"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.capture = "second"]]

TerminalPackDisposeFirst ==
    /\ terminalPack.capture = "second" /\ terminalPack.firstRetained
    /\ ~terminalPack.pin \/ Mutation = "release_archive"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.firstRetained = FALSE]]

TerminalPackPublishReplacement ==
    /\ terminalPack.object = "original"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.object = "replacement"]]

TerminalPackAdmitWriter ==
    /\ terminalPack.phase = "open" /\ ~terminalPack.writer
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.writer = TRUE]]

TerminalPackApplyWriter ==
    /\ terminalPack.writer
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.writer = FALSE,
              !.object = IF terminalPack.object = "gone" \/ (terminalPack.object = "tombstone" /\ Mutation = "overwrite_tombstone")
                            THEN "original" ELSE terminalPack.object]]

TerminalPackSubmit ==
    /\ terminalPack.phase = "authorized" /\ terminalPack.upload < 2
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.upload = @ + 1]]

TerminalPackApplyTombstone ==
    /\ terminalPack.upload > 0
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.upload = @ - 1,
              !.object = IF terminalPack.object = "original" \/ Mutation = "unconditional_tombstone"
                            THEN "tombstone" ELSE terminalPack.object]]

TerminalPackLosePublication ==
    /\ terminalPack.object = "original"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.object = "gone"]]

TerminalPackObserveSettlement ==
    /\ terminalPack.phase = "authorized" /\ ~terminalPack.witnessed
    /\ terminalPack.object = "tombstone" \/ (Mutation = "absence_is_receipt" /\ terminalPack.object = "gone")
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.witnessed = TRUE]]

TerminalPackSettle ==
    /\ terminalPack.phase = "authorized" /\ terminalPack.witnessed
    /\ terminalPack.upload = 0 \/ Mutation = "forget_upload"
    /\ state' = [state EXCEPT !.terminalPack = [terminalPack EXCEPT !.phase = "settled", !.pin = FALSE]]

TerminalPackNext == TerminalPackAdmitReader \/ TerminalPackDrainReader \/ TerminalPackPrepareCopy \/ TerminalPackFinishCopy \/ TerminalPackCertifyPrefix
    \/ TerminalPackVerify \/ TerminalPackAuthorize \/ TerminalPackSelectNewCapture \/ TerminalPackDisposeFirst \/ TerminalPackPublishReplacement
    \/ TerminalPackAdmitWriter \/ TerminalPackApplyWriter \/ TerminalPackSubmit \/ TerminalPackApplyTombstone \/ TerminalPackLosePublication
    \/ TerminalPackObserveSettlement \/ TerminalPackSettle

InstallHostedArchive ==
    /\ hostedPack.archive = "none"
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT !.archive = "a", !.retained = {"a"}],
                         !.present = @ \cup {"a"}]

AdvanceHostedArchive ==
    /\ hostedPack.archive = "a"
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT !.archive = "b", !.retained = @ \cup {"b"}],
                         !.present = @ \cup {"b"}]

ReleaseHostedArchive(a) ==
    /\ a \in hostedPack.retained
    /\ a # hostedPack.archive /\ a # hostedPack.reader
    /\ (a # hostedPack.pinned \/ Mutation = "release_pinned_archive")
    /\ state' = [state EXCEPT !.hostedPack.retained = @ \ {a}]

AdmitHostedReader ==
    /\ hostedPack.reader = "closed"
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT
        !.reader = IF hostedPack.archive = "none" THEN "original" ELSE hostedPack.archive,
        !.reopened = (@ \/ ~HostedSourcePresent)]]

AdmitHostedRawRead ==
    /\ hostedPack.reader = "closed" /\ HostedSourcePresent
    /\ (hostedPack.phase \in {"open", "reserved"} \/ Mutation = "ignore_read_fence")
    /\ state' = [state EXCEPT !.hostedPack.reader = "original"]

DrainHostedReader ==
    /\ hostedPack.reader # "closed"
    /\ state' = [state EXCEPT !.hostedPack.reader = "closed"]

PrepareHostedFork ==
    /\ hostedPack.phase = "open" /\ HostedSourcePresent /\ ~hostedPack.preparation
    /\ state' = [state EXCEPT !.hostedPack.preparation = TRUE]

PublishHostedFork ==
    /\ hostedPack.phase = "open" /\ hostedPack.preparation
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT !.preparation = FALSE, !.descendant = TRUE]]

WithdrawHostedFork ==
    /\ hostedPack.phase = "open" /\ hostedPack.descendant
    /\ state' = [state EXCEPT !.hostedPack.descendant = FALSE]

CertifyHostedPrefix ==
    /\ hostedPack.journal = "required"
    /\ state' = [state EXCEPT !.hostedPack.journal = "covered"]

ReserveHostedPack ==
    /\ hostedPack.phase = "open" /\ HostedSourcePresent /\ ~hostedPack.preparation
    /\ state' = [state EXCEPT !.hostedPack.phase = "reserved"]

ObserveHostedPack(proof) ==
    /\ hostedPack.phase = "reserved"
    /\ hostedPack.archive \in hostedPack.retained /\ hostedPack.proof = "none"
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT !.proof = proof, !.pinned = hostedPack.archive]]

FenceHostedOwner ==
    /\ hostedPack.phase = "reserved" /\ hostedPack.archive = hostedPack.pinned
    /\ hostedPack.reader = "closed" /\ ~hostedPack.descendant
    /\ \/ hostedPack.proof = "exact"
       \/ hostedPack.proof = "foreign-version" /\ Mutation = "skip_version_match"
       \/ hostedPack.proof = "missing-member" /\ Mutation = "skip_member"
    /\ (hostedPack.journal = "covered" \/ Mutation = "skip_prefix")
    /\ state' = [state EXCEPT !.hostedPack.phase = "fenced"]

GrantHostedRemoval ==
    /\ hostedPack.phase = "fenced"
    /\ HostedSource \in Candidates
    /\ state' = [state EXCEPT !.hostedPack.phase = "authorized",
                         !.ledger = [ledger EXCEPT !.granted = @ \cup {HostedSource}, !.version = @ + 1],
                         !.grantEpoch = ledger.epoch, !.grantUnder = ledger.epoch]

AbandonHostedPlan ==
    /\ \/ hostedPack.phase \in {"reserved", "fenced"}
       \/ hostedPack.phase = "authorized" /\ Mutation = "abandon_authorized"
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT !.phase = "open", !.proof = "none", !.pinned = "none"]]

SubmitHostedRemoval ==
    /\ hostedPack.phase = "authorized"
    /\ hostedPack.pending < 2
    /\ state' = [state EXCEPT !.hostedPack.pending = @ + 1]

PublishHostedReplacement ==
    /\ HostedReplacement \notin present
    /\ state' = [state EXCEPT !.present = @ \cup {HostedReplacement}]

ApplyHostedRemoval ==
    /\ hostedPack.pending > 0
    /\ state' = [state EXCEPT !.hostedPack.pending = @ - 1,
        !.present = @ \ ({HostedSource} \cup
            (IF Mutation = "erase_successor" THEN {HostedSuccessor} ELSE {}) \cup
            (IF Mutation = "erase_current" THEN {HostedReplacement} ELSE {}))]

SettleHostedRemoval ==
    /\ hostedPack.phase = "authorized"
    /\ (~HostedSourcePresent \/ Mutation = "settle_before_absence")
    /\ state' = [state EXCEPT !.hostedPack = [hostedPack EXCEPT !.phase = "settled", !.pinned = "none"],
                         !.ledger = [ledger EXCEPT !.dead = @ \cup {HostedSource}, !.version = @ + 1]]

HostedPackNext ==
    \/ InstallHostedArchive \/ AdvanceHostedArchive \/ AdmitHostedReader \/ AdmitHostedRawRead \/ DrainHostedReader
    \/ PrepareHostedFork \/ PublishHostedFork \/ WithdrawHostedFork \/ CertifyHostedPrefix \/ ReserveHostedPack
    \/ FenceHostedOwner \/ GrantHostedRemoval \/ AbandonHostedPlan \/ SubmitHostedRemoval \/ PublishHostedReplacement
    \/ ApplyHostedRemoval \/ SettleHostedRemoval
    \/ \E a \in HostedArchives : ReleaseHostedArchive(a)
    \/ \E proof \in {"exact", "foreign-version", "missing-member"} : ObserveHostedPack(proof)

Next == CASE Profile = "cache" -> CacheNext
          [] AuthorityComposition -> AuthorityCompositionNext
          [] RetryProfile -> RetryNext
          [] MetadataProfile -> MetadataNext
          [] CatalogFloorProfile -> CatalogFloorNext
          [] Profile = "dependencies" -> DependencyNext
          [] PrefixProfile -> PrefixNext
          [] Profile = "receipt-clock" -> ClockNext
          [] TransportProfile -> TransportNext
          [] OrderedProfile -> OrderedNext
          [] Profile = "replica-reader" -> ReplicaReaderNext
          [] Profile = "replica-archive" -> ReplicaArchiveNext
          [] ReferenceProfile -> ReferenceManifestNext
          [] SharedProfile -> SharedReferenceNext
          [] OffloadedProfile -> OffloadedNext
          [] RecoveryProfile -> RecoveryCollectionNext
          [] HandoffProfile -> HandoffNext
          [] PhysicalOwnersProfile -> PhysicalOwnersNext
          [] ReplayCopyProfile -> ReplayCopyNext
          [] ResetProfile -> ResetNext
          [] ReleaseReceiptProfile -> RetainedReleaseNext
          [] FragmentProfile -> FragmentNext
          [] UnversionedProfile -> UnversionedNext
          [] CopyEvidenceProfile -> CopyEvidenceNext
          [] ReaderSweepProfile -> ReaderSweepNext
          [] RetirementProfile -> ResidenceRetirementNext
          [] PublicationRetirementProfile -> PublicationRetirementNext
          [] RepairAnchorProfile -> RepairAnchorNext
          [] ExactRetryProfile -> ExactRetryNext
          [] LocalPackProfile -> LocalPackNext
          [] TerminalPackProfile -> TerminalPackNext
          [] HostedPackProfile -> HostedPackNext
          [] OTHER -> NextAt(1)

Fair ==
    /\ (~MetadataProfile /\ ~PhysicalOwnersProfile /\ ~LocalPackProfile => WF_Vars(EndSession))
    /\ \A x \in Names : WF_Vars(Collect(x)) /\ WF_Vars(Delete(x)) /\ WF_Vars(Settle(x))

Spec ==
    /\ Init /\ [][Next]_Vars
    /\ (RetryProfile => RetryFair)
    /\ (HandoffProfile => HandoffFair)
    /\ (OffloadedProfile => OffloadedFair)
    /\ (Profile \notin {"cache", "dependencies", "certified-prefix", "receipt-clock", "erasure-transport",
                            "ordered-reader", "retry", "catalog-floor", "authority-composition", "replica-reader", "replica-archive", "reference-manifest",
                            "shared-reference-revision", "offloaded-replica", "checkpoint-replay-copy", "reset-retirement", "retained-release-receipt",
                            "fragment-residence", "unversioned-retirement", "checkpoint-copy-evidence", "reader-sweep-floor", "reader-sweep-exact",
                            "residence-retirement", "retirement-publication", "repair-anchor-retention", "exact-retirement-retry", "terminal-replay-pack", "hosted-replay-pack"} => Fair)

PublicationCertificateFollowsInstall == publicationRetirement.certified => publicationRetirement.installed >= 1
PublicationCurrentCatalogReadable == PublicationHeadNames \subseteq present
PublicationAdmittedReaderReadable == PublicationReaderNames \subseteq present
NeverCollectsAndReuses == publicationRetirement.installed # 2
RepairHeadReadable == RepairAnchorFiles[repairAnchor.head] \subseteq present
RepairSuffixReadable == (RepairRequired(repairAnchor.visible) \cup RepairRequired(repairAnchor.durable)) \subseteq present
RepairDurableAnchor == repairAnchor.acknowledged = NoRepairAnchor \/
    (repairAnchor.durable # NoRepairAnchor /\ repairAnchor.acknowledged <= repairAnchor.durable)
NeverDeletesRepairAfterRestart ==
    [][~(\E file \in repairAnchor.restartGrants \cap present : file \notin state'.present)]_Vars
NeverReclaimsAfterAdvance == ~(repairAnchor.durable = 2 /\ repairAnchor.advanced /\ repairAnchor.crashed
    /\ "repair-offload-0" \notin present /\ RepairSuffixReadable)

TypeOK ==
    /\ term \in 1..2
    /\ head \in 0..1
    /\ ledger.epoch \in 1..term
    /\ ledger.version \in Nat
    /\ ledger.reader \in BOOLEAN
    /\ ledger.recovery \subseteq 0..head
    /\ ledger.producer \in BOOLEAN
    /\ ledger.floor \in 0..1
    /\ ledger.granted \subseteq Names
    /\ ledger.dead \subseteq ledger.granted
    /\ hold \in {"none", "live", "ended"}
    /\ reader \in {"none", "open", "closed"}
    /\ secondReader \in {"none", "open", "closed"}
    /\ secondIO \in {"idle", "active", "drained"}
    /\ io \in {"idle", "active", "drained"}
    /\ fork \in {"none", "live", "ended"}
    /\ installedAtAppend \in BOOLEAN
    /\ present \subseteq Names
    /\ latePut \in BOOLEAN
    /\ attempt.epoch \in 0..term
    /\ attempt.version \in 0..ledger.version
    /\ attempt.candidates \subseteq Names
    /\ grantEpoch \in 0..term
    /\ grantUnder \in 0..term
    /\ orphanGrantEpoch \in 0..term
    /\ owners.phase \in {"idle", "acquiring", "reading", "durable", "published", "closing", "cancelled"}
    /\ owners.held \subseteq PhysicalOwners
    /\ owners.reading \in BOOLEAN
    /\ owners.accepted \in BOOLEAN
    /\ owners.partialRefusal \in BOOLEAN
    /\ replayCopy.table \in 1..2
    /\ replayCopy.hasArtefact \in BOOLEAN
    /\ replayCopy.planned \in 0..2
    /\ replayCopy.copiedTable \in 0..2
    /\ replayCopy.copiedFiles \subseteq ReplayFiles
    /\ replayCopy.published \in BOOLEAN
    /\ readerSweep.current \in ReaderSweepCuts
    /\ readerSweep.readers \in [ReaderSweepReaders -> [catalog : ReaderSweepCuts \cup {ReaderSweepIdle},
                                                   open : BOOLEAN, reading : BOOLEAN]]
    /\ readerSweep.released \subseteq ReaderSweepNames
    /\ (ReaderSweepProfile => ledger.granted \cap present \subseteq readerSweep.released)
    /\ readerSweep.plan \in [head : ReaderSweepCuts \cup {ReaderSweepIdle}, floor : ReaderSweepCuts \cup {ReaderSweepIdle},
                             protected : SUBSET ReaderSweepNames]
    /\ localPack.source \in {"original", "exact-replay", "primary-only"}
    /\ localPack.reader \in {"idle", "original", "exact-replay", "primary-only", "drained"}
    /\ localPack.copy \in {"idle", "active", "drained"}
    /\ localPack.descendant \in {"idle", "live", "ended"}
    /\ localPack.covered \in BOOLEAN
    /\ localPack.openedAfterErasure \in BOOLEAN
    /\ terminalPack.object \in {"original", "replacement", "tombstone", "gone"}
    /\ terminalPack.proof \in {"none", "exact", "mismatched-member", "missing-member"}
    /\ terminalPack.phase \in {"open", "authorized", "settled"}
    /\ terminalPack.capture \in {"first", "second"}
    /\ terminalPack.journal \in {"required", "covered"}
    /\ terminalPack.firstRetained \in BOOLEAN
    /\ terminalPack.pin \in BOOLEAN
    /\ terminalPack.reader \in BOOLEAN
    /\ terminalPack.copying \in BOOLEAN
    /\ terminalPack.upload \in 0..2
    /\ terminalPack.writer \in BOOLEAN
    /\ terminalPack.witnessed \in BOOLEAN
    /\ hostedPack.proof \in {"none", "exact", "foreign-version", "missing-member"}
    /\ hostedPack.archive \in HostedArchives \cup {"none"}
    /\ hostedPack.retained \subseteq HostedArchives
    /\ hostedPack.journal \in {"required", "covered"}
    /\ hostedPack.reader \in HostedArchives \cup {"closed", "original"}
    /\ hostedPack.preparation \in BOOLEAN
    /\ hostedPack.descendant \in BOOLEAN
    /\ hostedPack.phase \in {"open", "reserved", "fenced", "authorized", "settled"}
    /\ hostedPack.pinned \in HostedArchives \cup {"none"}
    /\ hostedPack.pending \in 0..2
    /\ hostedPack.reopened \in BOOLEAN
    /\ catalogFloor.head \in CatalogCuts
    /\ catalogFloor.receipt \in 0..catalogFloor.head
    /\ catalogFloor.floor \in 0..catalogFloor.head
    /\ catalogFloor.readPhase \in {"idle", "prepared", "held"}
    /\ catalogFloor.cut \in (0..catalogFloor.head) \cup {OpaqueView}
    /\ catalogFloor.readRevision \in 0..ledger.version
    /\ catalogFloor.proposedFloor \in CatalogCuts \cup {OpaqueView}
    /\ catalogFloor.floorRevision \in 0..ledger.version
    /\ catalogFloor.floorEpoch \in 0..term
    /\ metadata.published \in 1..3
    /\ metadata.held \in [MetadataReaders -> MetadataIdle..3]
    /\ metadata.republished \in BOOLEAN
    /\ catalog.received \in 0..1
    /\ catalog.transactionHead \in 0..1
    /\ catalog.floor \in 0..head
    /\ catalog.capture \in 0..head
    /\ catalog.stamp \in 0..1
    /\ catalog.readState \in {"idle", "captured", "admitted", "refused", "finished"}
    /\ state.residence \in {"live", "disposing", "settled"}
    /\ state.forkPreparation \in {"none", "selected", "verified", "used", "cancelled"}
    /\ ForkCut \in 0..head
    /\ state.forkInventoryComplete \in BOOLEAN
    /\ state.forkRetargeted \in BOOLEAN
    /\ state.forkCopy \subseteq Names
    /\ state.stalePublication \in BOOLEAN
    /\ state.bodyIO \in {"idle", "active", "drained"}
    /\ state.activeRecovery \in 0..2
    /\ state.finishedRecovery \in BOOLEAN
    /\ state.cutFloor \in 0..head
    /\ state.currentQuery \in {"none", "open", "closed"}
    /\ retryScan \in BOOLEAN
    /\ state.currentIO \in {"idle", "active", "drained"}
    /\ cache.generation \in 0..1
    /\ cache.canonical \in {"none", "old", "fresh"}
    /\ cache.oldEntry \in {"none", "canonical", "private"}
    /\ cache.loading \in BOOLEAN
    /\ cache.freshLease \in BOOLEAN
    /\ body.holds \subseteq ReplicaPositions
    /\ body.coverage \in {{}, ReplicaPositions}
    /\ body.inherited \subseteq body.coverage
    /\ body.released \subseteq body.coverage
    /\ body.read \in BOOLEAN
    /\ body.upload \in BOOLEAN
    /\ body.historicalJournal \in BOOLEAN
    /\ body.certified \in BOOLEAN
    /\ body.publications \subseteq {1, 2}
    /\ body.phase \in {"unseen", "candidate", "granted", "key-withdrawn", "removed", "settled"}
    /\ repair \in {"empty", "enrolled", "verified", "replayed", "unverified"}
    /\ state.namingEpoch \in 0..head
    /\ prefix.certified \in BOOLEAN
    /\ prefix.publications \subseteq {1, 2, 3}
    /\ prefix.acknowledged \in BOOLEAN
    /\ prefix.activationFloor \in 0..head
    /\ prefix.indexEpoch \in 0..term
    /\ prefix.indexThrough \in 0..head
    /\ prefix.captureEpoch \in 0..term
    /\ prefix.captureIndex \in 0..term
    /\ prefix.captureCut \in 0..head
    /\ prefix.readHeld \in BOOLEAN
    /\ prefix.closureAcknowledged \in BOOLEAN
    /\ prefix.fence \in BOOLEAN
    /\ clock.chosen \in 0..3
    /\ clock.observed \in {0, 2}
    /\ clock.high \in 0..3
    /\ clock.regressed \in BOOLEAN
    /\ clock.mode \in {"unset", "ordinary", "external"}
    /\ clock.requested \in {0, 1, 3}
    /\ clock.decision \in {"unset", "accepted", "refused"}
    /\ clock.retained \in BOOLEAN
    /\ clock.redemption \in {"unset", "accepted", "refused", "expired", "conflict"}
    /\ clock.body \in {"unset", "original", "other"}
    /\ clock.expired \in BOOLEAN
    /\ state.erasure \in {"open", "prepared", "armed", "revoked"}
    /\ state.cacheOutcome \in {"unset", "erased-under-view", "page"}
    /\ transport.phase \in {"unset", "admitted", "writing", "delivered", "refused"}
    /\ transport.now \in 0..1
    /\ transport.deadline \in 0..1
    /\ transport.writes \subseteq 0..transport.now
    /\ ordered.origin \in BOOLEAN
    /\ ordered.witness \subseteq {OriginalReceipt}
    /\ ordered.enrolled \in BOOLEAN
    /\ ordered.hold \in BOOLEAN
    /\ ordered.lease \in BOOLEAN
    /\ ordered.applied \in BOOLEAN
    /\ ordered.released \in BOOLEAN
    /\ ordered.releasedAfterClosure \in BOOLEAN
    /\ ordered.everHeld \in BOOLEAN
    /\ ordered.evidence \subseteq {OriginalReceipt, SubstitutedReceipt}
    /\ ordered.now \in 0..2
    /\ replica.authorized \in ReplicaOffsets
    /\ replica.physical \in 0..replica.authorized
    /\ archive.pin \in {"none", "journal", "archive", "closed"}
    /\ archive.copying \in BOOLEAN
    /\ archive.verified \in BOOLEAN
    /\ retirement.head \in 0..2
    /\ retirement.intent \in 0..NoGeneration
    /\ retirement.accepted \in 0..2
    /\ retirement.receipt \in 0..2
    /\ retirement.floor \in 0..retirement.receipt
    /\ retirement.checkpoint \in 0..retirement.head
    /\ {retirement.reader, retirement.io, retirement.recovery, retirement.fork} \subseteq (0..retirement.head) \cup {NoGeneration}
    /\ reference.head \in 0..3
    /\ reference.current \subseteq ReferenceNames
    /\ reference.withdrawn \subseteq ReferenceNames
    /\ reference.writer \in {"idle", "prepared", "submitted", "confirmed"}
    /\ reference.plannedAt \in 0..reference.head
    /\ reference.planned \subseteq ReferenceNames
    /\ reference.backfilled \in (0..reference.head) \cup {NoSequence}
    /\ reference.listed \in (0..reference.head) \cup {NoSequence}
    /\ sharedReferences.referrers \subseteq {1, 2}
    /\ sharedReferences.revision \in 0..2
    /\ sharedReferences.startRevision \in 0..sharedReferences.revision
    /\ sharedReferences.inventory \subseteq {1, 2}
    /\ state.recoveredAfterCollection \in BOOLEAN
    /\ state.recoveryImages \subseteq 0..head
    /\ handoff.cover \subseteq Names
    /\ handoff.phase \in {"idle", "copying", "closing", "published", "cancelled"}
    /\ handoff.selected \in 0..2
    /\ handoff.hold \in 0..2
    /\ handoff.reading \in BOOLEAN
    /\ handoff.copied \in BOOLEAN
    /\ handoff.durable \in BOOLEAN
    /\ handoff.cancelledWithRead \in BOOLEAN
    /\ handoff.orphanRemovedDuringRead \in BOOLEAN

NoGrantInReach == ledger.granted \cap ActualReach = {}
LiveObjectsPresent == ActualReach \subseteq present
RetainsAdmittedIO == io = "active" => Needs(0) \subseteq present
FreshLeaseReachable == cache.freshLease => cache.canonical = "fresh"
RetainsWhileHeld == IF hold = "live" THEN "old" \in (present \ ledger.granted) ELSE TRUE
EventuallyReapsWhenDrained == (ledger.epoch = 2 /\ hold = "ended") ~> ("old" \in ledger.dead)
NeverReapsInSuccessor == ~(ledger.epoch = 2 /\ "old" \in ledger.dead)
ReaderDependenciesAvailable == ReaderNeeds \subseteq present
CurrentGenerationAvailable == Needs(head) \subseteq present
OldGenerationRetainedAfterDrain ==
    (reader = "closed" /\ io = "drained" /\ secondReader = "closed" /\ secondIO = "drained") =>
    "old" \in present
RecoveryKept ==
    IF Serving THEN ledger.recovery # {} /\ (\A c \in ledger.recovery : ledger.floor <= c)
    ELSE ledger.recovery = {}
AdvertisedRootsReadable == RecoveryInventoryNeeds \subseteq present
RecoveryReadSetAvailable == AdmittedRecoveryNeeds \subseteq present
RecoverySuffixAvailable == state.activeRecovery \in 0..1 => ledger.floor <= state.activeRecovery
UsableHead == head \in ledger.recovery /\ ledger.floor <= head
NoReplacementOpenAfterCollection == ~state.recoveredAfterCollection
NeverOpensAfterEarlierRecovery ==
    [][~(state.activeRecovery = 1 /\ state.finishedRecovery /\ state'.activeRecovery = 2
        /\ state'.recoveredAfterCollection)]_Vars
NeverCopiesAfterOrphanSettlement ==
    [][~(Profile = "handoff-residence" /\ handoff.phase = "idle" /\ state'.handoff.phase = "copying"
        /\ "orphan" \in ledger.dead)]_Vars
AdmissionIsBound == handoff.hold # 2 => handoff.hold = handoff.selected /\ handoff.selected <= head
ProviderRetainsClaim == (handoff.phase = "copying" \/ handoff.reading) =>
    handoff.hold = handoff.selected /\ handoff.hold # 2
SourceIsRetained == handoff.hold # 2 => Needs(handoff.hold) \subseteq present \ ledger.granted
CurrentIsRetained == Needs(head) \subseteq present \ ledger.granted
PublicationIsDurable == handoff.phase = "published" =>
    handoff.copied /\ handoff.durable /\ ~handoff.reading /\ handoff.hold = 2
CopyEventuallyFinishes == handoff.phase \in {"copying", "closing"} ~> handoff.phase \in {"published", "cancelled"}
HandoffPublicationEnabled == (handoff.phase = "copying" /\ handoff.durable) => ENABLED PublishHandoff
NeverPublishes == handoff.phase # "published"
NeverReclaimsWhileHeld == ~handoff.orphanRemovedDuringRead
NeverDrainsCancelledRead == ~(handoff.phase = "cancelled" /\ handoff.cancelledWithRead)
ForkReadable == fork # "live" \/ Needs(ForkCut) \subseteq (present \cup state.forkCopy)
ForkCopyMatches == state.forkCopy \subseteq Needs(ForkCut)
PublishedForkHasInventory == (Profile \in {"residence", "dependencies"} \/ LogicalFloorProfile) /\ fork = "live" =>
    state.forkInventoryComplete
ClosedAfterDrain == ~Serving =>
    /\ reader # "open" /\ state.currentQuery # "open" /\ io # "active" /\ state.bodyIO # "active"
    /\ ~TransportActive /\ ~prefix.readHeld /\ state.activeRecovery = 2 /\ state.currentIO # "active"
FloorKeepsHeldCatalogs == ~LogicalFloorProfile /\ state.cutFloor = 1 => ~OldCutHeld
NeverAdvancesFloorWithHeldReader ==
    [][~(LogicalFloorProfile /\ state.cutFloor = 0 /\ state'.cutFloor = 1 /\ OldReaderNeeds # {}
        /\ Needs(0) \subseteq state'.present)]_Vars
CertifiedIoRetained == AuthorityComposition /\ io = "active" => Needs(0) \subseteq Reach
RetainedCutsReadable == (ReaderNeeds \cup RecoveryNeeds) \subseteq present /\
    (Serving => Needs(head) \subseteq present)
ReplaySurvivesTrim ==
    /\ \A c \in ledger.recovery : ledger.floor <= c
    /\ state.activeRecovery # 2 => ledger.floor <= state.activeRecovery
ReceiptConfirmsAbsence == state.residence = "settled" => present = {} /\ ledger.dead = Names
PublicationRespectsClose == ~state.stalePublication
ClosedBodyDependencies ==
    IF UsesDetachedSteps("orphan")
    THEN /\ (body.holds \cap body.coverage) \subseteq body.inherited
         /\ body.holds \cap body.released = {}
    ELSE state.bodyIO = "active" => "orphan" \notin ledger.granted
BodyGrantExcludesRecovery ==
    IF UsesDetachedSteps("orphan")
    THEN "orphan" \in ledger.granted =>
        BodyPosition \in body.coverage /\ BodyPosition \notin body.holds /\ ~body.read /\ ~body.upload
    ELSE RecoveryNeedsBody => "orphan" \notin ledger.granted
NoReadAfterCheckpointTurnover ==
    [][(state.bodyIO = "idle" /\ state'.bodyIO = "active") =>
        (0 \in ledger.recovery \/ state.activeRecovery # 0)]_Vars
RepairUsedVerifiedInventory == repair # "unverified"
WithdrawnForkHasCopies == state.forkRetargeted => Needs(ForkCut) \subseteq state.forkCopy
NeverSettlesBodyAcrossHoldAndMissingJournal ==
    ~(body.phase = "settled" /\ 1 \in body.holds /\ ~body.historicalJournal /\ ledger.floor = 0)
NeverDisposesAfterTrimAndForkCopy ==
    ~(state.residence = "settled" /\ head = 1 /\ ledger.floor = 1
      /\ fork = "live" /\ ForkCut = 1 /\ state.forkCopy = Needs(ForkCut))
NeverReclaimsWhileCurrentQueryOpen == ~(Serving /\ state.currentQuery = "open" /\ "old" \notin present)
ReadsRequireEveryOwner == owners.reading => owners.held = PhysicalOwners
HeldVersionsAreRetained == owners.held \subseteq present \ ledger.granted
PublicationRequiresDurability == owners.phase = "published" => owners.accepted /\ ~owners.reading
NeverHasPartialAcquisition == owners.phase = "acquiring" => owners.held = {} \/ owners.held = PhysicalOwners
NeverCancelsAfterRefusal == ~(owners.phase = "cancelled" /\ owners.partialRefusal /\ "serving" \in ledger.granted)
NeverPublishesOwnerCopy == owners.phase # "published"
DiscoveryIsBound == replayCopy.planned # 0 => replayCopy.planned = 1
CopyIsBound == replayCopy.copiedTable # 0 => replayCopy.copiedTable = replayCopy.planned
PublicationIsComplete == replayCopy.published => replayCopy.copiedTable = 1 /\ ReplayFiles \subseteq replayCopy.copiedFiles
NeverPublishesAfterSourceLoss == ~(replayCopy.published /\ ~replayCopy.hasArtefact)

ResetRetirementSafe == (reset.receipt => reset.published) /\
    ("old" \notin present => reset.receipt /\ reset.floor /\ ~reset.reader)
NeverSettlesAfterRestart == ~(reset.restarted /\ "old" \in ledger.dead)
KeepsEvidence == release.phase = "queued" => release.marker
KeepsReaders == release.reader => release.marker
KeepsReplacement == "new" \in present
NeverResumesWithoutReceipt == ~(release.resumed /\ release.phase = "settled")
SameHistory == fragment.phase \in {"answered", "fallback"} => fragment.answer = FragmentOrigin
NoMatchingResponse == fragment.phase # "answered"
NoReceiverFallback == fragment.phase # "fallback" \/ fragment.captured \notin FragmentReplacements

DrainBeforeEffect == unversioned.fenced => ~unversioned.held
OneWayKey == unversioned.phase = "settled" => unversioned.object = "tombstone"
KeepsUnversionedReplacement == [][unversioned.object = "replacement" => unversioned'.object = "replacement"]_Vars
NoHiddenPayload == ~unversioned.hidden
AtomicReopen == unversioned.fenced = (unversioned.phase = "authorized")
NeverSettlesWithLateCreate == ~(unversioned.phase = "settled" /\ unversioned.lateCreate)
NeverSettlesWithLateRetirement == ~(unversioned.phase = "settled" /\ unversioned.pending > 0)

PlanMatchesBody == copyEvidence.copied # MissingCopyEvidence => copyEvidence.planned = copyEvidence.supplied
ReceiptNamesBody == copyEvidence.copied # MissingCopyEvidence => copyEvidence.copied = copyEvidence.supplied
AuthenticatedMetadata == copyEvidence.copied # MissingCopyEvidence => copyEvidence.copiedMetadata = 1
NeverPublishesInherited == ~(copyEvidence.published /\ copyEvidence.copied = 1)
NeverPublishesArchived == ~(copyEvidence.published /\ copyEvidence.copied = 4)
NeverPublishesUnversioned == ~(copyEvidence.published /\ copyEvidence.copied = 0)

ReaderReadable == \A cut \in CurrentSweepReaders : ReaderSweepNeeds(cut) \subseteq present
ServingReadable == ReaderSweepNeeds(readerSweep.current) \subseteq present
ReleasedWhileLatestReaderNeverObserved == ~("old" \notin present /\ "overlap" \notin present
    /\ \E id \in ReaderSweepReaders : readerSweep.readers[id].open /\ readerSweep.readers[id].catalog = 2)
LaterObjectRetainedWithEarlierReader == (readerSweep.current = 2 /\ 0 \in CurrentSweepReaders)
    => "later" \in present

SettlementRequiresExactAbsence == exactRetry.settled => 1 \notin exactRetry.versions
ReplacementSurvivesRemoval == exactRetry.published \subseteq exactRetry.versions
OlderDataStaysHidden == exactRetry.versions # {0}
NeverCompletesAfterSettlement == ~exactRetry.completedAfterSettlement

ServingCovered == "replay-pack" \notin present => localPack.source = "exact-replay" /\
    localPack.reader \in {"idle", "drained", "exact-replay"}
ReferencesCovered == "replay-pack" \notin present => localPack.descendant # "live" /\ localPack.copy # "active"
BoundaryCovered == "replay-pack" \notin present => localPack.covered
NeverOpensAfterErasure == ~localPack.openedAfterErasure
NeverReopensAfterDrainedLocalReader ==
    [][~(localPack.reader = "drained" /\ "replay-pack" \notin present
        /\ state'.localPack.reader = "exact-replay")]_Vars
CoveredBeforeEffect == terminalPack.object = "tombstone" =>
    terminalPack.proof = "exact" /\ terminalPack.journal = "covered" /\ ~terminalPack.reader /\ ~terminalPack.copying
ArchivePinned == terminalPack.pin => terminalPack.firstRetained
SettlementKeepsTombstone == terminalPack.phase = "settled" => terminalPack.object = "tombstone" /\ terminalPack.upload = 0
ReplacementPreserved == [][terminalPack.object = "replacement" => state'.terminalPack.object = "replacement"]_Vars
NeverSettles == terminalPack.phase # "settled"
CoveredPack == ~HostedSourcePresent => hostedPack.proof = "exact" /\
    hostedPack.archive \in hostedPack.retained /\ hostedPack.journal = "covered"
DependenciesIntact == ~HostedSourcePresent => ~hostedPack.descendant /\
    ~hostedPack.preparation /\ hostedPack.reader # "original"
CustodyRetained == hostedPack.pinned # "none" => hostedPack.pinned \in hostedPack.retained
AuthorizedUntilAbsent == hostedPack.pending > 0 /\ HostedSourcePresent => hostedPack.phase = "authorized"
SuccessorSurvives == HostedSuccessor \in present
PreserveHostedReplacement == HostedReplacement \in present => HostedReplacement \in present'
ReplacementSurvives == [][PreserveHostedReplacement]_Vars
NeverReopens == ~hostedPack.reopened

CatalogReadable == CatalogAdmitted => Needs(catalog.capture) \subseteq present
NoRefusedStale == catalog.readState # "refused"
NoNewReaderAfterDeletion == ~(CatalogAdmitted /\ catalog.capture = 1 /\ "old" \notin present)
CoveredByReceipt == catalogFloor.floor <= catalogFloor.receipt /\ catalogFloor.receipt <= catalogFloor.head
HeldViewAdmissible == catalogFloor.readPhase = "held" => CatalogReadAllowed(catalogFloor.cut, catalogFloor.floor)
FreshReadAfterFailoverWitness == ~(ledger.epoch = 2 /\ catalogFloor.floor = 2 /\
    catalogFloor.readPhase = "held" /\ catalogFloor.cut = 2)
PublishedMetadataPresent == CurrentAndFutureMetadata \subseteq present
AdmittedMetadataPresent == HeldMetadata \subseteq present
NeverCollectsSupersededMetadata == ~({MetadataNames[1], MetadataNames[2]} \cap present = {} /\
    \E r \in MetadataReaders : metadata.held[r] = 3)
EpochFencesGrants == grantEpoch = grantUnder
AppendAfterInstall == installedAtAppend

CoveredIntent == retirement.accepted <= retirement.floor \/ retirement.intent = retirement.accepted
ReceiptCoversInstalled == retirement.receipt <= retirement.head
HeadReadable == RetirementNeeds(retirement.head) \subseteq present
RetainedRootsReadable == \A cut \in RetirementReaderCuts : RetirementNeeds(cut) \subseteq present
RetirementWitness == ~(retirement.head = 2 /\ (present \cap RetirementObjects) = {"new", "retirement-replacement"})

BindingNamesCommittedRecord == offloaded.bound => offloaded.append = "committed"
AdmittedReaderCanResolve == offloaded.read => OffloadedPresent /\ ~offloaded.keyWithdrawn
ExcludedRouteStaysClosed == ~offloaded.reopened
FenceHasCompleteSuccessor == offloaded.fenced => offloaded.successor = "complete"
DeletionHasExactGrant == ~OffloadedPresent =>
    offloaded.bound /\ offloaded.fenced /\ OffloadedGranted /\ offloaded.keyWithdrawn
SettlementHasExactPlan == OffloadedGranted /\ ~OffloadedSettled => offloaded.pending
OtherVersionsSurvive == OffloadedReplacement \in present
ReclaimsExcludedPublication == (offloaded.fenced /\ offloaded.bound /\ ~offloaded.read) ~> OffloadedSettled
NeverSettlesLostReplyAfterCrash ==
    ~(OffloadedSettled /\ ~offloaded.acknowledged /\ offloaded.crashStage = "after-key")
NeverSettlesAfterDeleteCrash == ~(OffloadedSettled /\ offloaded.crashStage = "after-delete")

NoWithdrawnReferenceReturns == reference.withdrawn \cap reference.current = {}
ConfirmedWithdrawalIsCurrent == reference.writer = "confirmed" => "reference-one" \notin reference.current
ReadUsesThePublishedHead == ~reference.readStale
NoFallbackExposed == reference.current \subseteq present
NeverConfirmsAfterBackfill == ~(reference.advancedAfterBackfill /\ reference.writer = "confirmed")
NeverRemovesAfterUnlink == "reference-one" \in present
RevisionCountsSharedPublications == sharedReferences.revision = Cardinality(sharedReferences.referrers)
AuthorizationUsesCompleteInventory == ~sharedReferences.authorizedIncomplete
NeverAcceptsGrandchildInventory == ~(sharedReferences.scan = "accepted" /\ 2 \in sharedReferences.inventory)
NeverSeesObsoleteInventory == ~(sharedReferences.scan = "ready" /\ sharedReferences.inventory = {1}
    /\ sharedReferences.referrers = {1, 2} /\ sharedReferences.startRevision # sharedReferences.revision)

ActiveHoldCovered == \A readerId \in ReplicaReaders :
    LET current == replica.readers[readerId] IN
    current.phase \in {"open", "reading", "draining"} =>
        current.pin = current.first /\ replica.physical <= current.first
ReleaseAfterDrainOrStop == [][\A readerId \in ReplicaReaders :
    LET before == replica.readers[readerId]
        after == replica'.readers[readerId]
    IN after.phase = "released" /\ before.phase # "released" =>
        before.phase = "drained" \/ (before.phase = "gone" /\ before.stopped)]_Vars
ClosedNeverRegainsHold == \A readerId \in ReplicaReaders :
    LET current == replica.readers[readerId] IN current.phase = "released" => current.pin = NoPin
NeverTrimsAfterConfirmedDeath == ~(replica.physical = 2 /\ \E readerId \in ReplicaReaders :
    LET current == replica.readers[readerId] IN current.phase = "released" /\ current.first = 0 /\ current.stopped)
PendingPinRetainsJournal == archive.pin = "journal" => replica.authorized = 0
PublishedArchiveVerified == archive.pin = "archive" => archive.verified
ActiveCopyRetainsJournal == archive.copying => replica.authorized = 0
JournalReleasedDuringCapture == ~(archive.pin = "archive" /\ replica.physical = 1)

EnrollmentOwnsLease == ordered.lease => ordered.enrolled
OriginalEvidence == ordered.evidence # {} =>
    ordered.evidence = {OriginalReceipt} /\ OriginalReceipt \in ordered.witness
ProtectedDelivery == ordered.released => ordered.hold /\ ordered.lease /\ Needs(1) \subseteq present
TimelyDelivery == ordered.released => ordered.now < 2
VacantReleaseUnsupported == ~ordered.releasedAfterClosure

ErasureHasSuccessor == Serving /\ state.erasure \in {"armed", "revoked"} =>
    1 \in ledger.recovery /\ Needs(1) \subseteq present
RevokedCacheClosed == state.cacheOutcome # "page"
OnlyLiveTransportWrites == \A time \in transport.writes : time < transport.deadline
TransportCutRetained == TransportActive => Needs(0) \subseteq present

DistinctNamingEpoch == state.namingEpoch = head
AcknowledgedDecision == prefix.acknowledged => DecisionVisible
FreshIndexHasPublication == prefix.indexThrough = 1 => DecisionVisible
DecisionSurvivesActivation == ledger.epoch = 2 /\ prefix.acknowledged => prefix.activationFloor = 1
FreshCapture == prefix.captureEpoch = prefix.captureIndex
AcknowledgedClosure == (~AuthorityComposition \/ Serving) /\ prefix.closureAcknowledged =>
    1 \in ledger.recovery /\ Needs(1) \subseteq present /\ ledger.floor <= 1
RecoveryFenceProtectsDeletion ==
    (((~AuthorityComposition \/ Serving) /\ "old" \in ledger.granted) \/ ledger.floor = 1) => prefix.fence
BoundedAppend == clock.decision # "unset" => clock.chosen > 0 /\ clock.chosen <= clock.observed
ExternalClamp == clock.mode = "external" =>
    clock.chosen = (IF clock.requested > clock.observed THEN clock.observed ELSE clock.requested)
ReceiptExpiry == (clock.regressed \/ (clock.decision # "unset" /\ ~clock.retained)) => clock.high >= 3
ReceiptReplay == clock.redemption # "unset" =>
    clock.redemption = ReceiptAnswer(clock.body, clock.expired, clock.decision)

EventuallySettled ==
    \A x \in Names : (<>[](x \notin ActualReach)) => (<>[](x \in ledger.dead \ present))

SettlementEnabled == \A x \in Names : SettlementDue(x) => ENABLED Settle(x)

SuccessorCannotFinish ==
    [][ (ledger.epoch = 2 /\ orphanGrantEpoch = 1 /\
          "orphan" \in ledger.granted \ ledger.dead) =>
        "orphan" \notin state'.ledger.dead ]_Vars

=============================================================================
