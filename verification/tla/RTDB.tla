------------------------------ MODULE RTDB ------------------------------
EXTENDS Naturals, Sequences

CONSTANTS MaxPosition, MaxEpoch, ReclaimProfile,
          ReclaimMutation, CompactionMutation, EraseMutation,
          HistoryMutation, HistoryCopyOnRead

VARIABLES history, authority, nodes, acknowledged,
          reclaim, compaction, publication, publishedCut, erasure

WriterVars == <<history, authority, nodes, acknowledged>>
Vars == <<WriterVars, reclaim, compaction, publication, publishedCut, erasure>>

Reclaiming == INSTANCE RTDBReclaim WITH state <- reclaim,
    Profile <- ReclaimProfile, Mutation <- ReclaimMutation
Compacting == INSTANCE RTDBCompaction WITH Mutation <- CompactionMutation
Erasing == INSTANCE RTDBErase WITH state <- erasure, Mutation <- EraseMutation

LogHead == Len(history)

\* The kernel's writer is a minimal append-only history (PROOF-TASKS.md, Pass C6): a seat is the head seal at the
\* next writer epoch, an append takes the next position under the current epoch from a writer that has applied the
\* whole history, and an acknowledgement follows application. The production takeover laws are bound to their
\* surviving sources (seat roll, scoped delivery, replay bindings, witnessed assignment, Pass C2 and C3).
Writers == {"left", "right"}
Nobody == "nobody"
Preferred == "right"

WriterInit ==
    /\ history = <<>>
    /\ authority = [epoch |-> 0, holder |-> Nobody]
    /\ nodes = [w \in Writers |-> [seat |-> 0, applied |-> 0, pending |-> 0]]
    /\ acknowledged = {}

Seat(w) ==
    /\ w = Preferred /\ authority.holder = Nobody /\ authority.epoch < MaxEpoch
    /\ authority' = [epoch |-> authority.epoch + 1, holder |-> w]
    /\ nodes' = [nodes EXCEPT ![w].seat = authority.epoch + 1]
    /\ UNCHANGED <<history, acknowledged>>

Apply(w) ==
    /\ nodes[w].applied < LogHead
    /\ nodes' = [nodes EXCEPT ![w].applied = @ + 1]
    /\ UNCHANGED <<history, authority, acknowledged>>

AppendBatch(w) ==
    /\ authority.holder = w /\ nodes[w].seat = authority.epoch
    /\ nodes[w].pending = 0 /\ nodes[w].applied = LogHead /\ LogHead < MaxPosition
    /\ history' = Append(history, [epoch |-> authority.epoch, owner |-> w, basis |-> LogHead])
    /\ nodes' = [nodes EXCEPT ![w].pending = LogHead + 1]
    /\ UNCHANGED <<authority, acknowledged>>

Acknowledge(w) ==
    LET p == nodes[w].pending IN
    /\ p \in 1..LogHead /\ p <= nodes[w].applied
    /\ history[p].owner = w /\ history[p].epoch = nodes[w].seat
    /\ acknowledged' = acknowledged \cup {[at |-> p, applied |-> nodes[w].applied]}
    /\ nodes' = [nodes EXCEPT ![w].pending = 0]
    /\ UNCHANGED <<history, authority>>

WriterNext == \E w \in Writers : Seat(w) \/ Apply(w) \/ AppendBatch(w) \/ Acknowledge(w)

PublicationPosition == 2
AppliedCut ==
    LET positions == {nodes[w].applied : w \in Writers}
    IN CHOOSE largest \in positions : \A p \in positions : p <= largest

CompactionEnabled == 0 < AppliedCut
\* Reclamation's two recovery images represent the cuts before and after the publication.
ReclaimableCut == IF publishedCut > 0 THEN 1 ELSE 0
OldRootCleared == "old" \notin Reclaiming!ActualReach
ErasureEnabled == 0 < Reclaiming!head

Init ==
    /\ WriterInit
    /\ Reclaiming!Init
    /\ Compacting!Init
    /\ publication = [position |-> 0, output |-> Compacting!Idle]
    /\ publishedCut = 0
    /\ Erasing!Init

WriterStep(action) ==
    /\ action
    /\ history' # history => LogHead = 0 /\ reclaim.ledger.epoch = authority.epoch
    /\ IF authority'.epoch > reclaim.term THEN Reclaiming!Seal ELSE UNCHANGED reclaim
    /\ IF AppliedCut' > 0 /\ ~compaction.erased THEN Compacting!Erase
        ELSE IF compaction.pending # Compacting!Idle /\ publication.position <= AppliedCut'
             THEN Compacting!Apply(publication.output)
             ELSE UNCHANGED compaction
    /\ publishedCut' =
        IF compaction.published = Compacting!Idle /\ compaction'.published # Compacting!Idle
        THEN publication.position ELSE publishedCut
    /\ UNCHANGED <<publication, erasure>>

PreparePublication ==
    \E output \in Compacting!Outputs:
        \/ (\E masked \in BOOLEAN: Compacting!Allocate(output, masked))
        \/ Compacting!PutData(output)
        \/ Compacting!PutMetadata(output)
        \/ Compacting!Submit(output)
        \/ Compacting!Discard(output)

AppendPublication ==
    /\ CompactionEnabled /\ LogHead + 1 = PublicationPosition
    /\ reclaim.ledger.epoch = authority.epoch
    /\ \E writer \in Writers : AppendBatch(writer)
    /\ \E output \in Compacting!Outputs:
        /\ Compacting!Admit(output)
        /\ publication' = [position |-> Len(history'), output |-> output]
    /\ UNCHANGED <<reclaim, publishedCut, erasure>>

ReclaimStep(action) ==
    /\ action
    /\ reclaim'.term = reclaim.term
    /\ reclaim'.ledger.epoch # reclaim.ledger.epoch =>
        reclaim'.ledger.epoch = authority.epoch
    /\ reclaim'.ledger.granted # reclaim.ledger.granted =>
        reclaim.ledger.epoch = authority.epoch
    /\ erasure.granted => OldRootCleared'
    /\ UNCHANGED <<WriterVars, compaction, publication, publishedCut, erasure>>

CompactionStep(action) ==
    /\ CompactionEnabled
    /\ action
    /\ UNCHANGED <<WriterVars, reclaim, publication, publishedCut, erasure>>

EraseStep ==
    /\ ErasureEnabled
    /\ Erasing!NextAt(AppliedCut)
    /\ erasure'.granted => OldRootCleared
    /\ UNCHANGED <<WriterVars, reclaim, compaction, publication, publishedCut>>

Next ==
    \/ WriterStep(WriterNext)
    \/ ReclaimStep(Reclaiming!NextAt(ReclaimableCut))
    \/ CompactionStep(PreparePublication
        \/ (\E output \in Compacting!Outputs : Compacting!EndProducer(output))
        \/ (\E name \in Compacting!Names : Compacting!Grant(name) \/ Compacting!Settle(name))
        \/ Compacting!Capture \/ Compacting!Release)
    \/ AppendPublication
    \/ EraseStep

Safety == Init /\ [][Next]_Vars
ErasureFair ==
    /\ WF_erasure(ErasureEnabled /\ Erasing!Tick)
    /\ WF_erasure(ErasureEnabled /\ 0 < AppliedCut /\ Erasing!Sample)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Publish)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Confirm)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Pull)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Apply)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Rotate)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Clip)
    /\ WF_erasure(ErasureEnabled /\ OldRootCleared /\ Erasing!Grant)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Destroy)
    /\ WF_erasure(ErasureEnabled /\ Erasing!Receipt)

Spec ==
    /\ Safety
    /\ WF_Vars(WriterStep(Seat(Preferred)))
    /\ WF_reclaim(ReclaimStep(Reclaiming!EndSession))
    /\ \A x \in Reclaiming!Names:
        /\ WF_reclaim(ReclaimStep(Reclaiming!Collect(x)))
        /\ WF_reclaim(ReclaimStep(Reclaiming!Delete(x)))
        /\ WF_reclaim(ReclaimStep(Reclaiming!Settle(x)))
    /\ WF_compaction(CompactionStep(PreparePublication))
    /\ WF_Vars(AppendPublication)
    /\ WF_Vars(WriterStep(\E writer \in Writers : Apply(writer)))
    /\ ErasureFair

TypeOK ==
    /\ LogHead <= MaxPosition
    /\ AppliedCut <= LogHead
    /\ Reclaiming!head <= ReclaimableCut
    /\ publication.position <= LogHead
    /\ publishedCut <= publication.position
    /\ Reclaiming!TypeOK
    /\ Compacting!TypeOK
    /\ Erasing!TypeOK

AcknowledgedIsApplied ==
    \A ack \in acknowledged: ack.at \in 1..ack.applied /\ ack.applied <= LogHead

\* Records are ordered by epoch and one writer owns each epoch's records.
OneEffectiveTenure ==
    \A i, j \in 1..LogHead : i <= j =>
      /\ history[i].epoch <= history[j].epoch
      /\ history[i].epoch = history[j].epoch => history[i].owner = history[j].owner

\* Each record is appended at the next position, after its writer applied every earlier one.
ResolveBasis == \A i \in 1..LogHead : history[i].basis = i - 1

\* Every record was appended by a seated writer under an epoch the authority has reached.
AppendedUnderASeat ==
    \A i \in 1..LogHead : history[i].owner \in Writers /\ history[i].epoch \in 1..authority.epoch

WriterSafety ==
    /\ OneEffectiveTenure
    /\ ResolveBasis
    /\ AppendedUnderASeat

ReclaimSafety ==
    /\ Reclaiming!NoGrantInReach
    /\ Reclaiming!LiveObjectsPresent
    /\ Reclaiming!RecoveryKept
    /\ Reclaiming!EpochFencesGrants
    /\ Reclaiming!AppendAfterInstall

CompactionSafety ==
    /\ Compacting!AtomicReplacement
    /\ Compacting!PublishedOutputReadable
    /\ Compacting!NoGrantedInCatalog
    /\ Compacting!HeldInputReadable
    /\ Compacting!NoPendingGrant
    /\ Compacting!ErasureFresh
    /\ Compacting!EraseMaskBeforeWrite
    /\ Compacting!ExactCoverage
    /\ compaction.pending # Compacting!Idle =>
        publication.position = PublicationPosition /\ compaction.pending = publication.output
    /\ compaction.published # Compacting!Idle =>
        publishedCut = PublicationPosition /\ publishedCut = publication.position /\ compaction.published = publication.output

ErasureSafety ==
    /\ Erasing!NoLateDisclosure
    /\ Erasing!KeySafe
    /\ Erasing!ReceiptSettled
    /\ Erasing!NoLostCleanup
    /\ Erasing!NoForeignLedgerWrites
    /\ erasure.granted => OldRootCleared

\* The first record applies an erasure marker and the second publishes replacement files.
\* The old key is destroyed before the collector deletes its ciphertext in this workload.
SmokeNext ==
    IF acknowledged = {} THEN
        WriterStep(WriterNext)
    ELSE IF compaction.published = Compacting!Idle THEN
        \/ CompactionStep(PreparePublication)
        \/ AppendPublication
        \/ (publication.position > 0 /\ WriterStep(Apply(Preferred)))
    ELSE IF reclaim.ledger.floor = 0 THEN
        ReclaimStep((Reclaiming!head < ReclaimableCut /\ Reclaiming!Publish)
                    \/ Reclaiming!ReleaseRecovery \/ Reclaiming!Trim)
    ELSE IF erasure.receipt /\ "old" \notin reclaim.ledger.dead THEN
        ReclaimStep(Reclaiming!Collect("old") \/ Reclaiming!Delete("old") \/ Reclaiming!Settle("old"))
    ELSE EraseStep

SmokeErasureEnabled == acknowledged # {} /\ publishedCut > 0 /\ reclaim.ledger.floor = 1

SmokeErasureFair ==
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Tick)
    /\ WF_erasure(SmokeErasureEnabled /\ 0 < AppliedCut /\ Erasing!Sample)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Publish)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Confirm)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Pull)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Apply)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Rotate)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Clip)
    /\ WF_erasure(SmokeErasureEnabled /\ OldRootCleared /\ Erasing!Grant)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Destroy)
    /\ WF_erasure(SmokeErasureEnabled /\ Erasing!Receipt)

SmokeSpec == Init /\ [][SmokeNext]_Vars /\ WF_Vars(SmokeNext) /\ SmokeErasureFair
Serving == <>(authority.holder = Preferred)
Collected == Reclaiming!EventuallySettled
Compacted == Compacting!EventuallyCompacted
Erased == Erasing!EventuallyComplete
Completes == <>(erasure.receipt /\ reclaim.ledger.floor = 1 /\ acknowledged # {})

\* The history cases exercise exact payloads, pinned snapshots and recovery across a crash.
HistoryCheck == INSTANCE RTDBHistoryChecks WITH checked <- history,
    Requests <- 1..MaxPosition, MaxTerm <- MaxEpoch,
    Mutation <- HistoryMutation, CopyOnRead <- HistoryCopyOnRead

HistoryIdle == <<authority, nodes, acknowledged,
                 reclaim, compaction, publication, publishedCut, erasure>>
HistoryInit ==
    /\ HistoryCheck!Init
    /\ authority = 0
    /\ nodes = 0
    /\ acknowledged = 0
    /\ reclaim = 0
    /\ compaction = 0
    /\ publication = 0
    /\ publishedCut = 0
    /\ erasure = 0
HistoryNext == HistoryCheck!Next /\ UNCHANGED HistoryIdle
HistorySpec == HistoryInit /\ [][HistoryNext]_Vars
HistoryFairSpec ==
    /\ HistorySpec
    /\ WF_history(HistoryCheck!Apply)
    /\ \A id \in 1..MaxPosition : WF_history(HistoryCheck!Ack(id))

Bounds == HistoryCheck!Bounds
AckHasDurableBatch == HistoryCheck!AckHasDurableBatch
UniqueRequest == HistoryCheck!UniqueRequest
WholeBatches == HistoryCheck!WholeBatches
Fenced == HistoryCheck!Fenced
RootDurable == HistoryCheck!RootDurable
PinReachable == HistoryCheck!PinReachable
PinStable == HistoryCheck!PinStable
EventuallyAcknowledged == HistoryCheck!EventuallyAcknowledged

=============================================================================
