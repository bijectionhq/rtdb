--------------------------- MODULE FundedRecoveryEndgame ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Mutation

VARIABLES journal, activation, attempt, freshRead

vars == <<journal, activation, attempt, freshRead>>
Max(a, b) == IF a >= b THEN a ELSE b

Init ==
    /\ journal = [accepted |-> 0, head |-> 0, acknowledged |-> 0, epoch |-> 1,
                  quorum |-> TRUE, survivor |-> 0, backup |-> 0, trimmed |-> 0,
                  hold |-> FALSE, timely |-> FALSE]
    /\ activation = [phase |-> "serving", oldGrant |-> TRUE, cut |-> 0,
                     choiceBound |-> 0, lossless |-> FALSE, staleReply |-> FALSE]
    /\ attempt = [handedOff |-> 0, received |-> FALSE, proof |-> FALSE,
                  settled |-> "pending", timingProof |-> FALSE, captured |-> FALSE]
    /\ freshRead = [started |-> FALSE, minimum |-> 0, served |-> 0, finished |-> FALSE]

Accept ==
    /\ journal.quorum /\ activation.oldGrant /\ journal.accepted = 0
    /\ journal' = [journal EXCEPT !.accepted = 1]
    /\ UNCHANGED <<activation, attempt, freshRead>>

AcceptTimed(timely) ==
    /\ journal.quorum /\ activation.oldGrant /\ journal.accepted = 1 /\ journal.head = 1
    /\ timely \/ Mutation = "late_timed_commit"
    /\ journal' = [journal EXCEPT !.accepted = 2, !.timely = timely]
    /\ UNCHANGED <<activation, attempt, freshRead>>

PublishHead ==
    /\ journal.quorum /\ journal.head < journal.accepted
    /\ journal' = [journal EXCEPT !.head = journal.accepted]
    /\ UNCHANGED <<activation, attempt, freshRead>>

Acknowledge ==
    LET through == IF Mutation = "ack_before_publication" THEN journal.accepted ELSE journal.head IN
    /\ through > journal.acknowledged
    /\ activation.oldGrant \/ Mutation = "ack_after_grant"
    /\ journal' = [journal EXCEPT !.acknowledged = through]
    /\ activation' = [activation EXCEPT !.staleReply = @ \/ ~activation.oldGrant]
    /\ UNCHANGED <<attempt, freshRead>>

TakeOver ==
    /\ journal.quorum /\ journal.epoch = 1
    /\ journal' = [journal EXCEPT !.epoch = 2, !.head = journal.accepted]
    /\ UNCHANGED <<activation, attempt, freshRead>>

StartRead ==
    /\ ~freshRead.started
    /\ freshRead' = [freshRead EXCEPT !.started = TRUE, !.minimum = journal.acknowledged]
    /\ UNCHANGED <<journal, activation, attempt>>

FinishRead ==
    /\ freshRead.started /\ ~freshRead.finished
    /\ journal.quorum /\ activation.oldGrant
    /\ freshRead' = [freshRead EXCEPT !.served = journal.head, !.finished = TRUE]
    /\ UNCHANGED <<journal, activation, attempt>>

PersistSurvivorCut ==
    /\ journal.head > journal.survivor
    /\ journal' = [journal EXCEPT !.survivor = journal.head]
    /\ UNCHANGED <<activation, attempt, freshRead>>

PersistBackup ==
    /\ journal.head > journal.backup
    /\ journal' = [journal EXCEPT !.backup = journal.head]
    /\ UNCHANGED <<activation, attempt, freshRead>>

ToggleHold ==
    /\ journal.trimmed = 0
    /\ journal' = [journal EXCEPT !.hold = ~@]
    /\ UNCHANGED <<activation, attempt, freshRead>>

Trim ==
    /\ journal.quorum /\ activation.oldGrant
    /\ journal.backup > journal.trimmed /\ (~journal.hold \/ Mutation = "trim_held")
    /\ journal' = [journal EXCEPT !.trimmed = journal.backup]
    /\ UNCHANGED <<activation, attempt, freshRead>>

ToggleQuorum ==
    /\ journal' = [journal EXCEPT !.quorum = ~@]
    /\ UNCHANGED <<activation, attempt, freshRead>>

CloseGrants ==
    /\ activation.phase = "serving"
    /\ activation' = [activation EXCEPT !.phase = "closing"]
    /\ UNCHANGED <<journal, attempt, freshRead>>

DrainGrants ==
    /\ activation.phase = "closing"
    /\ activation' = [activation EXCEPT !.phase = "closed", !.oldGrant = FALSE]
    /\ UNCHANGED <<journal, attempt, freshRead>>

SelectCut ==
    LET survivor == IF journal.survivor >= journal.trimmed THEN journal.survivor ELSE 0
        best == IF journal.quorum THEN journal.accepted ELSE Max(survivor, journal.backup)
        candidate == IF Mutation = "salvage_first" /\ ~journal.quorum /\ survivor > 0
                     THEN survivor ELSE best
    IN /\ activation.phase = "closed" /\ best > 0
       /\ activation' = [activation EXCEPT !.phase = "selected", !.cut = candidate,
                          !.choiceBound = best, !.lossless = journal.quorum]
       /\ journal' = IF journal.quorum THEN [journal EXCEPT !.head = journal.accepted] ELSE journal
       /\ UNCHANGED <<attempt, freshRead>>

Install ==
    /\ activation.phase = "selected"
    /\ activation' = [activation EXCEPT !.phase = "installed"]
    /\ UNCHANGED <<journal, attempt, freshRead>>

PublishSuccessor ==
    /\ activation.phase = "installed"
    /\ activation' = [activation EXCEPT !.phase = "published"]
    /\ UNCHANGED <<journal, attempt, freshRead>>

Dispatch ==
    /\ attempt.handedOff < 2
    /\ (activation.oldGrant /\ journal.head > 0 /\ attempt.handedOff = 0)
       \/ (Mutation = "resend_unknown" /\ activation.phase = "published" /\ attempt.settled = "unknown")
    /\ attempt' = [attempt EXCEPT !.handedOff = @ + 1]
    /\ UNCHANGED <<journal, activation, freshRead>>

Receive ==
    /\ attempt.handedOff > 0 /\ ~attempt.received
    /\ attempt' = [attempt EXCEPT !.received = TRUE]
    /\ UNCHANGED <<journal, activation, freshRead>>

ObserveReceipt ==
    /\ attempt.received /\ ~attempt.proof
    /\ attempt' = [attempt EXCEPT !.proof = TRUE]
    /\ UNCHANGED <<journal, activation, freshRead>>

Settle ==
    /\ activation.phase = "published" /\ attempt.settled = "pending"
    /\ attempt' = [attempt EXCEPT !.settled =
        IF attempt.proof THEN "applied"
        ELSE IF attempt.handedOff = 0 THEN "closed" ELSE "unknown"]
    /\ UNCHANGED <<journal, activation, freshRead>>

ObserveTiming ==
    /\ journal.head = 2 /\ journal.timely /\ ~attempt.timingProof
    /\ attempt' = [attempt EXCEPT !.timingProof = TRUE]
    /\ UNCHANGED <<journal, activation, freshRead>>

Capture ==
    /\ activation.phase = "published" /\ activation.cut = 2
    /\ attempt.timingProof /\ ~attempt.captured
    /\ attempt' = [attempt EXCEPT !.captured = TRUE]
    /\ UNCHANGED <<journal, activation, freshRead>>

Next == Accept \/ PublishHead \/ Acknowledge \/ TakeOver \/ StartRead \/ FinishRead
        \/ PersistSurvivorCut \/ PersistBackup \/ ToggleHold \/ Trim \/ ToggleQuorum
        \/ CloseGrants \/ DrainGrants \/ SelectCut \/ Install \/ PublishSuccessor
        \/ Dispatch \/ Receive \/ ObserveReceipt \/ Settle \/ ObserveTiming \/ Capture
        \/ \E timely \in BOOLEAN : AcceptTimed(timely)

Spec == Init /\ [][Next]_vars

AcknowledgementsAreVisible == journal.acknowledged <= journal.head
FreshReadCoversAcknowledgements == freshRead.finished => freshRead.served >= freshRead.minimum
ExpiredGrantCannotAcknowledge == ~activation.staleReply
TrimPreservesHolds == journal.hold => journal.trimmed = 0
ExactGreatestCut == activation.cut = activation.choiceBound
LosslessRecoveryPreservesAcks == activation.lossless => activation.cut >= journal.acknowledged
PublishedSuccessorFencesPredecessor == activation.phase = "published" => ~activation.oldGrant
OriginalDispatchedAtMostOnce == attempt.handedOff <= 1
TimedRecordIsVisibleOnlyWithEvidence == journal.head = 2 => journal.timely
CaptureMatchesPublishedCut == attempt.captured => activation.cut = 2 /\ attempt.timingProof
SettlementMatchesEvidence ==
    /\ (attempt.settled = "applied" => attempt.proof /\ attempt.received)
    /\ (attempt.settled = "closed" => attempt.handedOff = 0)

===================================================================================
