---------------------------- MODULE RTDBReclaimReplay ----------------------------
EXTENDS RTDBReclaim, RTDBReclaimReplayEvents, Sequences

VARIABLES cursor, replay

ReplayVars == <<state, cursor, replay>>
TraceInit == Init /\ cursor = 0 /\ replay = [checkpoint |-> 0, recovery |-> "none", forkEvidence |-> "none"]

ObserveCheckpoint(cut) ==
    /\ Serving /\ cut = 1 /\ head = cut /\ replay.checkpoint = 0
    /\ (IF ExtendedResidenceReplay THEN PublishRecoveryClosure ELSE (cut \in ledger.recovery /\ UNCHANGED state))
    /\ Needs(cut) \subseteq present
    /\ replay' = [replay EXCEPT !.checkpoint = cut]

ObserveRecoveryAdmission(cut) ==
    /\ Serving /\ cut = 0 /\ cut = replay.checkpoint
    /\ replay.recovery = "none" /\ cut \in ledger.recovery /\ Needs(cut) \subseteq present
    /\ replay' = [replay EXCEPT !.recovery = "active"]
    /\ UNCHANGED state

ObserveRecoveryDrain(cut) ==
    /\ cut = 0 /\ replay.recovery = "active" /\ replay.checkpoint = 1
    /\ ReleaseRecovery
    /\ replay' = [replay EXCEPT !.recovery = "drained"]

ObserveCatalogFloor(cut) ==
    /\ Serving /\ head = cut /\ cut = 1 /\ replay.checkpoint = 1
    /\ state.cutFloor = 0
    /\ (~ExtendedResidenceReplay \/ (ReaderNeeds = {} /\ ~TransportActive
        /\ (~prefix.readHeld \/ prefix.captureCut >= cut)))
    /\ state' = [state EXCEPT !.cutFloor = cut, !.ledger.version = @ + 1]

PublishObservedFork(cut) ==
    /\ Serving /\ state.forkPreparation = "selected" /\ ForkCut = cut
    /\ Needs(cut) \subseteq present
    /\ state' = [state EXCEPT !.fork = "live", !.forkPreparation = "used", !.forkInventoryComplete = TRUE]

ObserveResidenceRemoval(objectName) ==
    /\ state.residence = "disposing" /\ objectName \in present
    /\ objectName \in Candidates
    /\ state' = [state EXCEPT !.present = @ \ {objectName},
        !.ledger = [ledger EXCEPT !.granted = @ \cup {objectName}, !.dead = @ \cup {objectName}, !.version = @ + 1]]

InstallObservedSuccessor ==
    /\ Serving /\ term = 1 /\ ledger.epoch = 1
    /\ state' = [state EXCEPT !.term = 2, !.ledger.epoch = 2, !.ledger.version = @ + 1,
        !.prefix.activationFloor = IF DecisionVisible THEN head ELSE 0]

ObserveForkSelection(cut, publication) ==
    /\ state.forkPreparation = "selected" /\ ForkCut = cut /\ publication = "closure"
    /\ replay.forkEvidence = "none"
    /\ replay' = [replay EXCEPT !.forkEvidence = "selected"]
    /\ UNCHANGED state

ObserveForkMember(kind, publication) ==
    /\ fork = "live" /\ publication = "pack-member"
    /\ IF kind = "verify-fork-replacement"
       THEN /\ replay.forkEvidence = "verified"
            /\ replay' = [replay EXCEPT !.forkEvidence = "verified-member"]
       ELSE /\ replay.forkEvidence = "verified-member"
            /\ replay' = [replay EXCEPT !.forkEvidence = "withdrawn-member"]
    /\ UNCHANGED state

AuthorityObservation(kind, cut, publication, epoch, outcome, systemTime) ==
    CASE kind = "attempt-outcome" -> AppendAttempt(publication, cut, outcome) /\ epoch = 2 /\ clock'.chosen = systemTime
      [] kind = "certify-decision" -> CertifyDecision /\ cut = head
      [] kind = "publish-decision" -> PublishDecision(epoch) /\ cut = head
      [] kind = "ack-commit" -> AcknowledgeDecision /\ cut = head
      [] kind = "change-loglet" -> InstallObservedSuccessor /\ term' = epoch + 1
      [] kind = "read-index" -> ConfirmReadIndex /\ prefix'.indexEpoch = epoch + 1 /\ prefix'.indexThrough = cut
      [] kind = "capture-fresh" -> reader # "open" /\ CaptureFresh /\ prefix'.captureIndex = epoch + 1 /\ prefix'.captureCut = cut
      [] kind = "acknowledge" -> AcknowledgeClosure /\ cut = replay.checkpoint
      [] kind = "install-recovery-fence" -> InstallRecoveryFence /\ cut = replay.checkpoint
      [] kind = "receipt-clock" -> ObserveReceiptClock(cut) /\ clock'.high = epoch
      [] kind = "collect-receipt" -> CollectReceipt /\ cut = clock.high
      [] kind = "redeem-receipt" -> RedeemReceipt(publication, outcome)
      [] kind = "prepare-erasure" -> PrepareErasure /\ publication = "old"
      [] kind = "arm-erasure" -> ArmErasure /\ cut = replay.checkpoint /\ publication = "old"
      [] kind = "admit-transport-answer" -> AdmitTransport /\ transport'.deadline = cut /\ publication = "old"
      [] kind = "handoff-transport-answer" -> WriteTransport(outcome = "complete") /\ transport.now = cut /\ publication = "old"
      [] kind = "advance-transport-time" -> AdvanceTransportTime /\ transport'.now = cut /\ publication = "old"
      [] kind = "refuse-transport-answer" -> RefuseTransport /\ transport.now = cut /\ publication = "old"
      [] kind = "revoke-key" -> RevokeOldKey /\ publication = "old"
      [] kind = "read-old-cache" -> ReadOldCache(outcome) /\ cut = 0 /\ publication = "old"
      [] kind = "hold-replica-position" -> HoldReplica(cut)
      [] kind = "release-replica-position" -> ReleaseReplica(cut)
      [] kind = "begin-body-upload" -> BeginBodyUpload
      [] kind = "finish-body-upload" -> FinishBodyUpload
      [] kind = "lose-historical-journal" -> LoseHistoricalJournal
      [] kind = "install-body-census" -> InstallBodyCensus /\ cut = BodyPosition /\ replay.checkpoint = 1
      [] kind = "redeem-body-hold" -> RedeemBodyHold /\ cut = BodyPosition
      [] kind = "drain-body-read" -> DrainDetachedRead
      [] kind = "grant-detached-body" -> Collect("orphan") /\ cut = BodyPosition /\ publication = "detached"
      [] kind = "withdraw-body-key" -> WithdrawBodyKey /\ publication = "detached"
      [] kind = "remove-detached-body" -> Delete("orphan") /\ publication = "detached"
      [] kind = "settle-detached-body" -> Settle("orphan") /\ publication = "detached"
      [] kind = "enroll-repair-inventory" -> EnrollRepairInventory /\ publication = "primary"
      [] kind = "verify-repair-inventory" -> VerifyRepairInventory /\ publication = "primary" /\ replay.checkpoint = 1
      [] kind = "replay-repair-inventory" -> ReplayRepairInventory /\ publication = "primary"
      [] OTHER -> FALSE

StorageObservation(kind, cut, publication, epoch) ==
    CASE kind = "open-query" -> ~prefix.readHeld /\ OpenReader /\ cut = 0
      [] kind = "begin-provider-read" -> BeginIO /\ cut = 0
      [] kind = "close-query" -> IF cut = 0 THEN CloseReader
           ELSE ExtendedResidenceReplay /\ cut = prefix.captureCut /\ ReleaseFresh
      [] kind = "drain-provider-read" -> DrainIO /\ cut = 0
      [] kind = "install" -> Publish /\ head' = cut /\
           (~ExtendedResidenceReplay \/ (state'.namingEpoch = epoch /\ publication = "new"))
      [] kind = "advance-floor" -> ObserveCatalogFloor(cut)
      [] kind = "authorize-version" ->
          /\ Serving /\ publication = "old" /\ replay.checkpoint = 1 /\ state.cutFloor = 1
          /\ state.forkPreparation \notin {"selected", "verified"}
          /\ Collect(publication)
      [] kind = "remove-version" -> publication = "old" /\ Delete(publication)
      [] kind = "settle-version" -> publication = "old" /\ Settle(publication)
      [] kind = "trim" -> cut = 2 /\ replay.checkpoint = 1 /\ 1 \notin body.holds /\ Trim
      [] kind = "prepare-fork" ->
          /\ "old" \notin (ledger.granted \ ledger.dead)
          /\ PrepareFork /\ state'.forkCut = cut
      [] kind = "publish-fork" -> IF ExtendedResidenceReplay THEN PublishFork /\ ForkCut = cut
           ELSE PublishObservedFork(cut)
      [] kind = "authorize-disposal" ->
          /\ replay.recovery # "active" /\ ~prefix.readHeld
          /\ ledger.granted = ledger.dead /\ DisposeResidence
      [] kind = "copy-fork" -> ForkCut = cut /\ CopyForkName(publication)
      [] kind = "erase-residence" -> ObserveResidenceRemoval(publication)
      [] kind = "settle-disposal" -> SettleResidence
      [] OTHER -> FALSE

Observe(event) ==
    LET kind == event[1]
        cut == event[2]
        publication == event[3]
        epoch == IF ExtendedResidenceReplay THEN event[4] ELSE 0
        outcome == IF ExtendedResidenceReplay THEN event[5] ELSE ""
        systemTime == IF ExtendedResidenceReplay THEN event[6] ELSE 0
    IN CASE kind = "publish-checkpoint" -> ObserveCheckpoint(cut)
         [] kind = "admit-recovery" -> ObserveRecoveryAdmission(cut)
         [] kind = "finish-recovery" -> ObserveRecoveryDrain(cut)
         [] kind = "select-fork-inventory" -> ExtendedResidenceReplay /\ ObserveForkSelection(cut, publication)
         [] kind = "verify-fork-inventory" ->
              /\ ExtendedResidenceReplay /\ replay.forkEvidence = "selected"
              /\ cut = ForkCut /\ publication = "closure" /\ VerifyForkInventory
              /\ replay' = [replay EXCEPT !.forkEvidence = "verified"]
         [] kind \in {"verify-fork-replacement", "withdraw-fork-edge"} ->
              ExtendedResidenceReplay /\ ObserveForkMember(kind, publication)
         [] OTHER ->
              /\ \/ StorageObservation(kind, cut, publication, epoch)
                 \/ ExtendedResidenceReplay /\ AuthorityObservation(kind, cut, publication, epoch, outcome, systemTime)
              /\ UNCHANGED replay

Advance ==
    /\ cursor < Len(Events)
    /\ Observe(Events[cursor + 1])
    /\ cursor' = cursor + 1

Complete ==
    /\ cursor = Len(Events)
    /\ state.residence = "settled" /\ present = {} /\ ledger.dead = Names
    /\ ledger.floor = 1 /\ ForkCut = 1 /\ state.forkCopy = Needs(ForkCut)
    /\ ExtendedResidenceReplay =>
         /\ prefix.acknowledged /\ prefix.activationFloor = 1 /\ prefix.closureAcknowledged /\ prefix.fence
         /\ prefix.captureCut = 1 /\ prefix.captureIndex = 2
         /\ ~clock.retained /\ clock.regressed /\ clock.redemption = "expired"
         /\ state.erasure = "revoked" /\ transport.phase = "refused" /\ state.cacheOutcome = "erased-under-view"
         /\ body.phase = "settled" /\ ~body.historicalJournal
         /\ replay.forkEvidence = "withdrawn-member" /\ repair = "replayed"

Accept == Complete /\ UNCHANGED ReplayVars
TraceNext == Advance \/ Accept
TraceSpec == TraceInit /\ [][TraceNext]_ReplayVars /\ WF_ReplayVars(Advance)
ReplaySafety == NoGrantInReach /\ LiveObjectsPresent /\ ForkReadable /\ ForkCopyMatches /\
    ClosedAfterDrain /\ ReceiptConfirmsAbsence /\ ReplaySurvivesTrim /\
    (ExtendedResidenceReplay =>
        DistinctNamingEpoch /\ AcknowledgedDecision /\ FreshIndexHasPublication /\ DecisionSurvivesActivation /\
        RecoveryFenceProtectsDeletion /\ FreshCapture /\
        (Serving => AcknowledgedClosure) /\ BoundedAppend /\ ExternalClamp /\ ReceiptExpiry /\ ReceiptReplay /\
        ErasureHasSuccessor /\ RevokedCacheClosed /\ OnlyLiveTransportWrites /\ TransportCutRetained /\
        ClosedBodyDependencies /\ BodyGrantExcludesRecovery /\ RepairUsedVerifiedInventory)
ReplayTerminates == <>Complete
====================================================================================
