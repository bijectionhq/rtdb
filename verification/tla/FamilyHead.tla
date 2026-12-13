------------------------------ MODULE FamilyHead ------------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Scenario, Mutation
VARIABLE state

Regions == {"serving", "recovery"}
Voters == Regions \union {"independent"}
Readers == {"restore", "fork", "loss", "key-home-restore"}
Closures == {"close-x", "close-y"}
Births == {"fork", "restore", "loss"}
Protocol ==
    CASE Scenario = "journal" -> Closures
      [] Scenario = "purge" -> {"close-x", "pin", "release", "authorize", "settle",
                                  "freeze", "restore", "rewalk", "certify", "retire"}
      [] Scenario = "shipping" -> {"close-x", "ship", "freeze", "certify"}
      [] Scenario = "custody" -> {"close-x", "fork", "loss", "release-source",
                                   "authorize", "settle"}
      [] Scenario = "source" -> {"close-x", "register-source", "release-source",
                                  "authorize", "settle"}
      [] Scenario = "publication" -> {"prepare-catalog", "publish-root", "release-root",
                                       "close-range", "authorize", "settle"}
      [] Scenario = "binding" -> Closures \union {"register-source", "release-source",
                                                 "certify-binding", "retire-binding", "raise-bound"}
      [] OTHER -> {}

NoAttempt == [op |-> "", revision |-> 0]
Attempt(op) == [op |-> op, revision |-> Len(state.journal) + 1]
Ops == {state.journal[i].op : i \in DOMAIN state.journal}
Won(a) == IF a.revision \in DOMAIN state.journal
          THEN state.journal[a.revision] = a ELSE FALSE
Lost(a) == a.revision <= Len(state.journal) /\ ~Won(a)
Closed == "close-x" \in Ops
Retired == "retire" \in Ops
Frozen == "freeze" \in Ops
Pinned == "pin" \in Ops /\ "release" \notin Ops
Authorized == "authorize" \in Ops
Purged == "certify" \in Ops
Quorum == Cardinality(Voters \ state.offline) >= 2
HolderReach == "register-source" \in Ops /\ "release-source" \notin Ops
ExpectedPages == {"unit", "exact", "bulk-resolution"}
BucketEvidence == {"serving-tombstone", "recovery-tombstone", "escrow", "issued"}

Init ==
    state = [
        journal |-> <<>>, prepared |-> [r \in Regions |-> {}], candidates |-> {},
        localTip |-> [r \in Regions |-> NoAttempt], recovered |-> {},
        offline |-> {}, diskLost |-> {}, replaced |-> {}, staleVote |-> FALSE,
        leaked |-> FALSE, refusedEligibleRestore |-> FALSE, fence |-> FALSE,
        expiry |-> FALSE, beacon |-> FALSE, sealed |-> FALSE, accepted |-> FALSE,
        audited |-> FALSE, pages |-> {}, output |-> FALSE, destroyed |-> FALSE,
        replacement |-> FALSE, source |-> TRUE, copied |-> FALSE, lateCopy |-> FALSE,
        readers |-> {}, bucket |-> {},
        shipmentEnded |-> FALSE, custodyGap |-> FALSE,
        stagedCatalog |-> "absent", rootExposed |-> FALSE, walkNext |-> 0,
        rewalked |-> FALSE, coveringGrant |-> FALSE, grantAboveFloor |-> FALSE,
        writerFenced |-> FALSE, createPending |-> TRUE,
        retirementFloor |-> 0, replacementAllocated |-> FALSE,
        destroyedGeneration |-> 0,
        claim |-> "", keeperLower |-> 0, bindingWitnessNext |-> 0, retiredThrough |-> 0,
        guardedBinding |-> FALSE, memberOutcome |-> "pending", sourceSuffix |-> TRUE,
        historicalOpened |-> FALSE, historicalVerified |-> FALSE
    ]

DirtyRestore == "restore" \in Ops /\ "rewalk" \notin Ops
Reach == HolderReach \/ state.replacement
CanShip == "ship" \in Ops /\ ~state.shipmentEnded
PhysicalCoverage ==
    state.fence /\ (~state.accepted \/ state.audited) /\ state.pages = ExpectedPages
    /\ state.output /\ ("settle" \in Ops) /\ ~DirtyRestore
ReplicaCoverage ==
    state.fence /\ ~CanShip /\ ("ship" \notin Ops \/ state.bucket = BucketEvidence)

(* One candidate is both a catalog dependency and the segment/seal effect's
   exact predecessor. "omitted" violates the authenticated catalog diff. *)
CatalogPrepared == "prepare-catalog" \in Ops
CatalogReleased == "release-root" \in Ops
RootPublished == "publish-root" \in Ops /\ ~CatalogReleased
CatalogProtects == CatalogPrepared /\ ~CatalogReleased
KnownCatalogProtects == CatalogProtects /\ state.stagedCatalog = "verified"
CheckedFloor == state.retirementFloor > 4
RangeClosed == "close-range" \in Ops
ProofReusable ==
    /\ state.walkNext > 0
    /\ \A i \in DOMAIN state.journal :
           i >= state.walkNext => state.journal[i].op \notin {"prepare-catalog", "publish-root"}

BindingClaims == {"valid", "resigned", "short_request", "unauthorized", "unproved",
                  "at_birth", "at_ceiling", "above_ceiling"}
RecordedExpiry == 3
ApprovedExpiry == IF state.claim \in {"resigned", "unauthorized"} THEN 5 ELSE RecordedExpiry
RequestExpiry == IF state.claim = "short_request" THEN 2 ELSE 5
FreshBindingWitness == state.keeperLower > 0 /\ state.bindingWitnessNext = Len(state.journal) + 1
BindingSourceClosed == "close-y" \in Ops /\ "retire-binding" \notin Ops
EffectiveLower(useFloor) ==
    IF useFloor /\ state.retiredThrough > state.keeperLower THEN state.retiredThrough
    ELSE state.keeperLower
BindingVerdict(mutant) ==
    LET changedExpiry == mutant = "resigned_expiry" /\ "raise-bound" \in Ops
        usableWitness == FreshBindingWitness \/ mutant = "stale_binding_witness"
        lower == EffectiveLower(mutant # "ignore_retired_through")
        identityExpiry == IF changedExpiry THEN ApprovedExpiry ELSE RecordedExpiry
        expires(at) == IF mutant = "expiry_equality" THEN at < lower ELSE at <= lower
        sourceInCut == state.claim \notin {"at_birth", "above_ceiling"} \/ mutant = "skip_source_cut"
    IN CASE state.claim = "unauthorized" -> "Unauthorized"
         [] ApprovedExpiry # RecordedExpiry /\ ~changedExpiry -> "Malformed"
         [] usableWitness /\ (expires(identityExpiry) \/ expires(RequestExpiry)) -> "Expired"
         [] ~usableWitness -> "AuthorityUnavailable"
         [] Closed \/ (BindingSourceClosed /\ mutant # "target_scope_only") -> "Closed"
         [] state.claim = "unproved" \/ ~state.sourceSuffix \/ ~sourceInCut -> "SourceUnproven"
         [] state.claim = "" -> "SourceUnproven"
         [] OTHER -> "Admit"

Enabled(op) ==
    /\ op \notin Ops
    /\ CASE op \in Closures -> TRUE
         [] op = "pin" -> ~Authorized
         [] op = "release" -> Pinned
         [] op = "freeze" -> Closed /\ (state.fence \/
                                        (Mutation = "beacon_only" /\ state.beacon))
         [] op = "restore" -> Frozen /\ ~Purged /\ Mutation # "refuse_dirty_restore"
         [] op = "rewalk" -> DirtyRestore
         [] op = "fork" -> ~Authorized /\ state.source
         [] op = "loss" -> "fork" \in Ops /\ ~Authorized /\ state.replacement
         [] op = "register-source" ->
               IF Scenario = "binding" THEN BindingVerdict(Mutation) = "Admit" /\ state.source
               ELSE ~Closed /\ ~Authorized /\ state.source
         [] op = "release-source" -> (Scenario = "source" /\ HolderReach)
                                  \/ (Scenario = "binding" /\ HolderReach /\ state.memberOutcome # "pending")
                                  \/ (Scenario = "custody" /\ state.source /\
                                      (state.replacement \/ Mutation = "release_first"))
         [] op = "raise-bound" -> TRUE
         [] op = "certify-binding" -> BindingSourceClosed /\ FreshBindingWitness /\
                                     state.keeperLower > RecordedExpiry /\ ~HolderReach
         [] op = "retire-binding" -> "certify-binding" \in Ops /\ FreshBindingWitness /\
                                    state.keeperLower > RecordedExpiry
         [] op = "prepare-catalog" ->
               state.stagedCatalog \in {"verified", "omitted"} /\ ~Authorized
         [] op = "publish-root" -> CatalogPrepared /\ ~CatalogReleased /\ ~Authorized
         [] op = "release-root" -> CatalogPrepared
         [] op = "close-range" -> state.writerFenced /\
                                 (~state.createPending \/ Mutation = "skip_allocation_gap")
         [] op = "authorize" ->
               IF Scenario = "publication" THEN
                   /\ (CheckedFloor \/ (Mutation = "floor_equality" /\ state.retirementFloor = 4))
                   /\ ~KnownCatalogProtects
                   /\ (RangeClosed \/ Mutation = "grant_without_watermark")
                   /\ (ProofReusable \/ (Mutation = "current_delta_only" /\ state.walkNext > 0))
               ELSE Closed /\ ~Reach /\ (~Pinned \/ Mutation = "omit_attachment")
                    /\ (Scenario = "purge" \/ ~state.source)
         [] op = "settle" -> state.destroyed /\
                            (state.output \/ Scenario \in {"custody", "source", "publication"}
                             \/ Mutation = "unverified_rewrite")
         [] op = "ship" -> ~Frozen \/ Mutation = "late_destination"
         [] op = "certify" ->
              /\ Frozen
              /\ CASE Scenario = "shipping" -> ReplicaCoverage \/
                     (Mutation = "late_destination" /\ "ship" \notin Ops /\ state.copied)
                   [] OTHER -> PhysicalCoverage
                            \/ (Mutation = "beacon_only" /\ state.beacon /\
                                state.output /\ "settle" \in Ops)
                            \/ (Mutation = "no_dirty_invalidation" /\ DirtyRestore /\
                                state.fence /\ state.pages = ExpectedPages /\
                                state.output /\ "settle" \in Ops)
                            \/ (Mutation = "missing_page" /\ state.fence /\
                                state.pages = {"unit", "exact"} /\ state.output /\
                                (~state.accepted \/ state.audited) /\ "settle" \in Ops)
                            \/ (Mutation = "unverified_rewrite" /\ state.fence /\
                                state.pages = ExpectedPages /\ ~DirtyRestore /\
                                (~state.accepted \/ state.audited) /\ "settle" \in Ops)
         [] op = "retire" -> Purged /\ state.expiry /\ ~Pinned
         [] OTHER -> FALSE

Begin(op) ==
    /\ Quorum /\ Enabled(op) /\ Attempt(op) \notin state.candidates
    /\ state' = [state EXCEPT !.candidates = @ \union {Attempt(op)}]

Prepare(r, a) ==
    /\ r \notin state.offline /\ a.revision > Len(state.journal)
    /\ a \notin state.prepared[r]
    /\ state' = [state EXCEPT !.prepared[r] = @ \union {a},
                   !.localTip[r] = IF @ = NoAttempt THEN a ELSE @]

Advance(a) ==
    /\ Quorum /\ a = Attempt(a.op) /\ Enabled(a.op)
    /\ \A r \in Regions : a \in state.prepared[r]
    /\ state' = [state EXCEPT !.journal = Append(@, a),
                   !.replacement = @ \/ a.op \in {"fork", "loss"},
                   !.source = @ /\ a.op # "release-source",
                   !.custodyGap = @ \/ (a.op = "release-source" /\
                                     Scenario = "custody" /\ ~state.replacement),
                   !.rootExposed = (@ \/ a.op = "publish-root") /\ a.op # "release-root",
                   !.coveringGrant = @ \/ (a.op = "authorize" /\ ProofReusable /\
                                          ~CatalogProtects),
                   !.grantAboveFloor = @ \/ (a.op = "authorize" /\ CheckedFloor),
                   !.guardedBinding = @ \/ (a.op = "register-source" /\
                                            BindingVerdict("none") = "Admit"),
                   !.retiredThrough =
                       IF a.op = "retire-binding" THEN EffectiveLower(TRUE) ELSE @]

Recover(a) ==
    /\ Quorum /\ (Won(a) \/ Lost(a))
    /\ a \notin state.recovered
    /\ state' = [state EXCEPT !.recovered = @ \union {a}]

Lose(r) ==
    /\ state.diskLost = {} /\ r \in Regions
    /\ state' = [state EXCEPT !.offline = {r}, !.diskLost = {r}]

Rejoin(r) ==
    /\ r \in state.offline /\ r \in state.diskLost
    /\ state' = [state EXCEPT !.offline = @ \ {r}, !.replaced = @ \union {r},
                   !.staleVote = Mutation = "reuse_voter"]

Readable ==
    IF Len(state.journal) = 0 THEN TRUE ELSE
        \E r \in Regions \ state.offline : state.journal[Len(state.journal)] \in state.prepared[r]

Visible ==
    /\ Quorum /\ Readable
    /\ (Mutation # "store_cas" \/ state.localTip["serving"] = state.localTip["recovery"])

ReadBasis(reader, r) ==
    /\ reader \in Readers /\ r \in Regions \ state.offline
    /\ Closed /\ ~Retired /\ reader \notin state.readers
    /\ (Visible \/ Mutation = "lease_read")
    /\ state' = [state EXCEPT !.readers = @ \union {reader},
                   !.leaked = @ \/
                       CASE Mutation = "store_read" -> state.localTip[r].op = "close-y"
                         [] Mutation = "lease_read" -> r # "serving" /\ "serving" \in state.offline
                         [] Mutation = "restore_old_head" -> reader = "key-home-restore"
                         [] OTHER -> FALSE]

Expire == ~state.expiry /\ state' = [state EXCEPT !.expiry = TRUE]
Seal == ~Closed /\ ~state.sealed /\ Quorum /\ Readable /\
        state' = [state EXCEPT !.sealed = TRUE]
AppendSealed == state.sealed /\ ~state.fence /\ ~state.accepted /\
               state' = [state EXCEPT !.accepted = TRUE]
Fence == Closed /\ state.expiry /\ ~state.fence /\
         state' = [state EXCEPT !.fence = TRUE]
Beacon == Closed /\ ~state.beacon /\ state' = [state EXCEPT !.beacon = TRUE]
InspectTail == state.fence /\ state.accepted /\ ~state.audited /\
               state' = [state EXCEPT !.audited = TRUE]
Visit(p) == Closed /\ p \notin state.pages /\
            state' = [state EXCEPT !.pages = @ \union {p}]
ReopenOutput == Authorized /\ ~state.output /\ state' = [state EXCEPT !.output = TRUE]
Destroy ==
    /\ Authorized /\ ~state.destroyed
    /\ (state.output \/ Scenario \in {"custody", "source"} \/ Mutation = "unverified_rewrite")
    /\ state' = [state EXCEPT !.destroyed = TRUE]

StageCatalog ==
    /\ state.stagedCatalog = "absent" /\ ~Authorized
    /\ state' = [state EXCEPT !.stagedCatalog =
                   IF Mutation = "omit_catalog_diff" THEN "omitted" ELSE "verified"]
ExposeEarly ==
    /\ Mutation = "split_root_publication" /\ CatalogProtects /\ ~state.rootExposed
    /\ state' = [state EXCEPT !.rootExposed = TRUE]
Walk ==
    /\ ~KnownCatalogProtects /\ state.walkNext <= Len(state.journal)
    /\ state' = [state EXCEPT !.walkNext = Len(state.journal) + 1,
                   !.rewalked = @ \/ (state.walkNext > 0 /\ ~ProofReusable)]
FenceAllocator == ~state.writerFenced /\ state' = [state EXCEPT !.writerFenced = TRUE]
ResolveCreate ==
    /\ state.writerFenced /\ state.createPending
    /\ state' = [state EXCEPT !.createPending = FALSE]
AdvanceFloor(floor) ==
    /\ floor > state.retirementFloor
    /\ state' = [state EXCEPT !.retirementFloor = floor]
AllocateReplacement ==
    /\ RangeClosed /\ Authorized /\ ~state.replacementAllocated
    /\ state' = [state EXCEPT !.replacementAllocated = TRUE]
ExecuteSegmentEffect ==
    /\ ~state.destroyed
    /\ (Authorized \/ (CheckedFloor /\ Mutation = "log_intent_deletes"))
    /\ state' = [state EXCEPT !.destroyed = TRUE,
                   !.destroyedGeneration =
                       IF state.replacementAllocated /\ Mutation = "reuse_locator" THEN 2 ELSE 1]

ChooseClaim(claim) ==
    /\ state.claim = ""
    /\ state' = [state EXCEPT !.claim = claim]
ReadBindingTime(lower) ==
    /\ Quorum /\ state.bindingWitnessNext # Len(state.journal) + 1
    /\ state' = [state EXCEPT !.keeperLower = lower, !.bindingWitnessNext = Len(state.journal) + 1]
SealOffHead ==
    /\ Mutation = "register_off_head" /\ ~HolderReach /\ state.memberOutcome = "pending"
    /\ BindingVerdict("none") = "Admit"
    /\ state' = [state EXCEPT !.memberOutcome = "accepted"]
SettleMemberAppend(outcome) ==
    /\ HolderReach /\ state.memberOutcome = "pending"
    /\ state' = [state EXCEPT !.memberOutcome = outcome]
LoseSourceSuffix ==
    /\ state.sourceSuffix /\ state.memberOutcome = "accepted"
    /\ state' = [state EXCEPT !.sourceSuffix = FALSE]
OpenHistoricalBinding ==
    /\ state.memberOutcome = "accepted" /\ ~state.historicalOpened
    /\ state' = [state EXCEPT !.historicalOpened = TRUE,
                   !.historicalVerified = "register-source" \in Ops /\
                      (Mutation # "open_live_source" \/ state.sourceSuffix)]
RefuseDirtyRestore ==
    /\ Mutation = "refuse_dirty_restore" /\ Frozen /\ ~Purged /\ ~state.refusedEligibleRestore
    /\ state' = [state EXCEPT !.refusedEligibleRestore = TRUE]

Copy ==
    /\ ~state.copied /\ (CanShip \/ (Mutation = "late_destination" /\ ~Frozen))
    /\ state' = [state EXCEPT !.copied = TRUE, !.lateCopy = Frozen]
EndShipment ==
    /\ CanShip
    /\ state' = [state EXCEPT !.shipmentEnded = TRUE]
SettleBucket(evidence) ==
    /\ state.expiry /\ state.shipmentEnded /\ evidence \notin state.bucket
    /\ state' = [state EXCEPT !.bucket = @ \union {evidence}]

Next ==
    \/ \E op \in Protocol : Begin(op)
    \/ \E a \in state.candidates :
         Advance(a) \/ Recover(a) \/ (\E r \in Regions : Prepare(r, a))
    \/ Scenario = "journal" /\
         (\E r \in Regions : Lose(r) \/ Rejoin(r) \/ (\E reader \in Readers : ReadBasis(reader, r)))
    \/ Scenario \in {"purge", "shipping"} /\ (Expire \/ Fence)
    \/ Scenario = "purge" /\
         (Seal \/ AppendSealed \/ Beacon \/ InspectTail \/ ReopenOutput \/
          RefuseDirtyRestore \/ (\E p \in ExpectedPages : Visit(p)))
    \/ Scenario \in {"purge", "custody", "source"} /\ Destroy
    \/ Scenario = "publication" /\
         (StageCatalog \/ ExposeEarly \/ Walk \/ FenceAllocator \/ ResolveCreate \/
          AllocateReplacement \/ ExecuteSegmentEffect \/
          (\E floor \in {4, 5} : AdvanceFloor(floor)))
    \/ Scenario = "binding" /\
         (SealOffHead \/ LoseSourceSuffix \/ OpenHistoricalBinding \/
          (\E claim \in BindingClaims : ChooseClaim(claim)) \/
          (\E lower \in {2, 3, 4} : ReadBindingTime(lower)) \/
          (\E outcome \in {"accepted", "fenced"} : SettleMemberAppend(outcome)))
    \/ Scenario = "shipping" /\
         (Copy \/ EndShipment \/ (\E evidence \in BucketEvidence : SettleBucket(evidence)))

Spec == Init /\ [][Next]_state

ExactAdvances ==
    \A i \in DOMAIN state.journal :
        LET a == state.journal[i] IN
            a.revision = i /\ (\A r \in Regions : a \in state.prepared[r])
ExactRecovery == \A a \in state.recovered : Won(a) \/ Lost(a)
WitnessSelectedVisibility == ~Quorum \/ Readable
StorePointersDoNotBlock == Len(state.journal) > 0 /\ Quorum /\ Readable => Visible
MaskSurvives == ~state.leaked
VoteIdentitySurvives == ~state.staleVote
PinSurvives == state.destroyed => ~Pinned
ContinuousCustody == ~state.custodyGap
SourceSurvives == state.destroyed => ~Reach
EligibleRestoreProceeds == ~state.refusedEligibleRestore
CompletePurge == Scenario = "purge" /\ Purged => PhysicalCoverage /\ ~Pinned
CompleteReplica == Scenario = "shipping" /\ Purged => ReplicaCoverage
NoUnregisteredCopy == Purged /\ Scenario = "shipping" /\ state.copied => "ship" \in Ops
RetirementFollowsPurge == Retired => Purged /\ state.expiry

CatalogDiffVerified == CatalogPrepared => state.stagedCatalog = "verified"
AtomicRootPublication == state.rootExposed = RootPublished
AuthorizationCoversChain == Scenario = "publication" /\ Authorized => state.coveringGrant
WatermarkClosesContiguousRange == RangeClosed => state.writerFenced /\ ~state.createPending
GrantAfterWatermark == Scenario = "publication" /\ Authorized =>
    \A i \in DOMAIN state.journal : state.journal[i].op = "authorize" =>
        \E j \in 1..(i - 1) : state.journal[j].op = "close-range"
SegmentEffectsRequireFamilyGrant == Scenario = "publication" /\ state.destroyed => Authorized
GrantBelowFloor == Scenario = "publication" /\ Authorized => state.grantAboveFloor
ExactPhysicalPredecessor == state.destroyedGeneration \in {0, 1}
GuardedBindingAdmission == Scenario = "binding" /\ "register-source" \in Ops => state.guardedBinding
SourceUseRecorded == state.memberOutcome = "accepted" => "register-source" \in Ops
HistoricalProofSurvives == state.historicalOpened => state.historicalVerified

(* A lost or ambiguous reply converges once a successor is journaled and quorum remains. *)
RecoverOutcomes == \E a \in state.candidates : Recover(a)
RecoverySpec == Spec /\ WF_state(RecoverOutcomes)
Recoverable(a) == (Won(a) \/ Lost(a)) /\ a \notin state.recovered /\ Quorum
RecoveryProgress == \A op \in Protocol, revision \in 1..Cardinality(Protocol) :
    LET a == [op |-> op, revision |-> revision] IN
        (a \in state.candidates /\ Recoverable(a)) ~> (a \in state.recovered \/ ~Quorum)

(* Negating these reachability predicates registers positive-path witnesses in the case runner. *)
NoCompetingRetry ==
    ~(\E a, b \in state.recovered : a.revision = b.revision /\ Won(a) /\ Lost(b))
NoDirtyRestoreCompletion == ~(Purged /\ "rewalk" \in Ops /\ state.accepted /\ state.audited)
NoLateShipmentCompletion == ~(Purged /\ state.lateCopy /\ "ship" \in Ops)
NoRewalkAndExactSettlement ==
    ~("settle" \in Ops /\ state.replacementAllocated /\ state.rewalked /\ state.coveringGrant)
NoHistoricalBindingAfterSourceLoss ==
    ~(state.historicalOpened /\ state.historicalVerified /\ ~state.sourceSuffix /\ "release-source" \in Ops)

=============================================================================
