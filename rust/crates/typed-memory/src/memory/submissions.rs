//! Orders and publishes embedded submissions with the held family state.

use super::*;
use super::erase_turn::EraseTurn;
use super::submissions_step;
#[path = "submissions_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submissions_w29_step;
use rtdb_typed::{generation_floor::GenerationLease, submit::PreparedSubmission};

/// The stamp orders writes and tests commit windows. Only the witnessed
/// lower bound closes a bounded retry key. With no witness the caller is
/// driving an explicitly logical fixture by its supplied stamp.
#[derive(Clone, Copy)]
pub(crate) struct SubmissionTime {
    pub(crate) stamp: Timestamp,
    pub(crate) lower: Timestamp,
}

impl SubmitOrder {
    pub(crate) fn unticketed(self) -> Result<Evidence, Refusal> {
        match self {
            SubmitOrder::Settled(evidence) => Ok(evidence),
            SubmitOrder::RecordedRefusal { cause, .. } => Ok(Evidence::Refused(cause)),
            SubmitOrder::Refused(cause) | SubmitOrder::Conflict { refusal: cause, .. } => Err(cause),
            SubmitOrder::Deferred { until } => Err(Refusal::ReservationDeferred { until }),
            SubmitOrder::ReservationRefused(_) => unreachable!("an attempt without a ticket needs no reservation"),
        }
    }
}

/// The footprint that `predicate` names by itself, its literal union before its own text.
fn literal_footprint(predicate: &Predicate) -> Option<reservation::Footprint> {
    let resolved = predicate.literal_union();
    submissions_w29_step::names_footprint(resolved.is_some(), predicate.has_membership())
        .then(|| reservation::Footprint::Predicate(resolved.unwrap_or_else(|| predicate.clone())))
}

/// What the judge says of a fresh request, before anything of it is installed.
enum Fresh<'s> {
    /// It takes no position.
    Validated(Evidence),
    Append {
        decided: Box<DecidedSubmit>,
        advance: rtdb_value::epochs::StructuralMask,
        reflected: Cow<'s, CarryBook>,
        erased: BTreeSet<UnitDigest>,
    },
}

/// The answer of the judge, what its fingerprint was taken over, and what it read.
struct Verdict {
    resolution: Resolution,
    identity: Option<decided::Identity>,
    read_units: BTreeSet<UnitDigest>,
    folded: Folded,
}

/// Reads into `view` what the judge names as unread, or gives its answer.
fn read_unread<'a>(
    verdict: Result<Resolution, Refusal>, view: &mut PredecessorView<'a>, request: &'a Submit, visibility: &DecisionVisibility,
) -> Result<Option<Resolution>, Refusal> {
    match verdict {
        Err(Refusal::ArmObservationsUnread(branch)) => view.observe_arm(request, branch),
        Err(Refusal::DescendantBindingUnread { bindings, .. }) => view.prove_bindings(&bindings, visibility)?,
        verdict => return verdict.map(Some),
    }
    Ok(None)
}

impl MemoryDatabase {
    /// Applies the hosted binding proposal horizon at each local commit.
    /// Forks inherit the window, and restoring a retained cut leaves the window in force.
    pub fn with_binding_proposal_window(
        mut self, witness_window: std::time::Duration, max_skew: std::time::Duration,
    ) -> Self {
        self.binding_proposal_window = Some((witness_window, max_skew));
        self
    }

    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp) -> Result<Evidence, Refusal> {
        self.submit_ordered(request, principal, visibility, time, &reservation::Order::default()).unticketed()
    }

    pub(crate) fn submission_time(
        &self, stamp: Timestamp, incoming: Option<rtdb_value::lapse::WitnessedLower>,
    ) -> SubmissionTime {
        let lower = submissions_step::submission_lower(
            stamp.0, self.retention.witnessed_lower().map(|t| t.0), incoming.map(|t| t.as_micros()),
        );
        SubmissionTime { stamp, lower: Timestamp(lower) }
    }

    /// Probe under the same exclusive ordering owner as submit. The optional
    /// lower bound is the incoming witness, never an assigned future commit time.
    /// A retained key must still pass SubmitJudge's comparison and redaction.
    pub fn retry_route(
        &self, principal: Digest, key: &rtdb_value::retry_identity::RetryIdentity, witnessed: Option<Timestamp>,
    ) -> RetryRoute {
        let expired = key.expired(self.retention.witnessed_lower().max(witnessed));
        retry_route(expired, !expired && self.receipts.contains_key(&rtdb_typed::submit::receipt_key(&principal, key)))
    }

    pub fn with_reservation_limits(mut self, limits: reservation::Limits) -> Self {
        self.reservation_limits = Some(limits);
        self
    }

    /// Acquires a turn before the next attempt reads, using the caller's most recent conflict evidence.
    pub fn reserve_after_conflict(
        &mut self, previous: AfterConflict,
        now: Timestamp, deadline: Timestamp,
    ) -> Result<reservation::Grant, reservation::Refusal> {
        self.publication.require_standalone().map_err(|_| reservation::Refusal::InvalidTicket)?;
        match submissions_step::reserve_member_admitted(self.member.is_some(), self.reservation_limits.is_some()) {
            submissions_step::ReserveGateVerdict::InvalidTicket => return Err(reservation::Refusal::InvalidTicket),
            submissions_step::ReserveGateVerdict::Disabled => return Err(reservation::Refusal::Disabled),
            submissions_step::ReserveGateVerdict::Allowed => {}
        }
        let limits = self.reservation_limits.expect("checked reservation limits");
        let footprint = previous.footprint()?;
        if footprint.iter().any(|entry| {
            let predicate = entry.predicate();
            self.state.tables.get(&predicate.table).is_none_or(|table| predicate.check_read(&table.def.def).is_err())
        }) {
            return Err(reservation::Refusal::InvalidFootprint);
        }
        self.reservations.reserve(self.id, self.state.incarnation, previous, now, deadline, limits)
    }

    fn reservation_footprint(&self, submit: &Submit, failed: usize, scope: &ReaderScope) -> Result<Vec<reservation::Footprint>, reservation::Refusal> {
        use reservation::{Footprint, Refusal::InvalidFootprint};
        let invalid = |_| InvalidFootprint;
        if !submissions_step::guard_count_within_envelope(
            submit.all_guards().count(), rtdb_typed::submit::SUBMIT_ENVELOPE.max_guards as usize,
        ) {
            return Err(InvalidFootprint);
        }
        submit.conflict_guards(failed).map(|guard| match guard {
            Guard::Unchanged { predicate, .. } | Guard::Absent { predicate } => {
                literal_footprint(predicate).ok_or(InvalidFootprint)
            }
            Guard::Global { .. } => Err(InvalidFootprint),
            Guard::Witnessed { sealed } => {
                let witness = self.open_witness(sealed).map_err(invalid)?;
                witness.check_context(self.id, self.state.incarnation, scope).map_err(invalid)?;
                self.retained(witness.cut().basis.position()).map_err(invalid)?;
                Ok(Footprint::Signed { predicate: witness.selection().predicate(), dependency: witness.footprint().clone() })
            }
            Guard::Answer { sealed, recipe } => {
                let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
                let answer = self.open_recorded_answer(sealed, recipe, &erased).map_err(invalid)?;
                let witness = answer.witness();
                witness.check_context(self.id, self.state.incarnation, scope).map_err(invalid)?;
                self.retained(witness.cut().basis.position()).map_err(invalid)?;
                Ok(Footprint::Signed { predicate: answer.query().predicate.clone(), dependency: witness.footprint().clone() })
            }
        }).collect()
    }

    /// A deferred decision has no effects. The owner may order it again after the earlier turn ends or lapses.
    pub fn submit_ordered(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        order: &reservation::Order<'_>,
    ) -> SubmitOrder {
        self.submit_ordered_with_erasure(request, principal, visibility, time, order, None, None)
    }

    /// Order the submit with erasure-family evidence bound to its retained receipt.
    /// A generation lease admits new nonheld generation units at the ordered time.
    pub fn submit_ordered_with_erasure(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        order: &reservation::Order<'_>, cover: Option<u64>, lease: Option<&GenerationLease>,
    ) -> SubmitOrder {
        self.submit_ordered_with_epochs(request, principal, visibility, time, order, cover, lease, None)
            .expect("an unconditional decision cannot refuse an epoch")
    }

    pub(crate) fn prepare_order<'a>(
        &self, request: &'a Submit, principal: Digest, at: SubmissionTime, expects_epochs: bool,
    ) -> Result<PreparedSubmission<'a>, Refusal> {
        let retained = match self.retry_route(principal, &request.retry_key, Some(at.lower)) {
            RetryRoute::Expired => return Err(Refusal::KeyExpired),
            RetryRoute::Retained => true,
            RetryRoute::Fresh => false,
        };
        request.prepare_local(expects_epochs, retained)
            .ok_or(Refusal::Unsupported { feature: "local submission envelope".into() })
    }

    /// The exclusive ordering owner checks a fresh decision before spending a reservation or judging any guard.
    pub fn submit_ordered_with_epochs(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        order: &reservation::Order<'_>, cover: Option<u64>, lease: Option<&GenerationLease>,
        epochs: Option<&rtdb_value::epochs::EpochExpectation>,
    ) -> Result<SubmitOrder, rtdb_value::epochs::EpochRefusal> {
        if self.publication.require_standalone().is_err() {
            return Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
        }
        let at = self.submission_time(time, None);
        let prepared = match self.prepare_order(request, principal, at, epochs.is_some()) {
            Ok(prepared) => prepared,
            Err(reason) => return Ok(SubmitOrder::Refused(reason)),
        };
        let (answer, _) = self.submit_ordered_recording(
            &prepared, principal, visibility, at, order, cover, lease, epochs,
        )?;
        Ok(answer.submitted(prepared.ordinals()).unwrap_or(SubmitOrder::Refused(Refusal::EvidenceUnavailable)))
    }

    /// On a durable path only the journal orders a detached proposal.
    /// On a volatile path ordering installs the decision in the shared family.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_ordered_recording(
        &mut self, prepared: &PreparedSubmission<'_>, principal: Digest, visibility: &DecisionVisibility, at: SubmissionTime,
        order: &reservation::Order<'_>, cover: Option<u64>, lease: Option<&GenerationLease>,
        epochs: Option<&rtdb_value::epochs::EpochExpectation>,
    ) -> Result<(SubmitOrder, Option<DecidedSubmit>), rtdb_value::epochs::EpochRefusal> {
        let unrecorded = |answer| Ok((answer, None));
        if self.check_fault("submit").is_err() {
            return unrecorded(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
        }
        let request = prepared.request();
        let time = at.stamp;
        let route = self.retry_route(principal, &request.retry_key, Some(at.lower));
        if rtdb_effects::buggify!("typed_memory.submissions.recheck_retry_route", 150_000) {
            let recheck = self.retry_route(principal, &request.retry_key, Some(at.lower));
            debug_assert_eq!(route, recheck);
        }
        match route {
            RetryRoute::Expired => return unrecorded(SubmitOrder::Refused(Refusal::KeyExpired)),
            RetryRoute::Retained => return unrecorded(self.replay_ordered(request, principal, cover)),
            RetryRoute::Fresh => {}
        }
        if !prepared.admits_fresh(epochs.is_some()) {
            return unrecorded(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
        }
        if self.require_submit_scope(request).is_ok() && self.resolve_before_write(time).is_err() {
            return unrecorded(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
        }
        if let Some(expected) = epochs {
            if let Err(reason) = self.require_submit_scope(request) {
                return unrecorded(SubmitOrder::Refused(reason));
            }
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            if !family.open(id) { return unrecorded(SubmitOrder::Refused(Refusal::EvidenceUnavailable)); }
            self.state.epochs.require(expected, family.independent(id))?;
        }
        let turn = match self.reservations.admit(self.id, principal, order.attempt, time) {
            Ok(turn) => turn,
            Err(refusal) => return unrecorded(SubmitOrder::ReservationRefused(refusal)),
        };
        let decided = self.decide_ordered(request, principal, visibility, at, turn, cover, lease);
        let answer = match decided {
            Ok(OrderedDecision::Decided(decided)) => {
                self.reservations.finish(turn);
                return Ok((decided.answer(), Some(*decided)));
            }
            Ok(OrderedDecision::Settled(evidence)) => SubmitOrder::Settled(evidence),
            Ok(OrderedDecision::Deferred { until }) => return unrecorded(SubmitOrder::Deferred { until }),
            Err(refusal @ Refusal::AssertFailed { guard, .. }) => SubmitOrder::Conflict {
                refusal, previous: AfterConflict::new(
                    self.id, principal, self.state.incarnation,
                    self.reservation_footprint(request, guard, visibility.read_scope()),
                ),
            },
            Err(refusal) => SubmitOrder::Refused(refusal),
        };
        self.reservations.finish(turn);
        unrecorded(answer)
    }

    /// The request names this database and nothing that this engine lacks. A retry answers to it as a fresh decision does.
    fn require_submit_scope(&self, request: &Submit) -> Result<(), Refusal> {
        if let Some(mutation) = request.all_ops().position(|op| matches!(op, Mutation::Fence(_) | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_))) {
            return Err(Refusal::InvalidMutation { mutation });
        }
        if self.member.is_none() { return Err(Refusal::EvidenceUnavailable); }
        let head = self.head_at(self.head, self.state.time);
        if !submissions_step::submit_database_matches(request.database_id == head.cut.log.bytes()) {
            return Err(Refusal::HistoryRegressed { head });
        }
        Ok(())
    }

    fn normalized_submit(request: &Submit) -> Option<Submit> {
        request.all_guards().filter_map(Guard::predicate).any(Predicate::has_membership).then(|| {
            let mut request = request.clone();
            request.resolve_literal_unions();
            request
        })
    }

    fn retained_receipt(
        &self, principal: &Digest, key: &rtdb_value::retry_identity::RetryIdentity,
        family: &purge::Family, erased: &BTreeSet<UnitDigest>,
    ) -> Option<RetainedReceipt<&Recorded>> {
        self.receipts.get(&rtdb_typed::submit::receipt_key(principal, key)).map(|receipt| {
            receipt.read(erased, |folded, since| family.reached_since(DatabaseId(self.id), folded, since))
        })
    }

    /// The hosted retry_adapter also compares an occupied slot before building
    /// a fresh predecessor. A redacted receipt never evaluates the fingerprint.
    pub(super) fn replay_ordered(
        &self, request: &Submit, principal: Digest, cover: Option<u64>,
    ) -> SubmitOrder {
        if let Err(reason) = self.require_submit_scope(request) { return SubmitOrder::Refused(reason); }
        let family = self.erasures.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        if !family.open(id) { return SubmitOrder::Refused(Refusal::EvidenceUnavailable); }
        let erased = family.closed_units(id);
        let retained = self.retained_receipt(&principal, &request.retry_key, &family, &erased);
        match SubmitJudge::compare_receipt(retained, None, || {
            let normalized = Self::normalized_submit(request);
            fingerprint(normalized.as_ref().unwrap_or(request), cover)
        }).map(|selected| selected.cloned()) {
            Ok(Some(rtdb_typed::submit::Recorded::Refused { head, cause })) => SubmitOrder::RecordedRefusal { head, cause },
            Ok(Some(recorded)) => SubmitOrder::Settled(recorded.into()),
            Ok(None) => SubmitOrder::Refused(Refusal::EvidenceUnavailable),
            Err(reason) => SubmitOrder::Refused(reason),
        }
    }

    /// Decides `request` and settles the history pins armed on it from the answer, as the hosted register does
    /// (RTDB.Core.PinSettlement): the primary arm records its placements and frees the recorded pins it releases.
    /// An alternative or recorded refusal frees its placements. A definite refusal with no receipt also fences its key, so no later
    /// attempt under it applies while a freed placement would still hold. A fenced key is refused fresh. A deferral, or
    /// an unrecorded refusal that leaves prior use of the key unknown, settles nothing.
    fn classify_pin_settlement(decided: &Result<OrderedDecision, Refusal>) -> submissions_step::PinSettlementAction {
        let is_decided = matches!(decided, Ok(OrderedDecision::Decided(_)));
        let is_primary = matches!(decided, Ok(OrderedDecision::Decided(d)) if d.branch() == Some(rtdb_typed::submit::Branch::Primary));
        let is_deferred = matches!(decided, Ok(OrderedDecision::Deferred { .. }));
        let prior_unknown = matches!(decided, Ok(OrderedDecision::Settled(e)) if e.prior_use_unknown());
        submissions_step::pin_settlement_outcome(is_decided, is_primary, is_deferred, prior_unknown)
    }

    fn decide_ordered(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, at: SubmissionTime,
        turn: Option<u64>, cover: Option<u64>, lease: Option<&GenerationLease>,
    ) -> Result<OrderedDecision, Refusal> {
        if !self.retention.has_settlements() {
            return self.decide_unsettled(request, principal, visibility, at, turn, cover, lease);
        }
        self.check_pin_fence(&principal, &request.retry_key, request.within)?;
        let decided = self.decide_unsettled(request, principal, visibility, at, turn, cover, lease);
        match Self::classify_pin_settlement(&decided) {
            submissions_step::PinSettlementAction::SettlePrimary => self.settle_pins(&principal, &request.retry_key, true),
            submissions_step::PinSettlementAction::SettleNonPrimary => self.settle_pins(&principal, &request.retry_key, false),
            submissions_step::PinSettlementAction::RefuseRequest => self.refuse_pin_request(&principal, &request.retry_key),
            submissions_step::PinSettlementAction::NoOp => {}
        }
        decided
    }

    #[allow(clippy::too_many_arguments)]
    fn decide_unsettled(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, at: SubmissionTime,
        turn: Option<u64>, cover: Option<u64>, lease: Option<&GenerationLease>,
    ) -> Result<OrderedDecision, Refusal> {
        self.require_admission(request, visibility)?;
        let normalized = Self::normalized_submit(request);
        let request = normalized.as_ref().unwrap_or(request);
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        let (decided, advance, reflected, erased) = match self.judge_fresh(request, principal, visibility, at, cover, lease, &family)? {
            Fresh::Validated(evidence) => return Ok(OrderedDecision::Settled(evidence)),
            Fresh::Append { decided, advance, reflected, erased } => (decided, advance, reflected, erased),
        };
        let (state, effects) = self.stage(&decided, &advance, reflected, &erased)?;
        let check = self.reservations.check(turn);
        let mut occupied = BTreeSet::new();
        for probe in check.occupancy_probes(&effects.delta) {
            if self.state.retains_occupancy(probe, self.head, &erased).map_err(|_| Refusal::EvidenceUnavailable)? {
                occupied.insert(probe);
            }
        }
        if let Some(until) = check.defer_with_occupancy(&effects.changes, &effects.delta, &occupied) {
            return Ok(OrderedDecision::Deferred { until });
        }
        self.commit(&decided, state, effects, &mut family, &erased)?;
        Ok(OrderedDecision::Decided(decided))
    }

    /// Refuses a request that this engine takes from nobody, or not from this caller. No row is read before that.
    fn require_admission(&self, request: &Submit, visibility: &DecisionVisibility) -> Result<(), Refusal> {
        self.require_submit_scope(request)?;
        request.require_reaction_admission(false).map_err(|error| Refusal::Reaction(Box::new(error)))?;
        // The right comes before any row is read, so a refusal for it tells nothing of one.
        if request.has_reaction_edits() {
            require_read_scope(Some(visibility.read_scope())).map_err(|error| Refusal::Reaction(Box::new(error)))?;
        }
        if !submissions_step::unlabelled_write_admitted(request.admits_unlabelled_writes(visibility)) { return Err(Refusal::Unauthorized); }
        Ok(())
    }

    /// Judges an admitted request over the erases that `family` holds now. Nothing of this member changes.
    #[allow(clippy::too_many_arguments)]
    fn judge_fresh(
        &self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, at: SubmissionTime,
        cover: Option<u64>, lease: Option<&GenerationLease>, family: &purge::Family,
    ) -> Result<Fresh<'_>, Refusal> {
        let id = DatabaseId(self.id);
        if !family.open(id) { return Err(Refusal::EvidenceUnavailable); }
        // `resolve_before_write` ran under an earlier hold of this ledger, so an erase may have been issued since.
        self.require_erase_turn(family, at.stamp)?;
        let erased = family.closed_units(id);
        let reflected = self.reflected_carries(family)?;
        let Verdict { resolution, identity, read_units, folded } =
            self.judge_over(request, principal, visibility, at, cover, lease, (family, &erased, &reflected))?;
        let prepared = match resolution {
            // Occupied keys returned before the turn. No other task can fill this slot.
            Resolution::Replay(_) => return Err(Refusal::EvidenceUnavailable),
            Resolution::Validated { head, branch } => return Ok(Fresh::Validated(Evidence::Validated { head, branch, fences: None })),
            Resolution::Append(prepared) => prepared,
        };
        let head = self.head_at(prepared.position().0, Some(prepared.time()));
        let identity = identity.ok_or(Refusal::EvidenceUnavailable)?;
        let decided = DecidedSubmit::of(self.state.ancestry, principal, request, identity, cover, head, prepared, read_units, folded)?;
        let advance = self.admitted_advance(request, &decided, &erased)?;
        Ok(Fresh::Append { decided: Box::new(decided), advance, reflected, erased })
    }

    /// The carries of this member with the erases of its lineage taken into account.
    fn reflected_carries(&self, family: &purge::Family) -> Result<Cow<'_, CarryBook>, Refusal> {
        let force_reflect = rtdb_effects::buggify!("typed_memory.submissions.force_reflect_carries", 150_000);
        let reflected = family.reflect(DatabaseId(self.id), &self.state).map_err(|_| Refusal::EvidenceUnavailable)?;
        Ok(if force_reflect { Cow::Owned(reflected.into_owned()) } else { reflected })
    }

    /// Asks the judge until it has read what its answer needs.
    #[allow(clippy::too_many_arguments)]
    fn judge_over(
        &self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, at: SubmissionTime,
        cover: Option<u64>, lease: Option<&GenerationLease>,
        (family, erased, reflected): (&purge::Family, &BTreeSet<UnitDigest>, &CarryBook),
    ) -> Result<Verdict, Refusal> {
        let time = at.stamp;
        let binding_time = rtdb_typed::erase::binding::BindingTime::new(
            self.retention.witnessed_lower(),
            self.binding_proposal_window.map(|(window, skew)| (time, window, skew)),
        );
        let mut view = PredecessorView::new(self, reflected, request, erased, family, visibility, binding_time, principal, time)?;
        let admitted = rtdb_typed::client_write::admit(principal, request)?;
        // The judge takes the fingerprint before it decides, and the record keeps what it was taken over.
        let identity = std::cell::OnceCell::new();
        let resolution = loop {
            let verdict = SubmitJudge::judge_at_with_fences(
                &view, visibility, admitted, at.lower, |request| {
                    if identity.get().is_none() { let _ = identity.set(decided::Identity::of(request)?); }
                    identity.get().ok_or(Refusal::EvidenceUnavailable)?.fingerprint(cover)
                },
                |previous| {
                    if let Some(previous) = previous && time.0 <= previous {
                        return Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(previous) });
                    }
                    Ok(time)
                },
                None, None, lease.and_then(|lease| lease.at(time)), || Ok(()),
            );
            if let Some(resolution) = read_unread(verdict, &mut view, request, visibility)? { break resolution; }
        };
        let (read_units, folded) = view.into_dependencies();
        Ok(Verdict { resolution, identity: identity.into_inner(), read_units, folded })
    }

    /// Admits the lanes and the definitions of a decision, and says which epochs it advances.
    fn admitted_advance(
        &self, request: &Submit, decided: &DecidedSubmit, erased: &BTreeSet<UnitDigest>,
    ) -> Result<rtdb_value::epochs::StructuralMask, Refusal> {
        let incompatible = |table: TableName| {
            decided.branch().and_then(|branch| request.incompatible_definition(branch, &table)).expect("a refused definition was submitted")
        };
        self.require_retained_lanes(&decided.arm.reactions).map_err(|error| Refusal::Reaction(Box::new(error)))?;
        self.state.admit_declarations(decided.applied_writes(), erased).map_err(&incompatible)?;
        self.state.structural_change(decided.applied_writes(), decided.erases()).map_err(&incompatible)
    }

    /// Refuses a write with no room after the erases this member owes.
    pub(super) fn require_erase_turn(&self, family: &purge::Family, time: Timestamp) -> Result<(), Refusal> {
        match self.erase_turn(family, time) {
            EraseTurn::Settled => Ok(()),
            EraseTurn::At(at) | EraseTurn::NoRoom(at) => Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(at) }),
        }
    }

    pub(super) fn next_cut(&self, time: Timestamp) -> Result<u64> {
        submissions_step::next_cut_position(self.head, self.state.time.map(|t| t.0), time.0).ok_or_else(|| {
            let kind = Kind::Incorrect(IncorrectKind::Invalid);
            Anomaly::from_code(kind.code(), "The new memory cut must advance both position and time")
        })
    }

    /// Mirror a hosted control entry between typed commits in differential tests.
    #[cfg(feature = "test-support")]
    pub fn replay_control(&mut self, cut: TimedCut) {
        self.publication.require_standalone().expect("standalone differential fixture");
        assert_eq!(cut.basis, Cut::new(self.id, self.head + 1));
        assert!(self.state.time.is_none_or(|last| cut.system_time >= last));
        self.publish_control(cut.basis.position(), cut.system_time);
    }

    pub(super) fn publish_control(&mut self, position: u64, time: Timestamp) {
        let mut state = self.state.as_ref().clone();
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
        state.end_shown_erased(time, &erased);
        state.time = Some(time);
        self.publish(position, state, Effects::default(), &ancestry::Step::Control);
    }

    pub(super) fn publish(&mut self, position: u64, mut state: State, effects: Effects, step: &ancestry::Step<'_>) {
        state.ancestry = self.state.ancestry.after(&self.key, &self.id, position, state.time, step);
        let Effects { delta, expiry_transfers, changes, erased, mut feed, named_globals, .. } = effects;
        for key in named_globals {
            self.named_global_history.entry(key).or_default().insert(Version(position));
        }
        sort_feed(&mut feed);
        self.keyed_history.record(position, &feed, &self.row_iids);
        self.head = position;
        self.state = Arc::new(state);
        self.history.insert(position, Arc::new(Entry { state: Arc::clone(&self.state), delta, expiry_transfers, changes, erased, feed: Arc::new(feed) }));
        self.remember_cut(position);
    }

    fn remember_cut(&self, position: u64) {
        if let Some(member) = &self.member {
            member.remember(position, &self.history[&position]);
        }
    }
}

impl MemoryDatabase {
    pub fn procedure_epoch(&self) -> u64 { self.state.incarnation }

    pub fn exec_procedure(
        &mut self, registry: &rtdb_typed::procedure::Registry, call: rtdb_typed::procedure::ExecProcedure,
        principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
    ) -> Result<Result<Evidence, Refusal>, rtdb_typed::procedure::Refusal> {
        if !submissions_step::procedure_epoch_matches(call.epoch, self.procedure_epoch()) {
            return Err(rtdb_typed::procedure::Refusal::Epoch);
        }
        let submit = registry.bind(call)?;
        Ok(self.submit(&submit, principal, visibility, time))
    }
}
