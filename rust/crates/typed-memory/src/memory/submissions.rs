//! Orders and publishes embedded submissions with the held family state.

use super::*;
use super::erase_turn::EraseTurn;
use rtdb_typed::generation_floor::{GenerationFloors, GenerationLease};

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
        match self.submit_ordered(request, principal, visibility, time, &reservation::Order::default()) {
            SubmitOrder::Settled(evidence) => Ok(evidence),
            SubmitOrder::RecordedRefusal { cause, .. } => Ok(Evidence::Refused(cause)),
            SubmitOrder::Refused(cause) | SubmitOrder::Conflict { refusal: cause, .. } => Err(cause),
            SubmitOrder::Deferred { until } => Err(Refusal::ReservationDeferred { until }),
            SubmitOrder::ReservationRefused(_) => unreachable!("an attempt without a ticket needs no reservation"),
        }
    }

    /// Probe under the same exclusive ordering owner as submit. The optional
    /// lower bound is the incoming witness, never an assigned future commit time.
    /// A retained key must still pass SubmitJudge's comparison and redaction.
    pub fn retry_route(
        &self, principal: Digest, key: &rtdb_value::retry_identity::RetryIdentity, witnessed: Option<Timestamp>,
    ) -> RetryRoute {
        let expired = key.expired(self.retention.witnessed_lower().max(witnessed));
        retry_route(expired, !expired && self.receipts.contains_key(&(principal, key.clone())))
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
        if self.member.is_none() { return Err(reservation::Refusal::InvalidTicket); }
        let limits = self.reservation_limits.ok_or(reservation::Refusal::Disabled)?;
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
        if submit.all_guards().count() > rtdb_typed::submit::SUBMIT_ENVELOPE.max_guards as usize {
            return Err(InvalidFootprint);
        }
        submit.conflict_guards(failed).map(|guard| match guard {
            Guard::Unchanged { predicate, .. } | Guard::Absent { predicate } => {
                if let Some(resolved) = predicate.literal_union() { return Ok(Footprint::Predicate(resolved)); }
                if predicate.has_membership() { return Err(InvalidFootprint); }
                Ok(Footprint::Predicate(predicate.clone()))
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

    /// The exclusive ordering owner checks a fresh decision before spending a reservation or judging any guard.
    pub fn submit_ordered_with_epochs(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        order: &reservation::Order<'_>, cover: Option<u64>, lease: Option<&GenerationLease>,
        epochs: Option<&rtdb_value::epochs::EpochExpectation>,
    ) -> Result<SubmitOrder, rtdb_value::epochs::EpochRefusal> {
        if self.check_fault("submit").is_err() {
            return Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
        }
        let route = self.retry_route(principal, &request.retry_key, None);
        if rtdb_effects::buggify!("typed_memory.submissions.recheck_retry_route", 150_000) {
            let recheck = self.retry_route(principal, &request.retry_key, None);
            debug_assert_eq!(route, recheck);
        }
        match route {
            RetryRoute::Expired => return Ok(SubmitOrder::Refused(Refusal::KeyExpired)),
            RetryRoute::Retained => return Ok(self.replay_ordered(request, principal, visibility, cover)),
            RetryRoute::Fresh => {}
        }
        if self.require_submit_scope(request, visibility).is_ok() && self.resolve_before_write(time).is_err() {
            return Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
        }
        if let Some(expected) = epochs {
            if let Err(reason) = self.require_submit_scope(request, visibility) {
                return Ok(SubmitOrder::Refused(reason));
            }
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            if !family.open(id) { return Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable)); }
            self.state.epochs.require(expected, family.independent(id))?;
        }
        let turn = match self.reservations.admit(self.id, principal, order.attempt, time) {
            Ok(turn) => turn,
            Err(refusal) => return Ok(SubmitOrder::ReservationRefused(refusal)),
        };
        let decided = self.decide_ordered(request, principal, visibility, time, turn, cover, lease);
        let answer = match decided {
            Ok(OrderedDecision::RecordedRefusal { head, cause }) => SubmitOrder::RecordedRefusal { head, cause },
            Ok(OrderedDecision::Settled(evidence)) => SubmitOrder::Settled(evidence),
            Ok(OrderedDecision::Deferred { until }) => return Ok(SubmitOrder::Deferred { until }),
            Err(refusal @ Refusal::AssertFailed { guard, .. }) => SubmitOrder::Conflict {
                refusal, previous: AfterConflict::new(
                    self.id, principal, self.state.incarnation,
                    self.reservation_footprint(request, guard, visibility.read_scope()),
                ),
            },
            Err(refusal) => SubmitOrder::Refused(refusal),
        };
        self.reservations.finish(turn);
        Ok(answer)
    }

    fn require_submit_scope(&self, request: &Submit, visibility: &DecisionVisibility) -> Result<(), Refusal> {
        if let Some(mutation) = request.all_ops().position(|op| matches!(op, Mutation::Fence(_) | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_))
            || matches!(op, Mutation::SetGlobal { .. }) && *visibility.read_scope() != ReaderScope::Unrestricted) {
            return Err(Refusal::InvalidMutation { mutation });
        }
        if self.member.is_none() { return Err(Refusal::EvidenceUnavailable); }
        let head = self.head_at(self.head, self.state.time);
        if request.database_id != head.cut.log.bytes() { return Err(Refusal::HistoryRegressed { head }); }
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
        self.receipts.get(&(*principal, key.clone())).map(|receipt| {
            receipt.read(erased, |folded, since| family.reached_since(DatabaseId(self.id), folded, since))
        })
    }

    /// The hosted retry_adapter also compares an occupied slot before building
    /// a fresh predecessor. A redacted receipt never evaluates the fingerprint.
    fn replay_ordered(
        &self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, cover: Option<u64>,
    ) -> SubmitOrder {
        if let Err(reason) = self.require_submit_scope(request, visibility) { return SubmitOrder::Refused(reason); }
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
    fn decide_ordered(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        turn: Option<u64>, cover: Option<u64>, lease: Option<&GenerationLease>,
    ) -> Result<OrderedDecision, Refusal> {
        if !self.retention.has_settlements() {
            return self.decide_unsettled(request, principal, visibility, time, turn, cover, lease);
        }
        if self.pin_request_refused(&principal, &request.retry_key) {
            return Err(Refusal::KeyConflict);
        }
        if !self.within_arm_fence(&principal, &request.retry_key, request.within.and_then(|window| window.before())) {
            // `PinFenceSettlement`: a definite refusal, so the pins armed on it settle as refused.
            self.refuse_pin_request(&principal, &request.retry_key);
            return Err(Refusal::OutsideWindow(rtdb_typed::submit::WindowSide::Late));
        }
        let decided = self.decide_unsettled(request, principal, visibility, time, turn, cover, lease);
        match &decided {
            Ok(OrderedDecision::RecordedRefusal { .. }) =>
                self.settle_pins(&principal, &request.retry_key, false),
            Ok(OrderedDecision::Settled(evidence @ (Evidence::Applied { .. } | Evidence::Refused(_)))) =>
                self.settle_pins(&principal, &request.retry_key, evidence.applied_primary()),
            Ok(OrderedDecision::Settled(evidence)) if evidence.prior_use_unknown() => {}
            Ok(OrderedDecision::Settled(Evidence::Unrecorded(_) | Evidence::Validated { .. })) | Err(_) =>
                self.refuse_pin_request(&principal, &request.retry_key),
            Ok(OrderedDecision::Deferred { .. }) => {}
        }
        decided
    }

    #[allow(clippy::too_many_arguments)]
    fn decide_unsettled(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        turn: Option<u64>, cover: Option<u64>, lease: Option<&GenerationLease>,
    ) -> Result<OrderedDecision, Refusal> {
        self.require_submit_scope(request, visibility)?;
        if request.retry_key.expired(Some(time)) { return Err(Refusal::KeyExpired); }
        request.require_reaction_admission(false).map_err(|error| Refusal::Reaction(Box::new(error)))?;
        let normalized = Self::normalized_submit(request);
        let request = normalized.as_ref().unwrap_or(request);
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        if !family.open(id) { return Err(Refusal::EvidenceUnavailable); }
        // `resolve_before_write` ran under an earlier hold of this ledger, so an erase may have been issued since.
        match self.erase_turn(&family, time) {
            EraseTurn::Settled => {}
            EraseTurn::At(at) | EraseTurn::NoRoom(at) => return Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(at) }),
        }
        let binding_time = rtdb_typed::erase::binding::BindingTime::new(
            self.retention.witnessed_lower(),
            self.binding_proposal_window.map(|(window, skew)| (time, window, skew)),
        );
        let erased = family.closed_units(id);
        let reflected = if rtdb_effects::buggify!("typed_memory.submissions.force_reflect_carries", 150_000) {
            Cow::Owned(family.reflect(id, &self.state).map_err(|_| Refusal::EvidenceUnavailable)?.into_owned())
        } else {
            family.reflect(id, &self.state).map_err(|_| Refusal::EvidenceUnavailable)?
        };
        let mut view = PredecessorView::new(self, &reflected, request, &erased, &family, visibility, binding_time, principal, time)?;
        let admitted = rtdb_typed::client_write::admit(principal, request)?;
        let resolution = loop {
            let verdict = SubmitJudge::judge_at_with_fences(
                &view, visibility, admitted, time, |request| fingerprint(request, cover),
                |previous| {
                    if let Some(previous) = previous && time.0 <= previous {
                        return Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(previous) });
                    }
                    Ok(time)
                },
                None, None, lease.and_then(|lease| lease.at(time)), || Ok(()),
            );
            match verdict {
                Err(Refusal::ArmObservationsUnread(branch)) => view.observe_arm(request, branch),
                Err(Refusal::DescendantBindingUnread { bindings, .. }) => view.prove_bindings(&bindings, visibility)?,
                verdict => break verdict?,
            }
        };
        let (read_units, folded) = view.into_dependencies();
        let reaction_edits = request.has_reaction_edits();
        if reaction_edits {
            require_read_scope(Some(visibility.read_scope())).map_err(|error| Refusal::Reaction(Box::new(error)))?;
        }
        let prepared = match resolution {
            // Occupied keys returned before the turn. No other task can fill this slot.
            Resolution::Replay(_) => return Err(Refusal::EvidenceUnavailable),
            Resolution::Validated { head, branch } => return Ok(OrderedDecision::Settled(Evidence::Validated { head, branch, fences: None })),
            Resolution::Append(prepared) => prepared,
        };
        let position = prepared.position().0;
        let mut state = self.state.as_ref().clone();
        if let Cow::Owned(carries) = reflected {
            state.carries = Arc::new(carries);
        }
        state.time = Some(prepared.time());
        let mut effects = Effects::default();
        let head = self.head_at(position, state.time);
        let evidence = state.apply(self.id, request, &prepared, head, &erased, &mut effects)?;
        let recorded = evidence.recorded(head).ok_or(Refusal::EvidenceUnavailable)?;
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
        let closing = if let Evidence::Applied { branch, erasures, .. } = &evidence {
            let ops = request.selected_ops(*branch).expect("a judged branch was submitted");
            let raised = GenerationFloors::of_arm(ops);
            state.generation_floors.join(&raised);
            (!erasures.is_empty()).then_some((ops, erasures, raised))
        } else {
            None
        };
        if let BatchOutcome::Writes { writes, erasures, .. } = prepared.outcome()
            && (!erasures.is_empty() || writes.iter().any(|write| {
                matches!(write, Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::InstantSeries(_))
            }))
        {
            state.custody_edep = state.custody_edep.max(cover);
        }
        if (reaction_edits || !state.reactions.is_empty())
            && let BatchOutcome::Writes { branch, writes, .. } = prepared.outcome()
        {
            let selected = reaction_edits.then(|| (principal, request.selected_ops(*branch).expect("a judged branch was submitted")));
            state.apply_reactions(prepared.position(), selected, writes, self, &mut effects.feed, &erased)
                .map_err(|error| Refusal::Reaction(Box::new(error)))?;
        }
        let mut own_closed = BTreeSet::new();
        let erasing = if let Some((selected, erasures, raised)) = closing {
            self.reflect_history(&family).map_err(|_| Refusal::EvidenceUnavailable)?;
            for operation in selected {
                if let Mutation::Erase(erase) = operation {
                    effects.closed.extend(erase.units.iter().map(|unit| UnitDigest::of(unit)));
                }
            }
            self.masked_armings.extend(self.state.erased_armings(&effects.closed));
            own_closed = std::mem::take(&mut effects.closed);
            let mut reached: BTreeSet<_> = self.state.tables.iter().filter(|(_, table)| table.holds_erased(&own_closed))
                .map(|(name, _)| name.clone()).collect();
            for entry in self.history.values() {
                for event in entry.feed.iter() {
                    if let ChangeAction::InstantSeries(edit) = &event.change.action
                        && let rtdb_typed::instant::Op::Put(sample) = &edit.op
                        && sample.is_erased(|unit| own_closed.contains(unit))
                    {
                        reached.insert(edit.table.clone());
                    }
                }
                for ((name, _, _), series) in &entry.state.instant_series {
                    if series.values().any(|(_, sample)| sample.is_erased(|unit| own_closed.contains(unit))) {
                        reached.insert(name.clone());
                    }
                }
            }
            family.record(self.timed_cut(position, &state), erasures, own_closed.clone(), reached, effects.held,
                std::mem::take(&mut effects.kept_totals), raised.purged(),
                cover).map_err(|_| Refusal::EvidenceUnavailable)?;
            true
        } else {
            false
        };
        let receipt = if erasing && !evidence.acknowledges_only(request) {
            MemoryReceipt::Redacted { position: Version(position) }
        } else {
            // The receipt depends on every row it writes and every row its decision read (`spec/erasure.allium`
            // ReceiptsRedactWhatErasureCovers): an erase closing any of their units redacts it ([`MemoryReceipt::read`]).
            // An erase's own receipt keeps an answer that only acknowledges it, and any other is withheld from its first retry.
            let mut units = read_units;
            if let BatchOutcome::Writes { writes, .. } = prepared.outcome() {
                units.extend(writes.iter().filter_map(|write| match write {
                    Write::Put { table, row } => Some(rtdb_typed::erase::row_units(table, row).iter().map(|unit| UnitDigest::of(unit)).collect::<Vec<_>>()),
                    Write::Delete { units, .. } => Some(units.iter().map(|unit| UnitDigest::of(unit)).collect()),
                    Write::InstantSeries(edit) => match &edit.op {
                        rtdb_typed::instant::Op::Put(sample) => Some(sample.units.iter().map(|unit| UnitDigest::of(unit)).collect()),
                        _ => None,
                    },
                    _ => None,
                }).flatten());
            }
            units.retain(|unit| !own_closed.contains(unit));
            MemoryReceipt::Comparable {
                fingerprint: *prepared.fingerprint(), recorded, units, folded, since: family.erase_epoch(),
            }
        };
        self.receipts.insert((principal, request.retry_key.clone()), receipt);
        self.publish(position, state, effects);
        if erasing { self.settle_issued(&mut family, Version(position), time); }
        Ok(match evidence {
            Evidence::Refused(cause) => OrderedDecision::RecordedRefusal { head, cause },
            evidence => OrderedDecision::Settled(evidence),
        })
    }

    pub(super) fn next_cut(&self, time: Timestamp) -> Result<u64> {
        self.head.checked_add(1).filter(|_| self.state.time.is_none_or(|last| time > last)).ok_or_else(|| {
            let kind = Kind::Incorrect(IncorrectKind::Invalid);
            Anomaly::from_code(kind.code(), "The new memory cut must advance both position and time")
        })
    }

    /// Mirror a hosted control entry between typed commits in differential tests.
    #[cfg(feature = "test-support")]
    pub fn replay_control(&mut self, cut: TimedCut) {
        assert_eq!(cut.basis, Cut::new(self.id, self.head + 1));
        assert!(self.state.time.is_none_or(|last| cut.system_time >= last));
        self.publish_control(cut.basis.position(), cut.system_time);
    }

    pub(super) fn publish_control(&mut self, position: u64, time: Timestamp) {
        let mut state = self.state.as_ref().clone();
        state.time = Some(time);
        self.publish(position, state, Effects::default());
    }

    pub(super) fn publish(&mut self, position: u64, state: State, effects: Effects) {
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
        if call.epoch != self.procedure_epoch() { return Err(rtdb_typed::procedure::Refusal::Epoch); }
        let submit = registry.bind(call)?;
        Ok(self.submit(&submit, principal, visibility, time))
    }
}
