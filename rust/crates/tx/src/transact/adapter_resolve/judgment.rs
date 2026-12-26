//! Order a typed submission against its predecessor and interpret its verdict.

#[path = "judgment_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judgment_step;

use rtdb_fold_persisted::history::held_copies_step::HeldCopiesStep;
use rtdb_typed::client_write;
use rtdb_value::coord::HOME_OWNER;
use super::super::decide::author::Author;
use super::{*, closing_step::{Ahead, Closing, closing, is_leg_live, runs_from}};

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
pub(in crate::transact) fn answer(key: &RetryIdentity, cut: Cut, evidence: Evidence) -> Receipt {
    let outcome = match &evidence {
        Evidence::Unrecorded(cause) if matches!(cause.site_and_cause().1, Refusal::IndexBuilding { .. }) =>
            Outcome::Refused { error: index_building() },
        _ => Outcome::Then,
    };
    Receipt {
        key: key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
    }
}

pub(in crate::transact) struct AdapterResolve<'a> {
    pub(in crate::transact) request: &'a GuardedWrite,
    pub(in crate::transact) position: u64,
    /// The time the grant of `position` assigned; `None` where no grant assigned one, and the observed time assigns it here.
    pub(in crate::transact) time: Option<GrantedTime>,
    pub(in crate::transact) census_moment: Option<Timestamp>,
    pub(in crate::transact) witnessed_lower: Option<Timestamp>,
    /// The upper bound of the keeper witness the grant was taken under: an erase is stamped at it.
    pub(in crate::transact) witnessed_upper: Option<Timestamp>,
    pub(in crate::transact) now: Timestamp,
    pub(in crate::transact) canonical_request: CanonicalRequest,
    pub(in crate::transact) legal_erasure_bound: std::time::Duration,
    /// Locates a typed row's place name under its table, as a hold's source place is checked (SHARD-v2 R33).
    pub(in crate::transact) typed_places: crate::typed::placer::TypedPlaces,
    pub(in crate::transact) counter_epoch: Option<rtdb_value::coord::WriterEpoch>,
    pub(in crate::transact) answer_replays: Option<&'a super::super::answer_replay::AnswerReplays>,
    pub(in crate::transact) committed_fence_head: Option<&'a rtdb_fold_persisted::history::DbHead>,
    /// The firing gate's definite verdict: the Submit is decided as the frameless recorded refusal it names.
    pub(in crate::transact) firing: Option<&'a super::super::FiringRefusal>,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned.
pub(in crate::transact) fn resolve_adapter<'v>(view: &View<'v>, vacant: Vacant<'v>, input: AdapterResolve<'_>) -> Result<Decision<'v>> {
    let AdapterResolve { request, position, time, census_moment, witnessed_lower, witnessed_upper, now, typed_places, counter_epoch, answer_replays, committed_fence_head, legal_erasure_bound, firing, .. } = input;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let principal = &adapter.principal;
    let submit = &adapter.submit;
    if let Err(refusal) = super::receipt_admission::check_slot(view.cut, adapter, &request.key) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    let admitted = match client_write::admit(*principal, submit) {
        Ok(admitted) => admitted,
        Err(refusal) => return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal)))),
    };
    match request.admit_key(now, view.meta()) {
        Ok(()) => {}
        Err(crate::ledger::SubmitRefusal::KeyExpired { .. }) => {
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::KeyExpired))));
        }
        Err(refusal) => return Err(refusal.into()),
    }
    if revoked_action(view.meta().principal_revocations(), principal, submit.has_fence_writes(), &adapter.fences) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(
            Refusal::Unauthorized,
        ))));
    }
    // The refusal comes before any fence is read, so it tells nothing of one.
    if !submit.admits_fence_writes(&adapter.visibility) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::Unauthorized))));
    }
    request.require_reaction_admission()?;
    if let Some(firing) = firing {
        return sources_retired(view, vacant, request, adapter, position, time, census_moment, now, input.canonical_request, firing);
    }
    let fence_gate = super::super::FenceGate::for_predecessor(view.meta(), adapter.fence_gate);
    if let Err(refusal) = fence_gate.require_incarnation(adapter.fences.expected_incarnation) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    if let Some(fence) = fence_gate.unready(view.meta(), &adapter.fences.claims)? {
        let refusal = Refusal::Fence(rtdb_typed::fence::FenceRefusal::FencesUnenrolled { fence });
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    // The applied publication settles its staged parts in the same decision.
    if judgment_step::missing_settlement(adapter.publication_manifest.is_some(), adapter.publication_settlement.is_some()) {
        return Err(invalid_record());
    }
    if !is_leg_live(adapter.publication_live_until.map(|until| until.0), census_moment.map(|at| at.0)) {
        return Err(Anomaly::publication_moved(
            rtdb_value::error::PublicationMoveCause::Lease,
            "A staged leg is no longer live at the Publish grant",
        ));
    }
    if let Some(settlement) = &adapter.publication_settlement
        && view.meta().staging_root() != &settlement.predecessor
    {
        return Err(Anomaly::publication_moved(
            rtdb_value::error::PublicationMoveCause::Root,
            "The staged-publication directory moved during preparation",
        ));
    }
    let visibility = &adapter.visibility;
    // The refusal comes before any global or counter is read, so it tells nothing of one.
    if !submit.admits_unlabelled_writes(visibility) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::Unauthorized))));
    }
    if let Some(mutation) = submit.ops.iter().position(|op| matches!(op, adapter::Mutation::SettleOwnerCounter(_)))
        && judgment_step::invalid_counter_context(adapter.publication_manifest.is_some(), adapter.fences.expected_incarnation.is_some())
    {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::InvalidMutation { mutation }))));
    }
    let assignment = match GrantedTime::at_head(view.cut, now, time) {
        Ok(assigned) => Ok(assigned),
        Err(Ungranted::Refused(refusal)) => Err(refusal),
        Err(Ungranted::Uncovered) => return Err(invalid_record()),
    };
    let assigned = assignment.ok().map(AssignedTime::time);
    let assign = |_| assignment.map(AssignedTime::time).map_err(Refusal::from);
    let predecessor_through = judgment_step::read_through(request.validates_only(), position).map(Version);
    let mut predecessor = ViewPredecessor::read(
        view, request.key.clone(), adapter, assigned, typed_places, answer_replays, predecessor_through,
    )?;
    let binding_at = judgment_step::binding_clock(assigned.map(|time| time.0), view.cut.system_time.0);
    let binding_commit = judgment_step::census_time(
        census_moment.map(|time| time.0), binding_at, view.meta().census_fold().moment_time().0,
    );
    // Retirement sets a lower mint bound for proposals. Every create needs the keeper witness.
    predecessor.binding_time = rtdb_typed::erase::binding::BindingTime::new(witnessed_lower,
        adapter.binding_retirement.map(|retirement| {
            let commit = Timestamp(judgment_step::mint_clock(binding_commit, retirement.retired_through.map(|time| time.0)));
            (commit, retirement.windows.w_floor, retirement.windows.skew_ceil)
        }));
    predecessor.global_through = Version(position.saturating_sub(1));
    let binding_locator = crate::typed::placer::Locator::new(view.head, typed_places);
    let cached_fingerprint = std::cell::OnceCell::new();
    let fingerprint = |submit: &adapter::Submit| {
        cached_fingerprint
            .get_or_init(|| crate::adapter::ordered_fingerprint(adapter, submit, request.client_admission_digest()))
            .clone()
    };
    let resolved = loop {
        predecessor.awaited.take();
        predecessor.lacking.take();
        match SubmitJudge::judge_at_with_fences(&predecessor, visibility, admitted, now, fingerprint, assign,
            Some(Version(position)), adapter.work.as_ref(), adapter.generation_lease.as_ref().and_then(|lease| lease.at(census_moment?)),
            || fence_gate.judge(view.meta(), &adapter.fences.claims)) {
            Err(Refusal::ArmObservationsUnread(branch)) => {
                predecessor.read_arm(adapter, branch, assigned, answer_replays)?;
            }
            Err(Refusal::BindingUnread { binding, carrier }) =>
                predecessor.read_unit_binding(&binding, &carrier, &binding_locator, assigned.ok_or_else(invalid_record)?)?,
            Err(Refusal::BoundUnread { keys }) => {
                predecessor.read_bound_rows(view, keys)?;
            }
            Err(Refusal::HoldDestinationsUnread(keys)) => predecessor.read_hold_destinations(keys)?,
            Err(Refusal::ScopedHoldersUnread(reads)) => predecessor.read_scoped_holders(reads)?,
            Err(Refusal::UniqueUnread(reads)) => {
                let counts = all_read(reads.into_iter().map(|read| {
                    let table = read.table.table_ref();
                    let generation = view.meta().table(&table).ok_or_else(invalid_record)?.generation;
                    let range = rtdb_fold_persisted::persisted::CountRange::OrderedPrefix {
                        identity: read.projection, generation, prefix: read.prefix.clone(), at: read.time, sliced: read.sliced,
                    };
                    // The placed reader checks the Coverage owners tile the predecessor before adopting the count.
                    let coverage = view.reads.coverage(&table, read.projection, generation);
                    let count = view.reads.count(ReadKey::Count { table: table.clone(), range });
                    if !coverage?.complete() {
                        return Err(rtdb_fold_persisted::index::section_missing(&table));
                    }
                    Ok((read, count?))
                }))?;
                predecessor.unique_counts.extend(counts);
            }
            resolved => break resolved,
        }
    };
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(Refusal::DescendantBindingUnread { bindings, branch }) => {
            use rtdb_typed::erase::binding::AdoptionRefusal;

            let descendant = bindings.first().and_then(|binding| binding.intent.descendant()).ok_or_else(invalid_record)?;
            let evidence = predecessor.binding_adoption().ok_or_else(invalid_record)?;
            let pending = submit.selected_ops(branch).ok_or_else(invalid_record)?.iter()
                .flat_map(adapter::Mutation::binding_refs).filter(|binding| {
                binding.intent.descendant() == Some(descendant)
                    && visibility.admits_write_label(&binding.place)
                    && matches!(evidence.witness(binding, binding.intent.unit(), descendant), Err(AdoptionRefusal::ProbeRequired))
            }).cloned().collect::<BTreeSet<_>>();
            let refusal = Refusal::DescendantBindingUnread { bindings: pending.into_iter().collect(), branch };
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
        }
        Err(Refusal::BindingParked) => return Err(crate::errors::binding_replan()),
        Err(Refusal::StoredContradiction { table }) => return Err(super::super::checked::stored_contradiction(view.cut.basis, &table)),
        Err(Refusal::ProtectedRowUnreadable) => return Err(rtdb_value::labels::ProtectedRowUnreadable.into()),
        Err(refusal) => {
            if *refusal.site_and_cause().1 == Refusal::EvidenceUnavailable {
                if let Some(error) = predecessor.awaited.take() { return Err(error); }
                if let Some((piece, table)) = predecessor.lacking.take() {
                    return Err(super::super::checked::evidence_not_read(view.cut.basis, piece, &table, &submit.tables()));
                }
            }
            let reservation_guard = match &refusal {
                Refusal::AssertFailed { guard, .. } => submit.all_guards().nth(*guard).cloned(),
                _ => None,
            };
            let receipt = answer(&request.key, view.cut, Evidence::Unrecorded(refusal));
            return Ok(Decision::Answer(Receipt { reservation_guard, ..receipt }));
        }
    };
    let time = assignment.map_err(crate::system_time::time_refusal)?;
    let mut batch = match resolution {
        Resolution::Replay(_) => return Err(invalid_record()),
        Resolution::Validated { head, branch } if judgment_step::answer_validation(adapter.publication_settlement.is_some()) => {
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Validated { head, branch, fences: None })));
        }
        Resolution::Validated { head, branch } => SubmitFrame::validated_publication(
            head, Version(position), time.time(), now, adapter, branch, request.client_admission_digest(),
        )?,
        Resolution::Append(batch) => {
            let batch = batch.at_log_position(Version(position)).ok_or_else(||
                Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The adapter batch must follow the applied prefix"))?;
            SubmitFrame::from_batch(batch).with_publication_manifest(adapter.publication_manifest)
        }
    };
    let fence_edits = if let BatchOutcome::Writes { branch, .. } = batch.outcome() {
        let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
        let operations = super::super::fences::selected_fence_operations(selected);
        match request.fence_namespace() {
            Some(namespace) => super::super::fences::prepare_fence_edits(view.meta(), namespace, view.meta().fence_incarnation(),
                operations, adapter.fence_admission.as_ref(), Version(position))?,
            None if operations.is_empty() => None,
            None => return Err(invalid_record()),
        }
    } else {
        None
    };
    let fence_edits = if let Some((edits, folded)) = fence_edits {
        if !folded.changed && submit.fence_only() && adapter.fences.claims.is_empty()
            && adapter.publication_manifest.is_none()
        {
            let (committed, states) = super::super::fences::committed_fence_noop(&edits, committed_fence_head, Version(position))?;
            let head = Head {
                cut: LogCut { log: LogId::of(committed.basis.database), through: committed.basis.version() },
                time: Some(committed.system_time),
            };
            return Ok(Decision::Answer(answer(&request.key, committed, Evidence::Validated {
                head, branch: adapter::Branch::Primary, fences: Some(states),
            })));
        }
        batch.set_fences(folded.states);
        Some(edits)
    } else {
        None
    };
    // The tables the head places by their keys' places; a table this batch defines placed is placed from its define on.
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: batch.time() };
    let (outcome, Decided { metadata, effects, author }) = match batch.outcome() {
        BatchOutcome::Writes { branch, writes, bindings, rows_owed, copies_ahead, .. } => {
            let mut then = Candidate::new(view, cut, None)?;

            let closed = closed_units(submit.selected_ops(*branch).ok_or_else(invalid_record)?);
            match then.execute_adapter(lower(writes, &closed, position, cut.system_time, &placed)?, Author::typed(&admitted)) {
                Ok(()) => {}
                Err(NotApplied::Definition { table, .. }) => {
                    let refusal = TableName::new(&table.schema, &table.table)
                        .and_then(|table| submit.incompatible_definition(*branch, &table)).ok_or_else(invalid_record)?;
                    return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
                }
                Err(NotApplied::Failed(error)) => {
                    let resolved = error.erased_unit().is_some_and(|unit| {
                        bindings.iter().any(|verdict| verdict.verdict.unit().bytes() == unit)
                    });
                    return Err(if resolved { crate::errors::binding_replan() } else { error });
                }
            }
            then.record_binding_premises(bindings)?;
            then.check_constraints(visibility)?;
            let mut decided = then.into_decided();
            // A hold is ordered by the decision of the owner of its source place at the grant (SHARD-v2 R33). An erase is a
            // global record, which only home decides (V6'), so it holds exactly the copies lying at home's own places.
            let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
            decided.metadata.set_globals(writes);
            if let Some(decision) = counter_decision(selected, adapter.fence_actor, witnessed_lower)? {
                use rtdb_fold_persisted::history::OwnerCounterEdit;
                use rtdb_typed::owner_counter::Tenure;
                let epoch = counter_epoch.filter(|epoch| judgment_step::valid_epoch(epoch.0)).ok_or_else(invalid_record)?;
                let tenure = Tenure { database: cut.basis.database, owner: HOME_OWNER, epoch: epoch.0 };
                let edit = OwnerCounterEdit { tenure, decision };
                view.meta().check_owner_counter_edit(&edit, cut.system_time)?;
                view.meta().require_owner_counter_room(&edit)?;
                rtdb_fold_persisted::history::DbHead::require_owner_counter_retry_bound(&edit)?;
                decided.metadata.set_owner_counter_edit(Some(edit));
            }
            decided.metadata.set_generation_floors(rtdb_typed::generation_floor::GenerationFloors::of_arm(selected));
            if let Some(edits) = fence_edits {
                decided.metadata = decided.metadata.with_fence_edits(edits);
            }
            let digests = closed.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect();
            decided.effects.extend(super::super::decide::router::erase_models(view, &super::super::decide::router::ErasedSamples::Units(&digests), Version(position))?);
            // The judge left rows of the closed units to later records of this database. Each version is a mask and a boundary
            // in the ledger's readers, and each part of the erase a few more.
            if judgment_step::record_debt(*rows_owed) { decided.effects.push(Effect::RowsOwed { subjects: 3 * *rows_owed as u64 }); }
            // The copies that stand already are of the one open preparation, and this record names all of them or closes nothing:
            // a copy that it did not count was to be taken by an erase before it, and one that it misses was never written.
            let open = view.meta().open_held_copies();
            let (ahead, unit) = match adapter.held_copies {
                None => (Ahead::Unsaid, None),
                Some(HeldCopiesAhead::Planned) => (Ahead::Planned, None),
                Some(HeldCopiesAhead::Written(unit)) => (Ahead::Written { is_open: open.is_some_and(|open| open.unit == unit) }, Some(unit)),
            };
            match (closing(open.map(|open| open.state), ahead, *copies_ahead), unit) {
                // The writer asks before it writes the copies, and appends nothing of this.
                (Closing::Bare | Closing::Asked, _) => {}
                (Closing::Finishes, Some(unit)) =>
                    decided.effects.push(Effect::HeldCopies { unit, step: HeldCopiesStep::Finished { copies: *copies_ahead } }),
                _ => return Err(Anomaly::from_code(crate::errors::HELD_COPIES_UNFINISHED,
                    "The held copies ahead of this erase are not the ones it keeps. It closes nothing, and they are removed before a retry")),
            }
            decided.metadata.set_instant_series(Version(position), writes);
            decided.metadata.set_custody_edep(adapter.custody_edep, &decided.effects);
            if let Some(settlement) = &adapter.publication_settlement {
                decided.metadata.settle_staging(settlement.clone());
            }
            (Outcome::Then, decided)
        }
        BatchOutcome::Refused(cause) => {
            let effects = reclaim_effects(batch.reclaimed_bounds(), cut)?;
            (Outcome::Refused { error: recorded_refusal(cause) }, Decided { effects, author: Author::typed(&admitted), ..Decided::default() })
        }
    };
    // The record keeps the arm this outcome applied, or the arm a bound had no room for, and commits to the rest.
    let recorded = RecordedRequest::of_canonical(request, &input.canonical_request, Answered::of(batch.outcome()))?;
    batch.set_metadata_digest(metadata.submit_digest()?);
    batch.bind_empty_order(submit)?;
    batch.set_time_assignment(time)?;
    let frame = batch.encode()?;
    let evidence = batch.evidence(adapter::batch_digest(&frame));
    let typed = TypedArtifacts {
        selected: match batch.outcome() {
            BatchOutcome::Writes { branch, .. } => Some(*branch),
            BatchOutcome::Refused(_) => None,
        },
        publication_intent: request.retained_publication_intent(),
    };
    // An erase's `t_e` is its witness ceiling (Logkeeper `Stamp`): every cutoff armed from it is bounded (R17).
    let erasure = if effects.iter().any(Effect::records_erasure) {
        crate::time_window::erase_stamp(cut.system_time, witnessed_upper)?;
        // The deadline runs from the request where the submit names an earlier one, and may lie before the commit already.
        let requested = match batch.outcome() {
            BatchOutcome::Writes { branch, .. } => submit.selected_ops(*branch).and_then(rtdb_typed::submit::erase_requested),
            BatchOutcome::Refused(_) => None,
        };
        let from = runs_from(requested.map(|asked| asked.0), cut.system_time.0);
        Some(crate::time_window::erase_by(Timestamp(from), legal_erasure_bound)?)
    } else {
        None
    };
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure,
        adapter: Some(evidence), reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
    };
    let census_moment = Timestamp(judgment_step::census_time(
        census_moment.map(|time| time.0), cut.system_time.0, view.meta().census_fold().moment_time().0,
    ));
    let fingerprint = *batch.fingerprint();
    // A scope the answer names is the denied arm's, whose rows no effect carries.
    let receipt_units = submit.denied_units(batch.outcome());
    let held_losses = match batch.outcome() {
        BatchOutcome::Writes { held_losses, .. } => held_losses.clone(),
        BatchOutcome::Refused(_) => Default::default(),
    };
    let left = match batch.outcome() {
        BatchOutcome::Writes { writes, .. } => predecessor.left_counts(writes, cut.system_time),
        BatchOutcome::Refused(_) => Default::default(),
    };
    Ok(Decision::Append {
        tx: ResolvedTransact {
            fingerprint, receipt, metadata, effects, receipt_namespace: None, admitted_at: now, census_moment,
            receipt_units, ended_labels: Default::default(), held_losses, dated_units: Vec::new(),
            request: Some(recorded),
            adapter_frame: Some(frame), write_admission: None, reaction_retirements: None,
            opened: super::super::opened::Opened::requested(&input.canonical_request).leaving(left), appended: None,
        },
        typed: Some(typed),
        author,
        time,
        vacant,
    })
}

/// The firing gate's recorded refusal of a gated Submit some of whose consumed sources retired: a frameless entry with
/// no metadata, no effect and no judged arm, whose only owner edits are the keyed retirements it carries. Its receipt is
/// the typed Submit's own (key and ordered fingerprint), so an exact retry replays it and any other body conflicts.
#[allow(clippy::too_many_arguments)]
fn sources_retired<'v>(
    view: &View<'v>, vacant: Vacant<'v>, request: &GuardedWrite, adapter: &super::super::AdapterSubmission, position: u64,
    time: Option<GrantedTime>, census_moment: Option<Timestamp>, now: Timestamp, canonical_request: CanonicalRequest,
    firing: &super::super::FiringRefusal,
) -> Result<Decision<'v>> {
    let fingerprint = match crate::adapter::ordered_fingerprint(adapter, &adapter.submit, request.client_admission_digest()) {
        Ok(fingerprint) => fingerprint,
        Err(refusal) => return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal)))),
    };
    let time = match GrantedTime::at_head(view.cut, now, time) {
        Ok(assigned) => assigned,
        Err(Ungranted::Uncovered) => return Err(invalid_record()),
        Err(Ungranted::Refused(refusal)) => return Ok(Decision::Answer(answer(
            &request.key, view.cut, Evidence::Unrecorded(Refusal::from(refusal)),
        ))),
    };
    let floor = view.meta().census_fold().moment_time();
    let (cut, census_moment) = time.retirement(view.cut, position, floor, census_moment).ok_or_else(invalid_record)?;
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, replayed: false,
        outcome: Outcome::Refused { error: crate::transact::firing_sources_retired() },
        erasure: None, adapter: None, reservation_guard: None, admission: None, decision: None,
        cancelled_deadlines: Vec::new(),
    };
    Ok(Decision::Append {
        tx: ResolvedTransact {
            fingerprint,
            receipt, metadata: Metadata::default(), effects: Vec::new(), receipt_namespace: None, admitted_at: now,
            census_moment,
            receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
            request: Some(RecordedRequest::of_canonical(request, &canonical_request, Answered::Refused)?), adapter_frame: None, write_admission: None,
            reaction_retirements: firing.retirements.clone(),
            opened: super::super::opened::Opened::requested(&canonical_request), appended: None,
        },
        typed: None,
        author: Author::Nobody,
        time,
        vacant,
    })
}

/// All principal-bearing arms use the same effective trust fold.
pub(super) fn revoked_action(
    revocations: &rtdb_fold_persisted::history::PrincipalRevocationCheckpoint,
    principal: &[u8; 32], writes_fence: bool, fences: &super::super::FencePremises,
) -> bool {
    (writes_fence || !fences.claims.is_empty()) && revocations.get(principal).is_some()
}

pub(super) fn counter_decision(
    ops: &[adapter::Mutation], actor: Option<rtdb_typed::fence::FenceActor>, witnessed_lo: Option<Timestamp>,
) -> Result<Option<rtdb_fold_persisted::history::CounterDecision>> {
    use rtdb_fold_persisted::history::CounterDecision;
    if let [adapter::Mutation::SettleOwnerCounter(settlement)] = ops {
        let witnessed_lo = witnessed_lo.ok_or_else(invalid_record)?;
        return Ok(Some(CounterDecision::Settle { settlement: settlement.clone(), witnessed_lo }));
    }
    let adds = ops.iter().filter_map(|op| match op {
        adapter::Mutation::AddOwnerCounter(add) => Some(add.clone()),
        _ => None,
    }).collect::<Vec<_>>();
    if !judgment_step::needs_actor(adds.len()) { return Ok(None); }
    Ok(Some(CounterDecision::Add { actor: actor.ok_or_else(invalid_record)?, adds }))
}

/// The refusal that the receipt of a submission records beside its typed `cause`. A cause that no submission records is a
/// fault of the record.
pub(in crate::transact) fn recorded_refusal(cause: &Refusal) -> Anomaly {
    use rtdb_typed::submit::decision::RefusalClass;
    match (RefusalClass::of(cause), cause) {
        (Some(RefusalClass::Fence), Refusal::Fence(cause)) => cause.anomaly(),
        (Some(RefusalClass::Capacity), _) => Anomaly::capacity_exceeded(),
        (Some(RefusalClass::OutsideEarly | RefusalClass::OutsideLate | RefusalClass::ClockExhausted), _) =>
            Anomaly::from_code(crate::errors::CLOCK_REFUSED, "The submission's requested time cannot be assigned"),
        // A firing whose sources retired records its own refusal without a typed cause.
        (Some(RefusalClass::Fence | RefusalClass::SourcesRetired) | None, _) => invalid_record(),
    }
}

fn index_building() -> Anomaly {
    Anomaly::from_code(crate::errors::INDEX_BUILDING, "A define names an index its table stages that is still being backfilled")
}

#[cfg(test)]
#[test]
fn a_binding_uses_the_grant_before_applying_the_retirement_bound() {
    use judgment_step::{binding_clock, census_time, mint_clock};
    let clock = binding_clock(Some(-8), 3);
    assert_eq!(clock, -8);
    assert_eq!(binding_clock(None, 3), 3);
    assert_eq!(census_time(None, clock, 1), 1);
    let granted = census_time(Some(-3), clock, 1);
    assert_eq!(granted, -3);
    assert_eq!(mint_clock(granted, Some(-2)), -2);
    assert_eq!(mint_clock(granted, Some(-4)), -3);
    assert_eq!(mint_clock(i64::MIN, None), i64::MIN);
}
