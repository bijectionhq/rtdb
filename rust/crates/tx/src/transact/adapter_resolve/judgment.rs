//! Order a typed submission against its predecessor and interpret its verdict.

#[path = "judgment_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judgment_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judgment_w50_step;

use rtdb_typed_engine::client_write::{self, Admitted};
use rtdb_fold_persisted::history::{FenceEdits, FoldedFences};
use super::super::{AdapterSubmission, FenceGate};
use rtdb_storage_encoding::coord::HOME_OWNER;
use super::super::decide::author::Author;
use super::{*, closing_step::{is_leg_live, runs_from}};

enum Judged<T> {
    Answer(Receipt),
    Continue(T),
}

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
pub(in crate::transact) fn answer(key: &RetryIdentity, cut: Cut, evidence: Evidence) -> Receipt {
    let outcome = match &evidence {
        Evidence::Unrecorded(cause) if matches!(cause, Refusal::IndexBuilding { .. }) =>
            Outcome::Refused { error: index_building() },
        _ => Outcome::Then,
    };
    Receipt {
        key: key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, decision: None,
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
    pub(in crate::transact) counter_epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    pub(in crate::transact) answer_replays: Option<&'a super::super::answer_replay::AnswerReplays>,
    pub(in crate::transact) committed_fence_head: Option<&'a rtdb_fold_persisted::history::DbHead>,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned.
pub(in crate::transact) fn resolve_adapter<'v>(view: &View<'v>, vacant: Vacant<'v>, input: AdapterResolve<'_>) -> Result<Decision<'v>> {
    let request = input.request;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let (admitted, fence_gate) = match admit_adapter(view, &input, adapter)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(ready) => ready,
    };
    let (mut predecessor, resolution, time) = match judge_adapter(view, &input, adapter, admitted, fence_gate)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(ordered) => ordered,
    };
    let mut batch = match ordered_frame(view, &input, adapter, resolution, time)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(batch) => batch,
    };
    let prepared = prepare_fences(view, &input, adapter, &batch)?;
    let fence_edits = match bind_fences(&input, adapter, &mut batch, prepared)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(edits) => edits,
    };
    append_adapter(view, vacant, &input, adapter, admitted, &mut predecessor, batch, time, fence_edits)
}

fn admit_adapter<'a>(
    view: &View<'_>, input: &AdapterResolve<'_>, adapter: &'a AdapterSubmission,
) -> Result<Judged<(Admitted<'a>, FenceGate)>> {
    let (request, now) = (input.request, input.now);
    let principal = &adapter.principal;
    let submit = &adapter.submit;
    if let Err(refusal) = super::receipt_admission::check_slot(view.cut, adapter, &request.key) {
        return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    let admitted = match client_write::admit(*principal, submit) {
        Ok(admitted) => admitted,
        Err(refusal) => return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal)))),
    };
    match request.admit_key(now, view.meta()) {
        Ok(()) => {}
        Err(crate::ledger::SubmitRefusal::KeyExpired { .. }) => {
            return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::KeyExpired))));
        }
        Err(refusal) => return Err(refusal.into()),
    }
    let fence_gate = match admit_fences(view, request, adapter)? {
        Judged::Answer(receipt) => return Ok(Judged::Answer(receipt)),
        Judged::Continue(gate) => gate,
    };
    check_publication(view, adapter, input.census_moment)?;
    if let Some(receipt) = refuse_unlabelled(view, request, adapter) { return Ok(Judged::Answer(receipt)); }
    Ok(Judged::Continue((admitted, fence_gate)))
}

fn admit_fences(view: &View<'_>, request: &GuardedWrite, adapter: &AdapterSubmission) -> Result<Judged<FenceGate>> {
    let principal = &adapter.principal;
    let submit = &adapter.submit;
    if revoked_action(view.meta().principal_revocations(), principal, submit.has_fence_writes(), &adapter.fences) {
        return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(
            Refusal::Unauthorized,
        ))));
    }
    // The refusal comes before any fence is read, so it tells nothing of one.
    if !submit.admits_fence_writes(&adapter.visibility) {
        return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::Unauthorized))));
    }
    let fence_gate = super::super::FenceGate::for_predecessor(view.meta(), adapter.fence_gate);
    if let Err(refusal) = fence_gate.require_incarnation(adapter.fences.expected_incarnation) {
        return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    if let Some(fence) = fence_gate.unready(view.meta(), &adapter.fences.claims)? {
        let refusal = Refusal::Fence(rtdb_typed_model::fence::FenceRefusal::FencesUnenrolled { fence });
        return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    Ok(Judged::Continue(fence_gate))
}

fn check_publication(view: &View<'_>, adapter: &AdapterSubmission, census_moment: Option<Timestamp>) -> Result<()> {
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
    Ok(())
}

fn refuse_unlabelled(view: &View<'_>, request: &GuardedWrite, adapter: &AdapterSubmission) -> Option<Receipt> {
    let submit = &adapter.submit;
    let visibility = &adapter.visibility;
    // The refusal comes before any global or counter is read, so it tells nothing of one.
    if !submit.admits_unlabelled_writes(visibility) {
        return Some(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::Unauthorized)));
    }
    if let Some(mutation) = submit.ops.iter().position(|op| matches!(op, adapter::Mutation::SettleOwnerCounter(_)))
        && judgment_step::invalid_counter_context(adapter.publication_manifest.is_some(), adapter.fences.expected_incarnation.is_some())
    {
        return Some(answer(&request.key, view.cut, Evidence::Unrecorded(Refusal::InvalidMutation { mutation })));
    }
    None
}

fn judge_adapter<'a, 'v>(
    view: &'a View<'v>, input: &AdapterResolve<'_>, adapter: &AdapterSubmission, admitted: Admitted<'_>, fence_gate: FenceGate,
) -> Result<Judged<(ViewPredecessor<'a, 'v>, Resolution, AssignedTime)>> {
    let (request, position, now, time, answer_replays) = (input.request, input.position, input.now, input.time, input.answer_replays);
    let assignment = match GrantedTime::at_head(view.cut, now, time) {
        Ok(assigned) => Ok(assigned),
        Err(Ungranted::Refused(refusal)) => Err(refusal),
        Err(Ungranted::Uncovered) => return Err(invalid_record()),
    };
    let assigned = assignment.ok().map(AssignedTime::time);
    let predecessor_through = judgment_step::read_through(request.validates_only(), position).map(Version);
    let mut predecessor = ViewPredecessor::read(
        view, request.key.clone(), adapter, assigned, answer_replays, predecessor_through,
    )?;
    predecessor.global_through = Version(position.saturating_sub(1));
    let resolved = resolve_reads(view, &mut predecessor, adapter, admitted, fence_gate, now, position, assignment)?;
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(refusal) => return Ok(Judged::Answer(refused_answer(view, &mut predecessor, request, &adapter.submit, refusal)?)),
    };
    let time = assignment.map_err(crate::system_time::time_refusal)?;
    Ok(Judged::Continue((predecessor, resolution, time)))
}

fn resolve_reads(
    view: &View<'_>, predecessor: &mut ViewPredecessor<'_, '_>, adapter: &AdapterSubmission, admitted: Admitted<'_>,
    fence_gate: FenceGate, now: Timestamp, position: u64, assignment: std::result::Result<AssignedTime, crate::system_time::TimeRefusal>,
) -> Result<std::result::Result<Resolution, Refusal>> {
    let visibility = &adapter.visibility;
    let assign = |_| assignment.map(AssignedTime::time).map_err(Refusal::from);
    let cached_fingerprint = std::cell::OnceCell::new();
    let fingerprint = |submit: &adapter::Submit| {
        cached_fingerprint
            .get_or_init(|| crate::adapter::ordered_fingerprint(adapter, submit))
            .clone()
    };
    loop {
        predecessor.awaited.take();
        predecessor.lacking.take();
        match SubmitJudge::judge_at_with_fences(&*predecessor, visibility, admitted, now, fingerprint, assign,
            Some(Version(position)), adapter.work.as_ref(),
            || fence_gate.judge(view.meta(), &adapter.fences.claims)) {
            Err(Refusal::BoundUnread { keys }) => {
                predecessor.read_bound_rows(view, keys)?;
            }
            Err(Refusal::UniqueUnread(reads)) => {
                let counts = all_read(reads.into_iter().map(|read| unique_count(view, read)))?;
                predecessor.unique_counts.extend(counts);
            }
            resolved => return Ok(resolved),
        }
    }
}

fn unique_count(view: &View<'_>, read: UniqueRead) -> Result<(UniqueRead, u64)> {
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
}

fn refused_answer(
    view: &View<'_>, predecessor: &mut ViewPredecessor<'_, '_>, request: &GuardedWrite, submit: &adapter::Submit, refusal: Refusal,
) -> Result<Receipt> {
    match refusal {
        Refusal::StoredContradiction { table } => return Err(super::super::checked::stored_contradiction(view.cut.basis, &table)),
        Refusal::ProtectedRowUnreadable => return Err(rtdb_domain::scope::ProtectedRowUnreadable.into()),
        refusal => {
            if refusal == Refusal::EvidenceUnavailable {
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
            Ok(Receipt { reservation_guard, ..receipt })
        }
    }
}

fn ordered_frame(
    view: &View<'_>, input: &AdapterResolve<'_>, adapter: &AdapterSubmission, resolution: Resolution, time: AssignedTime,
) -> Result<Judged<SubmitFrame>> {
    let (request, position, now) = (input.request, input.position, input.now);
    let batch = match resolution {
        Resolution::Replay(_) => return Err(invalid_record()),
        Resolution::Validated { head } if judgment_step::answer_validation(adapter.publication_settlement.is_some()) => {
            return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Validated { head, fences: None })));
        }
        Resolution::Validated { head } => SubmitFrame::validated_publication(
            head, Version(position), time.time(), now, adapter,
        )?,
        Resolution::Append(batch) => {
            let batch = batch.at_log_position(Version(position)).ok_or_else(||
                Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The adapter batch must follow the applied prefix"))?;
            SubmitFrame::from_batch(batch).with_publication_manifest(adapter.publication_manifest)
        }
    };
    Ok(Judged::Continue(batch))
}

fn prepare_fences(
    view: &View<'_>, input: &AdapterResolve<'_>, adapter: &AdapterSubmission, batch: &SubmitFrame,
) -> Result<Option<(FenceEdits, FoldedFences)>> {
    let (request, submit, position) = (input.request, &adapter.submit, input.position);
    let fence_edits = if let BatchOutcome::Writes { .. } = batch.outcome() {
        let selected = submit.ops.as_slice();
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
    Ok(fence_edits)
}

fn bind_fences(
    input: &AdapterResolve<'_>, adapter: &AdapterSubmission, batch: &mut SubmitFrame, fence_edits: Option<(FenceEdits, FoldedFences)>,
) -> Result<Judged<Option<FenceEdits>>> {
    let (request, submit, position, committed_fence_head) = (input.request, &adapter.submit, input.position, input.committed_fence_head);
    let fence_edits = if let Some((edits, folded)) = fence_edits {
        if judgment_w50_step::answers_noop(folded.changed, submit.fence_only(), adapter.fences.claims.is_empty(),
            adapter.publication_manifest.is_some())
        {
            let (committed, states) = super::super::fences::committed_fence_noop(&edits, committed_fence_head, Version(position))?;
            let head = Head {
                cut: LogCut { log: LogId::of(committed.basis.database), through: committed.basis.version() },
                time: Some(committed.system_time),
            };
            return Ok(Judged::Answer(answer(&request.key, committed, Evidence::Validated {
                head, fences: Some(states),
            })));
        }
        batch.set_fences(folded.states);
        Some(edits)
    } else {
        None
    };
    Ok(Judged::Continue(fence_edits))
}

fn append_adapter<'v>(
    view: &View<'v>, vacant: Vacant<'v>, input: &AdapterResolve<'_>, adapter: &AdapterSubmission,
    admitted: Admitted<'_>, predecessor: &mut ViewPredecessor<'_, '_>, mut batch: SubmitFrame, time: AssignedTime,
    fence_edits: Option<FenceEdits>,
) -> Result<Decision<'v>> {
    let (request, submit, position, now, census_moment) = (input.request, &adapter.submit, input.position, input.now, input.census_moment);
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: batch.time() };
    let (outcome, Decided { metadata, effects, author }) = match batch.outcome() {
        BatchOutcome::Writes { writes, rows_owed, .. } => {
            let decided = match execute_writes(view, cut, input, adapter, admitted, writes, *rows_owed, fence_edits)? {
                Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
                Judged::Continue(decided) => decided,
            };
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
    batch.set_time_assignment(time)?;
    let frame = batch.encode()?;
    let evidence = batch.evidence(adapter::batch_digest(&frame));
    let typed = TypedArtifacts {
        publication_intent: request.retained_publication_intent(),
    };
    let erasure = erase_deadline(input, submit, cut, &effects, &batch)?;
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure,
        adapter: Some(evidence), reservation_guard: None, decision: None,
    };
    let census_moment = Timestamp(judgment_step::census_time(
        census_moment.map(|time| time.0), cut.system_time.0, view.meta().census_fold().moment_time().0,
    ));
    let fingerprint = *batch.fingerprint();
    // A scope the answer names is the denied arm's, whose rows no effect carries.
    let receipt_units = submit.denied_units(batch.outcome());
    let left = match batch.outcome() {
        BatchOutcome::Writes { writes, .. } => predecessor.left_counts(writes, cut.system_time),
        BatchOutcome::Refused(_) => Default::default(),
    };
    Ok(Decision::Append {
        tx: ResolvedTransact {
            fingerprint, receipt, metadata, effects, receipt_namespace: None, admitted_at: now, census_moment,
            receipt_units, ended_labels: Default::default(), dated_units: Vec::new(),
            request: Some(recorded),
            adapter_frame: Some(frame),
            opened: super::super::opened::Opened::requested(&input.canonical_request).leaving(left), appended: None,
        },
        typed: Some(typed),
        author,
        time,
        vacant,
    })
}

fn execute_writes(
    view: &View<'_>, cut: Cut, input: &AdapterResolve<'_>, adapter: &AdapterSubmission, admitted: Admitted<'_>,
    writes: &[adapter::Write], rows_owed: usize, fence_edits: Option<FenceEdits>,
) -> Result<Judged<Decided>> {
    let (request, position, submit, visibility) = (input.request, input.position, &adapter.submit, &adapter.visibility);
    // The tables the head places by their keys' places; a table this batch defines placed is placed from its define on.
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let mut then = Candidate::new(view, cut, None)?;

    let closed = closed_units(submit.ops.as_slice());
    match then.execute_adapter(lower(writes, &closed, position, cut.system_time, &placed)?, Author::typed(&admitted)) {
        Ok(()) => {}
        Err(NotApplied::Definition { table, .. }) => {
            let refusal = TableName::new(&table.schema, &table.table)
                .and_then(|table| submit.incompatible_definition(&table)).ok_or_else(invalid_record)?;
            return Ok(Judged::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
        }
        Err(NotApplied::Failed(error)) => return Err(error),
    }
    then.check_constraints(visibility)?;
    let decided = then.into_decided();
    let decided = finish_writes(view, cut, input, adapter, writes, rows_owed, fence_edits, &closed, decided)?;
    Ok(Judged::Continue(decided))
}

fn finish_writes(
    view: &View<'_>, cut: Cut, input: &AdapterResolve<'_>, adapter: &AdapterSubmission, writes: &[adapter::Write],
    rows_owed: usize, fence_edits: Option<FenceEdits>, closed: &BTreeSet<Vec<u8>>, mut decided: Decided,
) -> Result<Decided> {
    let (submit, position, witnessed_lower, counter_epoch) = (&adapter.submit, input.position, input.witnessed_lower, input.counter_epoch);
    let selected = submit.ops.as_slice();
    decided.metadata.set_globals(writes);
    if let Some(decision) = counter_decision(selected, adapter.fence_actor, witnessed_lower)? {
        use rtdb_fold_persisted::history::OwnerCounterEdit;
        use rtdb_typed_model::owner_counter::Tenure;
        let epoch = counter_epoch.filter(|epoch| judgment_step::valid_epoch(epoch.0)).ok_or_else(invalid_record)?;
        let tenure = Tenure { database: cut.basis.database, owner: HOME_OWNER, epoch: epoch.0 };
        let edit = OwnerCounterEdit { tenure, decision };
        view.meta().check_owner_counter_edit(&edit, cut.system_time)?;
        view.meta().require_owner_counter_room(&edit)?;
        rtdb_fold_persisted::history::DbHead::require_owner_counter_retry_bound(&edit)?;
        decided.metadata.set_owner_counter_edit(Some(edit));
    }
    if let Some(edits) = fence_edits {
        decided.metadata = decided.metadata.with_fence_edits(edits);
    }
    let digests = closed.iter().map(|unit| rtdb_storage_encoding::key_id::KeyId::of(unit).0).collect();
    decided.effects.extend(super::super::decide::router::erase_models(view, &super::super::decide::router::ErasedSamples::Units(&digests), Version(position))?);
    // The judge left rows of the closed units to later records of this database. Each version is a mask and a boundary
    // in the ledger's readers, and each part of the erase a few more.
    if judgment_step::record_debt(rows_owed) { decided.effects.push(Effect::RowsOwed { subjects: 3 * rows_owed as u64 }); }
    decided.metadata.set_instant_series(Version(position), writes);
    decided.metadata.set_custody_edep(adapter.custody_edep, &decided.effects);
    if let Some(settlement) = &adapter.publication_settlement {
        decided.metadata.settle_staging(settlement.clone());
    }
    Ok(decided)
}

fn erase_deadline(
    input: &AdapterResolve<'_>, submit: &adapter::Submit, cut: Cut, effects: &[Effect], batch: &SubmitFrame,
) -> Result<Option<Timestamp>> {
    let (witnessed_upper, legal_erasure_bound) = (input.witnessed_upper, input.legal_erasure_bound);
    // An erase's `t_e` is its witness ceiling (Logkeeper `Stamp`): every cutoff armed from it is bounded (R17).
    let erasure = if effects.iter().any(Effect::records_erasure) {
        crate::time_window::erase_stamp(cut.system_time, witnessed_upper)?;
        // The deadline runs from the request where the submit names an earlier one, and may lie before the commit already.
        let requested = match batch.outcome() {
            BatchOutcome::Writes { .. } => rtdb_typed_model::submit::erase_requested(&submit.ops),
            BatchOutcome::Refused(_) => None,
        };
        let from = runs_from(requested.map(|asked| asked.0), cut.system_time.0);
        Some(crate::time_window::erase_by(Timestamp(from), legal_erasure_bound)?)
    } else {
        None
    };
    Ok(erasure)
}

/// All principal-bearing arms use the same effective trust fold.
pub(super) fn revoked_action(
    revocations: &rtdb_fold_persisted::history::PrincipalRevocationCheckpoint,
    principal: &[u8; 32], writes_fence: bool, fences: &super::super::FencePremises,
) -> bool {
    (writes_fence || !fences.claims.is_empty()) && revocations.get(principal).is_some()
}

pub(super) fn counter_decision(
    ops: &[adapter::Mutation], actor: Option<rtdb_typed_model::fence::FenceActor>, witnessed_lo: Option<Timestamp>,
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
    use rtdb_typed_model::submit::decision::RefusalClass;
    match (RefusalClass::of(cause), cause) {
        (Some(RefusalClass::Fence), Refusal::Fence(cause)) => cause.anomaly(),
        (Some(RefusalClass::Capacity), _) => Anomaly::capacity_exceeded(),
        (Some(RefusalClass::OutsideEarly | RefusalClass::OutsideLate | RefusalClass::ClockExhausted), _) =>
            Anomaly::from_code(crate::errors::CLOCK_REFUSED, "The submission's requested time cannot be assigned"),
        (Some(RefusalClass::Fence) | None, _) => invalid_record(),
    }
}

fn index_building() -> Anomaly {
    Anomaly::from_code(crate::errors::INDEX_BUILDING, "A define names an index its table stages that is still being backfilled")
}

