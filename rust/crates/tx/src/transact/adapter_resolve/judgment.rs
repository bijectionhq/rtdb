//! Order a typed submission against its predecessor and interpret its verdict.

#[path = "judgment_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judgment_step;

use rtdb_query::client_write::{self, Admitted};
use super::super::{AdapterSubmissionOf, GuardedWriteOf};
use rtdb_storage_encoding::coord::HOME_OWNER;
use super::super::decide::author::Author;
use super::{*, closing_step::is_leg_live};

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

pub(in crate::transact) struct AdapterResolve<'a, S = adapter::Submit> {
    pub(in crate::transact) request: &'a GuardedWriteOf<S>,
    pub(in crate::transact) position: u64,
    /// The time the grant of `position` assigned; `None` where no grant assigned one, and the observed time assigns it here.
    pub(in crate::transact) time: Option<GrantedTime>,
    pub(in crate::transact) census_moment: Option<Timestamp>,
    pub(in crate::transact) witnessed_lower: Option<Timestamp>,
    /// The upper bound of the keeper witness the grant was taken under: an erase is stamped at it.
    pub(in crate::transact) witnessed_upper: Option<Timestamp>,
    pub(in crate::transact) now: Timestamp,
    pub(in crate::transact) legal_erasure_bound: std::time::Duration,
    pub(in crate::transact) counter_epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    pub(in crate::transact) answer_replays: Option<&'a super::super::answer_replay::AnswerReplays>,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned.
pub(in crate::transact) fn resolve_adapter<'v, S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'v>, vacant: Vacant<'v>, input: AdapterResolve<'_, S>,
) -> Result<Decision<'v>> {
    let request = input.request;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let admitted = match admit_adapter(view, &input, adapter)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(ready) => ready,
    };
    let (mut predecessor, resolution, time, commitments, arm_bytes) = match judge_adapter(view, &input, adapter, admitted)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(ordered) => ordered,
    };
    let batch = match ordered_frame(view, &input, adapter, resolution, time)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(batch) => batch,
    };
    append_adapter(
        view, vacant, &input, adapter, admitted, &mut predecessor, batch, time,
        commitments.as_ref(), arm_bytes.as_deref(),
    )
}

pub(super) fn incarnation_matches(
    meta: &rtdb_fold_persisted::history::DbHead, expected: Option<rtdb_submit::submit::DatabaseIncarnation>,
) -> bool {
    judgment_step::incarnation_admitted(expected.map(|expected| {
        let current = meta.database_incarnation();
        (expected.database == current.database, expected.marker == current.marker)
    }))
}

fn admit_adapter<'a, S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'_>, input: &AdapterResolve<'_, S>, adapter: &'a AdapterSubmissionOf<S>,
) -> Result<Judged<Admitted<'a>>> {
    let key = &input.request.key;
    let admitted = match admit_premises(view, input, adapter)? {
        Ok(admitted) => admitted,
        Err(refusal) => return Ok(Judged::Answer(answer(key, view.cut, Evidence::Unrecorded(refusal)))),
    };
    check_publication(view, adapter, input.census_moment)?;
    Ok(match refuse_unlabelled(adapter) {
        Some(refusal) => Judged::Answer(answer(key, view.cut, Evidence::Unrecorded(refusal))),
        None => Judged::Continue(admitted),
    })
}

/// The slot, the request, the retry key and the incarnation, in this order. The first one that fails names the refusal.
fn admit_premises<'a, S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'_>, input: &AdapterResolve<'_, S>, adapter: &'a AdapterSubmissionOf<S>,
) -> Result<std::result::Result<Admitted<'a>, Refusal>> {
    let admitted = super::receipt_admission::check_slot(view.cut, adapter, &input.request.key)
        .and_then(|()| client_write::admit(adapter.principal, adapter.submit.borrow()));
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(refusal) => return Ok(Err(refusal)),
    };
    if let Some(refusal) = key_refusal(input.request.admit_key(input.now, view.meta()))? { return Ok(Err(refusal)); }
    let same = incarnation_matches(view.meta(), adapter.expected_incarnation);
    Ok(if same { Ok(admitted) } else { Err(Refusal::IncarnationChanged) })
}

/// An expired key is an answer of the submission. Any other refusal of the key is an error.
fn key_refusal(admitted: std::result::Result<(), crate::ledger::SubmitRefusal>) -> Result<Option<Refusal>> {
    match admitted {
        Ok(()) => Ok(None),
        Err(crate::ledger::SubmitRefusal::KeyExpired { .. }) => Ok(Some(Refusal::KeyExpired)),
        Err(refusal) => Err(refusal.into()),
    }
}

fn check_publication<S>(view: &View<'_>, adapter: &AdapterSubmissionOf<S>, census_moment: Option<Timestamp>) -> Result<()> {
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
    let stands = adapter.publication_settlement.as_ref().map(|settlement| view.meta().staging_root() == &settlement.predecessor);
    if judgment_step::directory_moved(stands) {
        return Err(Anomaly::publication_moved(
            rtdb_value::error::PublicationMoveCause::Root,
            "The staged-publication directory moved during preparation",
        ));
    }
    Ok(())
}

fn refuse_unlabelled<S: std::borrow::Borrow<adapter::Submit>>(adapter: &AdapterSubmissionOf<S>) -> Option<Refusal> {
    let submit = adapter.submit.borrow();
    // The refusal comes before any global or counter is read, so it tells nothing of one.
    if !submit.admits_unlabelled_writes(&adapter.visibility) { return Some(Refusal::Unauthorized); }
    if !judgment_step::invalid_counter_context(adapter.publication_manifest.is_some(), adapter.expected_incarnation.is_some()) {
        return None;
    }
    let settles = submit.ops.iter().position(|op| matches!(op, adapter::Mutation::SettleOwnerCounter(_)));
    settles.map(|mutation| Refusal::InvalidMutation { mutation })
}

fn judge_adapter<'a, 'v, S: std::borrow::Borrow<adapter::Submit>>(
    view: &'a View<'v>, input: &AdapterResolve<'_, S>, adapter: &AdapterSubmissionOf<S>, admitted: Admitted<'_>,
) -> Result<Judged<(ViewPredecessor<'a, 'v>, Resolution, AssignedTime, Option<adapter::Commitments>, Option<Vec<u8>>)>> {
    let (request, position, now) = (input.request, input.position, input.now);
    let assignment = assign_time(view.cut, now, input.time)?;
    let assigned = assignment.ok().map(AssignedTime::time);
    let (rows, globals) = judgment_step::read_through(request.validates_only(), position);
    let mut predecessor = ViewPredecessor::read(
        view, request.key.clone(), adapter, assigned, input.answer_replays, rows.map(Version),
    )?;
    predecessor.global_through = Version(globals);
    let (resolved, commitments, arm_bytes) = resolve_reads(view, &mut predecessor, adapter, admitted, now, position, assignment)?;
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(refusal) => return Ok(Judged::Answer(refused_answer(view, &mut predecessor, request, adapter.submit.borrow(), refusal)?)),
    };
    let time = assignment.map_err(crate::system_time::time_refusal)?;
    Ok(Judged::Continue((predecessor, resolution, time, commitments, arm_bytes)))
}

/// The time of the decision, or the refusal of it that the judge can answer. A grant that the head does not cover is an error.
fn assign_time(
    head: Cut, now: Timestamp, granted: Option<GrantedTime>,
) -> Result<std::result::Result<AssignedTime, crate::system_time::TimeRefusal>> {
    match GrantedTime::at_head(head, now, granted) {
        Ok(assigned) => Ok(Ok(assigned)),
        Err(Ungranted::Refused(refusal)) => Ok(Err(refusal)),
        Err(Ungranted::Uncovered) => Err(invalid_record()),
    }
}

fn resolve_reads<S>(
    view: &View<'_>, predecessor: &mut ViewPredecessor<'_, '_>, adapter: &AdapterSubmissionOf<S>, admitted: Admitted<'_>,
    now: Timestamp, position: u64, assignment: std::result::Result<AssignedTime, crate::system_time::TimeRefusal>,
) -> Result<(std::result::Result<Resolution, Refusal>, Option<adapter::Commitments>, Option<Vec<u8>>)> {
    let assign = |_| assignment.map(AssignedTime::time).map_err(Refusal::from);
    let cached_fingerprint = std::cell::OnceCell::new();
    let fingerprint = |submit: &adapter::Submit| {
        let computed = cached_fingerprint
            .get_or_init(|| crate::adapter::ordered_fingerprint_and_commitments_with_arm(adapter, submit));
        computed.as_ref().map(|(digest, _, _)| *digest).map_err(Clone::clone)
    };
    loop {
        predecessor.awaited.take();
        predecessor.lacking.take();
        match SubmitJudge::judge_admitted(&*predecessor, &adapter.visibility, admitted, now, fingerprint, assign,
            Some(Version(position)), adapter.work.as_ref()) {
            Err(Refusal::BoundUnread { keys }) => predecessor.read_bound_rows(view, keys)?,
            Err(Refusal::UniqueUnread(reads)) => read_unique_counts(view, predecessor, reads)?,
            resolved => {
                let (commitments, arm_bytes) = digested_parts(cached_fingerprint.into_inner());
                return Ok((resolved, commitments, arm_bytes));
            }
        }
    }
}

fn read_unique_counts(
    view: &View<'_>, predecessor: &mut ViewPredecessor<'_, '_>, reads: impl IntoIterator<Item = UniqueRead>,
) -> Result<()> {
    let counts = all_read(reads.into_iter().map(|read| unique_count(view, read)))?;
    predecessor.unique_counts.extend(counts);
    Ok(())
}

/// The commitments and the arm that a fingerprint was computed from. None where the judge asked for no fingerprint.
fn digested_parts<D>(
    computed: Option<std::result::Result<(D, adapter::Commitments, Vec<u8>), Refusal>>,
) -> (Option<adapter::Commitments>, Option<Vec<u8>>) {
    match computed {
        Some(Ok((_, parts, arm))) => (Some(parts), Some(arm)),
        Some(Err(_)) | None => (None, None),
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

fn refused_answer<S>(
    view: &View<'_>, predecessor: &mut ViewPredecessor<'_, '_>, request: &GuardedWriteOf<S>, submit: &adapter::Submit, refusal: Refusal,
) -> Result<Receipt> {
    if let Some(fault) = refusal_fault(view.cut.basis, predecessor, submit, &refusal) { return Err(fault); }
    let reservation_guard = match &refusal {
        Refusal::AssertFailed { guard, .. } => submit.all_guards().nth(*guard).cloned(),
        _ => None,
    };
    let receipt = answer(&request.key, view.cut, Evidence::Unrecorded(refusal));
    Ok(Receipt { reservation_guard, ..receipt })
}

/// The error of a refusal that tells of this database and not of the submission.
fn refusal_fault(
    basis: Basis, predecessor: &mut ViewPredecessor<'_, '_>, submit: &adapter::Submit, refusal: &Refusal,
) -> Option<Anomaly> {
    match refusal {
        Refusal::StoredContradiction { table } => Some(super::super::checked::stored_contradiction(basis, table)),
        Refusal::ProtectedRowUnreadable => Some(rtdb_domain::scope::ProtectedRowUnreadable.into()),
        Refusal::EvidenceUnavailable => unread_evidence(basis, predecessor, submit),
        _ => None,
    }
}

/// The read that the judge waits for, before the piece that nothing read.
fn unread_evidence(basis: Basis, predecessor: &mut ViewPredecessor<'_, '_>, submit: &adapter::Submit) -> Option<Anomaly> {
    if let Some(error) = predecessor.awaited.take() { return Some(error); }
    let (piece, table) = predecessor.lacking.take()?;
    Some(super::super::checked::evidence_not_read(basis, piece, &table, &submit.tables()))
}

fn ordered_frame<S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'_>, input: &AdapterResolve<'_, S>, adapter: &AdapterSubmissionOf<S>, resolution: Resolution, time: AssignedTime,
) -> Result<Judged<SubmitFrame>> {
    let position = Version(input.position);
    let batch = match resolution {
        Resolution::Replay(_) => return Err(invalid_record()),
        Resolution::Validated { head } if judgment_step::answer_validation(adapter.publication_settlement.is_some()) =>
            return Ok(Judged::Answer(answer(&input.request.key, view.cut, Evidence::Validated { head }))),
        Resolution::Validated { head } => SubmitFrame::validated_publication(head, position, time.time(), input.now, adapter)?,
        Resolution::Append(batch) => appended_frame(batch, position)?.with_publication_manifest(adapter.publication_manifest),
    };
    Ok(Judged::Continue(batch))
}

fn appended_frame(batch: rtdb_query::judge::PreparedBatch, position: Version) -> Result<SubmitFrame> {
    let batch = batch.at_log_position(position).ok_or_else(||
        Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The adapter batch must follow the applied prefix"))?;
    Ok(crate::adapter::from_batch(batch))
}

fn append_adapter<'v, S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'v>, vacant: Vacant<'v>, input: &AdapterResolve<'_, S>, adapter: &AdapterSubmissionOf<S>,
    admitted: Admitted<'_>, predecessor: &mut ViewPredecessor<'_, '_>, mut batch: SubmitFrame, time: AssignedTime,
    commitments: Option<&adapter::Commitments>, arm_bytes: Option<&[u8]>,
) -> Result<Decision<'v>> {
    let (request, submit) = (input.request, adapter.submit.borrow());
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), input.position), system_time: batch.time() };
    let (outcome, Decided { metadata, effects, author }) = match apply_batch(view, cut, input, adapter, admitted, &batch)? {
        Judged::Answer(receipt) => return Ok(Decision::Answer(receipt)),
        Judged::Continue(applied) => applied,
    };
    let (recorded, frame) = seal_batch(&mut batch, request, &metadata, time, commitments, arm_bytes)?;
    let requested_bytes = recorded.as_bytes().len().saturating_add(submit.guards.len().saturating_mul(128));
    let frame_digest = adapter::batch_digest(&frame);
    let evidence = batch.evidence(frame_digest);
    let receipt = batch_receipt(input, cut, &effects, outcome, evidence)?;
    let census_moment = Timestamp(judgment_step::census_time(
        input.census_moment.map(|time| time.0), cut.system_time.0, view.meta().census_fold().moment_time().0,
    ));
    let fingerprint = *batch.fingerprint();
    // A scope the answer names is the denied arm's, whose rows no effect carries.
    let receipt_units = submit.denied_units(batch.outcome());
    let left = batch_left_counts(predecessor, batch.outcome(), cut.system_time);
    let opened = super::super::opened::Opened::preopened_author(requested_bytes, batch, commitments.cloned(), frame_digest).leaving(left);
    let tx = ResolvedTransact {
        fingerprint, receipt, metadata, effects, receipt_namespace: None, admitted_at: input.now, census_moment,
        receipt_units, ended_labels: Default::default(), dated_units: Vec::new(),
        request: Some(recorded), adapter_frame: Some(frame), opened, appended: None,
    };
    let typed = TypedArtifacts { publication_intent: request.retained_publication_intent() };
    Ok(Decision::Append { tx: Box::new(tx), typed: Some(typed), author, time, vacant })
}

/// What the outcome of `batch` does to the candidate. A refusal writes only the bounds that it reclaims.
fn apply_batch<S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'_>, cut: Cut, input: &AdapterResolve<'_, S>, adapter: &AdapterSubmissionOf<S>, admitted: Admitted<'_>,
    batch: &SubmitFrame,
) -> Result<Judged<(Outcome, Decided)>> {
    match batch.outcome() {
        BatchOutcome::Writes { writes, rows_owed, .. } => {
            Ok(match execute_writes(view, cut, input, adapter, admitted, writes, *rows_owed)? {
                Judged::Answer(receipt) => Judged::Answer(receipt),
                Judged::Continue(decided) => Judged::Continue((Outcome::Then, decided)),
            })
        }
        BatchOutcome::Refused(cause) => {
            let effects = reclaim_effects(batch.reclaimed_bounds(), cut)?;
            let decided = Decided { effects, author: Author::typed(&admitted), ..Decided::default() };
            Ok(Judged::Continue((Outcome::Refused { error: recorded_refusal(cause) }, decided)))
        }
    }
}

/// Binds `batch` to its metadata and its time, and answers the record of its request with the bytes of its frame.
/// The record keeps the arm this outcome applied, or the arm a bound had no room for, and commits to the rest.
fn seal_batch<S: std::borrow::Borrow<adapter::Submit>>(
    batch: &mut SubmitFrame, request: &GuardedWriteOf<S>, metadata: &Metadata, time: AssignedTime,
    commitments: Option<&adapter::Commitments>, arm_bytes: Option<&[u8]>,
) -> Result<(RecordedRequest, Vec<u8>)> {
    let (recorded, _has_premises) = RecordedRequest::encode_adapter_direct(
        request, Answered::of(batch.outcome()), commitments, arm_bytes,
    )?;
    batch.set_metadata_digest(metadata.submit_digest()?);
    batch.set_time_assignment(time)?;
    let frame = batch.encode()?;
    Ok((recorded, frame))
}

fn batch_receipt<S>(
    input: &AdapterResolve<'_, S>, cut: Cut, effects: &[Effect], outcome: Outcome, evidence: Evidence,
) -> Result<Receipt> {
    let erasure = erase_deadline(input, cut, effects)?;
    Ok(Receipt {
        key: input.request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure, adapter: Some(evidence), reservation_guard: None, decision: None,
    })
}

fn batch_left_counts(
    predecessor: &ViewPredecessor<'_, '_>, outcome: &BatchOutcome, at: Timestamp,
) -> crate::transact::left_counts::LeftCounts {
    match outcome {
        BatchOutcome::Writes { writes, .. } => predecessor.left_counts(writes, at),
        BatchOutcome::Refused(_) => Default::default(),
    }
}

fn execute_writes<S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'_>, cut: Cut, input: &AdapterResolve<'_, S>, adapter: &AdapterSubmissionOf<S>, admitted: Admitted<'_>,
    writes: &[adapter::Write], rows_owed: usize,
) -> Result<Judged<Decided>> {
    let (request, position, submit, visibility) = (input.request, input.position, adapter.submit.borrow(), &adapter.visibility);
    // The tables the head places by their keys' places; a table this batch defines placed is placed from its define on.
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let mut then = Candidate::new(view, cut)?;

    let closed = closed_units(submit.ops.as_slice());
    match then.execute_adapter_batch(lower_batch(writes, &closed, position, cut.system_time, &placed)?, &closed, Author::typed(&admitted)) {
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
    let decided = finish_writes(view, cut, input, adapter, writes, rows_owed, &closed, decided)?;
    Ok(Judged::Continue(decided))
}

fn finish_writes<S: std::borrow::Borrow<adapter::Submit>>(
    view: &View<'_>, cut: Cut, input: &AdapterResolve<'_, S>, adapter: &AdapterSubmissionOf<S>, writes: &[adapter::Write],
    rows_owed: usize, closed: &BTreeSet<Vec<u8>>, mut decided: Decided,
) -> Result<Decided> {
    let (selected, position) = (adapter.submit.borrow().ops.as_slice(), Version(input.position));
    decided.metadata.set_globals(writes);
    if let Some(decision) = counter_decision(selected, adapter.counter_actor, input.witnessed_lower)? {
        decided.metadata.set_owner_counter_edit(Some(counter_edit(view, cut, input.counter_epoch, decision)?));
    }
    let digests = closed.iter().map(|unit| rtdb_storage_encoding::key_id::KeyId::of(unit).0).collect();
    decided.effects.extend(super::super::decide::router::erase_models(view, &super::super::decide::router::ErasedSamples::Units(&digests), position)?);
    // The judge left rows of the closed units to later records of this database. Each version is a mask and a boundary
    // in the ledger's readers, and each part of the erase a few more.
    if judgment_step::record_debt(rows_owed) { decided.effects.push(Effect::RowsOwed { subjects: 3 * rows_owed as u64 }); }
    decided.metadata.set_instant_series(position, writes);
    if let Some(settlement) = &adapter.publication_settlement {
        decided.metadata.settle_staging(settlement.clone());
    }
    Ok(decided)
}

/// The edit of the home owner's counters under the epoch of its writer, once the head has room for it.
fn counter_edit(
    view: &View<'_>, cut: Cut, epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    decision: rtdb_fold_persisted::history::CounterDecision,
) -> Result<rtdb_fold_persisted::history::OwnerCounterEdit> {
    use rtdb_fold_persisted::history::{DbHead, OwnerCounterEdit};
    let epoch = epoch.filter(|epoch| judgment_step::valid_epoch(epoch.0)).ok_or_else(invalid_record)?;
    let tenure = rtdb_bounds::owner_counter::Tenure { database: cut.basis.database, owner: HOME_OWNER, epoch: epoch.0 };
    let edit = OwnerCounterEdit { tenure, decision };
    view.meta().check_owner_counter_edit(&edit, cut.system_time)?;
    view.meta().require_owner_counter_room(&edit)?;
    DbHead::require_owner_counter_retry_bound(&edit)?;
    Ok(edit)
}

fn erase_deadline<S>(
    input: &AdapterResolve<'_, S>, cut: Cut, effects: &[Effect],
) -> Result<Option<Timestamp>> {
    let (witnessed_upper, legal_erasure_bound) = (input.witnessed_upper, input.legal_erasure_bound);
    // An erase's `t_e` is its witness ceiling (Logkeeper `Stamp`): every cutoff armed from it is bounded (R17).
    let erasure = if effects.iter().any(Effect::records_erasure) {
        crate::time_window::erase_stamp(cut.system_time, witnessed_upper)?;
        Some(crate::time_window::erase_by(cut.system_time, legal_erasure_bound)?)
    } else {
        None
    };
    Ok(erasure)
}

pub(super) fn counter_decision(
    ops: &[adapter::Mutation], actor: Option<rtdb_bounds::owner_counter::CounterActor>, witnessed_lo: Option<Timestamp>,
) -> Result<Option<rtdb_fold_persisted::history::CounterDecision>> {
    use rtdb_fold_persisted::history::CounterDecision;
    if let [adapter::Mutation::SettleOwnerCounter(settlement)] = ops {
        let witnessed_lo = witnessed_lo.ok_or_else(invalid_record)?;
        return Ok(Some(CounterDecision::Settle { settlement: settlement.clone(), witnessed_lo }));
    }
    let adds = ops.iter().filter_map(added_counter).collect::<Vec<_>>();
    if !judgment_step::needs_actor(adds.len()) { return Ok(None); }
    Ok(Some(CounterDecision::Add { actor: actor.ok_or_else(invalid_record)?, adds }))
}

fn added_counter(op: &adapter::Mutation) -> Option<rtdb_bounds::owner_counter::Add> {
    match op {
        adapter::Mutation::AddOwnerCounter(add) => Some(add.clone()),
        _ => None,
    }
}

/// The refusal that the receipt of a submission records beside its typed `cause`. A cause that no submission records is a
/// fault of the record.
pub(in crate::transact) fn recorded_refusal(cause: &Refusal) -> Anomaly {
    use rtdb_submit::submit::decision::RefusalClass;
    match RefusalClass::of(cause) {
        Some(RefusalClass::Capacity) => Anomaly::capacity_exceeded(),
        Some(RefusalClass::OutsideEarly | RefusalClass::OutsideLate | RefusalClass::ClockExhausted) =>
            Anomaly::from_code(crate::errors::CLOCK_REFUSED, "The submission's requested time cannot be assigned"),
        None => invalid_record(),
    }
}

fn index_building() -> Anomaly {
    Anomaly::from_code(crate::errors::INDEX_BUILDING, "A define names an index its table stages that is still being backfilled")
}

