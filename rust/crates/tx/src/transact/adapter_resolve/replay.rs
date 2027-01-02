//! Validate a resolved record against its authenticated typed submit frame.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w50_step;

use rtdb_storage_encoding::{coord::HOME_OWNER, id::{Iid, PlacementClass}};
use rtdb_domain::retry_identity::same_slot;
use super::*;
use super::licence::{Asks, By, Change, Occasion, Ruling, licensed, names, ruling};

use rtdb_fold_persisted::head::HeadState;
use crate::transact::erasure_ids as erasures;
use record_step::Placing;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w32_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w49_step;
use replay_w32_step::Page;

fn owner_of(table: &TableName) -> rtdb_bounds::client_write::gate::Owner {
    rtdb_bounds::client_write::owner(&table.schema, &table.name)
}

/// The kind under which an incident counts `change`.
fn kind_of(change: Change) -> crate::unexplained::Kind {
    use crate::unexplained::Kind;

    match change {
        Change::Put => Kind::Put,
        Change::Erase => Kind::Erase,
        Change::Drop => Kind::Drop,
        Change::RemoveAlways | Change::RemoveFromCommit | Change::RemoveInterval | Change::EndExpiries => Kind::Remove,
        // No replay reports a fold or a declaration: it passes or it is refused.
        Change::Fold | Change::Declare => Kind::Put,
    }
}

/// The ordered prefix and opaque suffix identify one storage key (row_key::one_row).
/// Keep every operation at an address, since removals can carry different intervals and units.
struct NamedOperation<'a> {
    address: (&'a TableName, &'a [u8], &'a [u8]),
    op: &'a adapter::Mutation,
}

/// What the operations of an applied arm ask for.
#[derive(Default)]
struct Asked<'a> {
    rows: Vec<NamedOperation<'a>>,
    /// Maintenance pages can also name synthetic ledger rows.
    pages: BTreeSet<(TableName, Vec<u8>)>,
    dropped: BTreeSet<&'a TableName>,
    /// The erases by each unit that they name, since an erase writes any number of rows.
    erases: BTreeMap<&'a [u8], Vec<&'a adapter::EraseScope>>,
}

impl<'a> Asked<'a> {
    fn by(ops: &'a [adapter::Mutation]) -> Self {
        use adapter::Mutation;
        let mut asked = Self::default();
        for op in ops {
            match op {
                Mutation::Put { table, row: adapter::PutRow { key, .. } } | Mutation::Delete { table, key, .. }
                | Mutation::Retract { table, key, .. } | Mutation::AtomicAdd(adapter::AtomicAdd { table, key, .. }) =>
                    asked.rows.push(NamedOperation { address: (table, &key.prefix, &key.suffix), op }),
                Mutation::InstantSeries(edit) =>
                    asked.rows.push(NamedOperation { address: (&edit.table, &edit.place, &edit.series_id), op }),
                Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) =>
                    asked.pages.append(&mut adapter::row_addresses([op])),
                Mutation::DropTable { table, .. } => { asked.dropped.insert(table); }
                Mutation::Erase(erase) => {
                    for unit in &erase.scope_keys { asked.erases.entry(unit.as_slice()).or_default().push(erase); }
                }
                Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
                | Mutation::ActivateIndexStage(_) | Mutation::RequireUnique(_) | Mutation::SetGlobal { .. }
                | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => {}
            }
        }
        asked.rows.sort_unstable_by_key(|row| row.address);
        asked
    }

    fn drops(&self, table: &TableName) -> bool { self.dropped.contains(table) }

    /// What the operations say of a put to the row.
    fn puts(&self, table: &TableName, key: &typed::PrimaryKey) -> Asks {
        let address = (table, key.prefix.as_slice(), key.suffix.as_slice());
        let row = self.rows.binary_search_by(|row| row.address.cmp(&address)).is_ok()
            || (!self.pages.is_empty() && self.pages.contains(&(table.clone(), key.encoded())));
        Asks { row, table: self.drops(table), units: false }
    }

    fn deletes(&self, table: &TableName, key: &[u8], units: &BTreeSet<Vec<u8>>) -> bool {
        self.removals(table, key).any(|op| matches!(op, adapter::Mutation::Delete { units: carried, .. } if carried == units))
    }

    /// Whether an operation asks for a delete of the row over `valid`. The deciding view chooses the all-time span for a table
    /// without valid time, and the span from the commit for one with it.
    fn ends(&self, table: &TableName, key: &[u8], units: &BTreeSet<Vec<u8>>, valid: &adapter::DeleteValidTime, time: Timestamp) -> bool {
        match valid {
            adapter::DeleteValidTime::All | adapter::DeleteValidTime::FromCommit => self.deletes(table, key, units),
            adapter::DeleteValidTime::Interval(valid) => self.retracts(table, key, units, *valid, time),
        }
    }

    /// Whether a retract of the row carries `units` and asks for all of `valid`, once its ends are resolved at `time`.
    fn retracts(&self, table: &TableName, key: &[u8], units: &BTreeSet<Vec<u8>>, valid: typed::ValidTime, time: Timestamp) -> bool {
        self.removals(table, key).any(|op| match op {
            adapter::Mutation::Retract { from, to, units: carried, .. } => carried == units
                && adapter::Instant::retract_interval(*from, *to, time)
                    .is_some_and(|requested| requested.intersection(valid) == Some(valid)),
            _ => false,
        })
    }

    fn removals(&self, table: &TableName, key: &[u8]) -> impl Iterator<Item = &'a adapter::Mutation> + '_ {
        let matching = rtdb_storage_encoding::index_key::split_ordered_component_cow(key).and_then(|(prefix, suffix)| {
            let address = (table, prefix.as_ref(), suffix);
            let first = self.rows.partition_point(|row| row.address < address);
            let past = self.rows.partition_point(|row| row.address <= address);
            self.rows.get(first..past)
        });
        matching.unwrap_or_default().iter().map(|row| row.op)
    }

    fn erases(&self, units: &BTreeSet<Vec<u8>>) -> bool {
        // One erase names every unit of the write, so each erase that names the first of them is asked.
        units.first().is_some_and(|unit| self.erases.get(unit.as_slice()).into_iter().flatten().any(|erase| units.is_subset(&erase.scope_keys)))
    }
}

/// Borrowed view of a live author-side adapter submission for `BeforeAppend` checking,
/// avoiding cloning `submit.ops` or decoding the `RecordedRequest` bytes that were just encoded.
pub(in crate::transact) struct AuthorSubmission<'a> {
    pub(in crate::transact) key: &'a rtdb_domain::retry_identity::RetryIdentity,
    pub(in crate::transact) principal: [u8; 32],
    pub(in crate::transact) expected_incarnation: Option<rtdb_submit::submit::DatabaseIncarnation>,
    pub(in crate::transact) counter_actor: Option<rtdb_bounds::owner_counter::CounterActor>,
    pub(in crate::transact) publication_manifest: Option<[u8; 32]>,
    pub(in crate::transact) fingerprint: [u8; 32],
    pub(in crate::transact) has_premises: bool,
    pub(in crate::transact) submit: &'a adapter::Submit,
}

/// Unified borrowed view over either a decoded [`RecordedSubmission`] or a live [`AuthorSubmission`].
struct SubmissionView<'a> {
    principal: &'a [u8; 32],
    expected_incarnation: Option<rtdb_submit::submit::DatabaseIncarnation>,
    counter_actor: Option<rtdb_bounds::owner_counter::CounterActor>,
    publication_manifest: Option<[u8; 32]>,
    answered: Answered,
    has_premises: bool,
    submit: &'a adapter::Submit,
    kept_ops: &'a [adapter::Mutation],
}

impl<'a> SubmissionView<'a> {
    fn from_recorded(sub: &'a RecordedSubmission) -> Self {
        Self {
            principal: &sub.principal,
            expected_incarnation: sub.expected_incarnation,
            counter_actor: sub.counter_actor,
            publication_manifest: sub.publication_manifest,
            answered: sub.answered,
            has_premises: submission_step::recorded_premises(sub.answered, sub.sole().is_some()),
            submit: &sub.submit,
            kept_ops: sub.kept_ops(),
        }
    }

    fn from_author(author: &'a AuthorSubmission<'a>, answered: Answered) -> Self {
        let kept_ops: &[adapter::Mutation] = if submission_step::kept(answered) { &author.submit.ops } else { &[] };
        let has_counter = kept_ops.iter().any(|op| matches!(op, adapter::Mutation::AddOwnerCounter(_)));
        let counter_actor = submission_step::counter_actor(has_counter, author.counter_actor);
        Self {
            principal: &author.principal,
            expected_incarnation: author.expected_incarnation,
            counter_actor,
            publication_manifest: author.publication_manifest,
            answered,
            has_premises: author.has_premises,
            submit: author.submit,
            kept_ops,
        }
    }

    fn sole(&self) -> Option<&'a adapter::Submit> {
        submission_step::sole(self.answered, self.has_premises, self.submit)
    }

    fn maintenance(&self) -> Option<&'a adapter::Submit> {
        submission_step::maintenance(
            self.sole(), *self.principal == adapter::SWEEP_PRINCIPAL, self.publication_manifest.is_some(),
        )
    }

    fn kept_ops(&self) -> &'a [adapter::Mutation] { self.kept_ops }
}

/// The checks a follower makes of an adapter record against the submit frame it carries, with no prior rows: the
/// frame decodes and binds the request, the receipt is the frame's, and a whole record repeats every lowered storage definition and row effect in order.
/// A record without a frame carries no adapter receipt.
///
/// A check that is newer than records which this build opens may refuse a record only [`Occasion::BeforeAppend`]. Of a record
/// that the log holds it reports the finding as an incident, and it refuses what each earlier build refused.
pub(in crate::transact) fn check_record(
    tx: &ResolvedTransact, view: &rtdb_fold_persisted::head::HeadState, order: crate::model::RecordOrder, reports: Option<&crate::unexplained::Reports>,
) -> Result<()> {
    check_record_with_author(tx, view, order, reports, None)
}

pub(in crate::transact) fn check_record_with_author(
    tx: &ResolvedTransact, view: &rtdb_fold_persisted::head::HeadState, order: crate::model::RecordOrder,
    reports: Option<&crate::unexplained::Reports>, author: Option<&AuthorSubmission<'_>>,
) -> Result<()> {
    let occasion = replay_occasion(reports.is_some());
    let head = order.head();
    let meta = &view.meta;
    if meta.placed() { return Err(rtdb_format_keys::log_record::extension_unsupported()); }
    let (Some(frame), Some(frame_bytes)) = (tx.submit_frame()?, &tx.adapter_frame) else {
        return check_unframed(tx);
    };
    if let Some(author) = author {
        check_author_identity(tx, author, head)?;
        let adapter = SubmissionView::from_author(author, Answered::of(frame.outcome()));
        return check_submission_view(tx, view, &adapter, frame, frame_bytes, order, occasion, reports);
    }
    let request = tx.decoded_request().map_err(|_| invalid_record())?;
    check_typed_identity(tx, request, head)?;
    let recorded = request.submission().ok_or_else(invalid_record)?;
    let adapter = SubmissionView::from_recorded(recorded);
    check_submission_view(tx, view, &adapter, frame, frame_bytes, order, occasion, reports)
}

fn replay_occasion(recorded: bool) -> Occasion {
    if recorded { Occasion::Recorded } else { Occasion::BeforeAppend }
}

#[allow(clippy::too_many_arguments)]
fn check_submission_view(
    tx: &ResolvedTransact, view: &HeadState, adapter: &SubmissionView<'_>, frame: &SubmitFrame,
    frame_bytes: &[u8], order: crate::model::RecordOrder, occasion: Occasion,
    reports: Option<&crate::unexplained::Reports>,
) -> Result<()> {
    check_submission(tx, view, adapter, frame, frame_bytes, order)?;
    check_maintenance(adapter, frame, &tx.receipt)?;
    match frame.outcome() {
        BatchOutcome::Writes { writes, adds: added, erasures, .. } => {
            check_applied(tx, view, adapter, frame, writes, added, erasures, occasion, reports)
        }
        BatchOutcome::Refused(cause) => check_refused(tx, adapter, frame, cause),
    }
}

fn check_author_identity(tx: &ResolvedTransact, author: &AuthorSubmission<'_>, head: Cut) -> Result<()> {
    tx.request.as_ref().ok_or_else(invalid_record)?;
    if !submission_step::author_matches(
        super::receipt_admission::check_seat(head, &author.principal, author.submit, author.key).is_ok(),
        same_slot(author.key.as_bytes(), None, tx.receipt.key.as_bytes(), tx.receipt_namespace),
        author.fingerprint == tx.fingerprint,
    ) {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_unframed(tx: &ResolvedTransact) -> Result<()> {
    if replay_w50_step::requires_frame(
        tx.receipt.adapter.is_some(), tx.staging_settlement().is_some(), tx.has_erasure_staging_release(),
        tx.metadata.sets_globals(), tx.metadata.owner_counter_edit().is_some(),
    ) { return Err(invalid_record()); }
    Ok(())
}

fn check_submission(
    tx: &ResolvedTransact, view: &HeadState, adapter: &SubmissionView<'_>, frame: &SubmitFrame,
    frame_bytes: &[u8], order: crate::model::RecordOrder,
) -> Result<()> {
    let meta = &view.meta;
    if !super::judgment::incarnation_matches(meta, adapter.expected_incarnation) {
        return Err(invalid_record());
    }
    // The record keeps the arm its own frame says was applied or full, and no other.
    if adapter.answered != Answered::of(frame.outcome()) {
        return Err(invalid_record());
    }
    check_receipt_image(tx, adapter, frame, frame_bytes, order)
}

fn check_receipt_image(
    tx: &ResolvedTransact, adapter: &SubmissionView<'_>, frame: &SubmitFrame, frame_bytes: &[u8], order: crate::model::RecordOrder,
) -> Result<()> {
    let (principal, submit) = (adapter.principal, adapter.submit);
    frame.check_metadata_digest(tx.metadata.submit_digest()?)?;
    let receipt = &tx.receipt;
    crate::transact::outcome::check_adapter_receipt(receipt)?;
    check_manifest(tx, adapter, frame, order)?;
    let frame_digest = tx.opened.author_frame_digest().unwrap_or_else(|| adapter::batch_digest(frame_bytes));
    require_record(record_step::receipt_agrees(
        frame.principal() == principal, frame.retry_key() == &submit.retry_key,
        frame.fingerprint() == &tx.fingerprint, receipt.adapter == Some(frame.evidence(frame_digest)),
    ))
}

fn require_record(valid: bool) -> Result<()> {
    if valid { Ok(()) } else { Err(invalid_record()) }
}

fn check_manifest(tx: &ResolvedTransact, adapter: &SubmissionView<'_>, frame: &SubmitFrame, order: crate::model::RecordOrder) -> Result<()> {
    let manifest = adapter.publication_manifest;
    let refund = tx.staging_settlement().map(|edit| record_step::gives_back(
        edit.decision_time().is_some(), edit.next.charged_bytes(), edit.predecessor.charged_bytes(),
    ));
    require_record(record_step::manifest_agrees(
        frame.matches_order(&order), frame.publication_manifest() == manifest, refund,
        manifest.is_some(), tx.has_erasure_staging_release(),
    ))
}

fn check_maintenance(adapter: &SubmissionView<'_>, frame: &SubmitFrame, receipt: &Receipt) -> Result<()> {
    let submit = adapter.submit;
    check_sweep_time(adapter, frame, receipt)?;
    check_bound_maintenance(adapter, frame)?;
    if submit.names_index_activation().is_some() && !valid_activation(adapter, frame) {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_sweep_time(adapter: &SubmissionView<'_>, frame: &SubmitFrame, receipt: &Receipt) -> Result<()> {
    let entries = adapter.maintenance().and_then(adapter::Submit::sweep_entries);
    require_record(record_step::maintenance_written(
        adapter.submit.names_sweep().is_some(),
        entries.is_some_and(|entries| entries.iter().all(|entry| entry.expires <= receipt.system_time.0)),
        matches!(frame.outcome(), BatchOutcome::Writes { .. }),
    ))
}

fn check_bound_maintenance(adapter: &SubmissionView<'_>, frame: &SubmitFrame) -> Result<()> {
    require_record(record_step::maintenance_written(
        adapter.submit.names_bound_reclaim().is_some(),
        adapter.maintenance().and_then(adapter::Submit::bound_reclaim).is_some(),
        matches!(frame.outcome(), BatchOutcome::Writes { .. }),
    ))?;
    check_seed_frame(adapter, frame)
}

fn check_seed_frame(adapter: &SubmissionView<'_>, frame: &SubmitFrame) -> Result<()> {
    let submit = adapter.submit;
    if submit.names_bound_seed().is_some() && (
        !matches!((adapter.maintenance().and_then(adapter::Submit::bound_seed), frame.outcome()), (Some(page), BatchOutcome::Writes { writes, .. })
            if seeds_only(page, writes))
    ) {
        return Err(invalid_record());
    }
    Ok(())
}

fn valid_activation(adapter: &SubmissionView<'_>, frame: &SubmitFrame) -> bool {
    match frame.outcome() {
        BatchOutcome::Writes { writes, .. } => activation_writes(adapter, writes),
        BatchOutcome::Refused(_) => false,
    }
}

fn activation_writes(adapter: &SubmissionView<'_>, writes: &[adapter::Write]) -> bool {
    let [adapter::Write::Define {
        def, lineage: adapter::Lineage::Evolves { adds, staged, .. }, visibility: None, ..
    }, ends @ ..] = writes else { return false; };
    let Some(expiry) = adapter.maintenance().and_then(adapter::Submit::index_activation) else { return false; };
    record_step::activation_shape(
        !adds.is_empty(), ends.iter().all(is_bound_end), expiry.table == def.table,
        staged.iter().any(|stage| stage.index.name == expiry.name),
    )
}

fn is_bound_end(write: &adapter::Write) -> bool {
    matches!(write, adapter::Write::Put { table, .. } if *table == rtdb_bounds::bound::bound_ends_table().table)
}

fn check_applied(
    tx: &ResolvedTransact, view: &HeadState, adapter: &SubmissionView<'_>, frame: &SubmitFrame,
    writes: &[adapter::Write], added: &[adapter::AddResult], erasures: &[[u8; 16]], occasion: Occasion,
    reports: Option<&crate::unexplained::Reports>,
) -> Result<()> {
    let receipt = &tx.receipt;
    let manifest = adapter.publication_manifest;
    require_record(record_step::applied_staging(manifest.is_some(), tx.staging_settlement().is_some()))?;
    let ops = submission_step::applied_ops(adapter.answered, adapter.kept_ops()).ok_or_else(invalid_record)?;
    let unexplained = check_changes(
        adapter.sole(), ops, writes, receipt.system_time, occasion,
    )?;
    let applied = frame.head();
    check_ordinals(ops, added, erasures, applied)?;
    check_counter(tx, view, adapter, ops)?;
    check_globals(tx, ops, writes)?;
    check_definitions(tx, writes)?;
    check_lowering(tx, view, ops, writes, applied)?;
    if let Some(reports) = reports {
        let unexplained = unexplained.into_iter().map(|(table, change)| (table.to_string(), kind_of(change))).collect();
        reports.report(receipt.basis.database_id(), receipt.basis.position(), &unexplained);
    }
    Ok(())
}

fn check_ordinals(ops: &[adapter::Mutation], added: &[adapter::AddResult], erasures: &[[u8; 16]], applied: Head) -> Result<()> {
    let mut adds = added.iter();
    let mut erased = erasures;
    for (ordinal, op) in ops.iter().enumerate() {
        if let adapter::Mutation::AtomicAdd(spec) = op {
            let add = adds.next().ok_or_else(invalid_record)?;
            require_record(record_step::add_agrees(
                record_step::answers_operation(add.mutation_ordinal, ordinal), spec.delta == add.effective_delta,
            ))?;
        }
        if let adapter::Mutation::Erase(_) = op {
            erased = erasures::take(erased, applied.cut.through, ordinal).ok_or_else(invalid_record)?;
        }
    }
    require_record(replay_w50_step::ordinals_complete(adds.next().is_some(), erased.len()))
}

fn check_counter(tx: &ResolvedTransact, view: &HeadState, adapter: &SubmissionView<'_>, ops: &[adapter::Mutation]) -> Result<()> {
    let owner = adapter.submit.owner_counter_settlement().map_or(HOME_OWNER, |settlement| settlement.serving_owner);
    let edit = tx.metadata.owner_counter_edit();
    if owner != HOME_OWNER { return require_record(edit.is_none()); }
    let expected = super::judgment::counter_decision(ops, adapter.counter_actor, counter_lower(tx))?;
    require_record(edit.map(|edit| &edit.decision) == expected.as_ref())?;
    if let Some(edit) = edit {
        require_record(change_step::tenure_fits(edit.tenure.owner == owner, edit.tenure.database == tx.receipt.basis.database))?;
        view.meta.check_owner_counter_edit(edit, tx.receipt.system_time)?;
    }
    Ok(())
}

fn counter_lower(tx: &ResolvedTransact) -> Option<Timestamp> {
    use rtdb_fold_persisted::history::CounterDecision;
    let (edit, receipt) = (tx.metadata.owner_counter_edit(), &tx.receipt);
    edit.and_then(|edit| match &edit.decision {
        CounterDecision::Settle { witnessed_lo, .. } => Some(*witnessed_lo),
        CounterDecision::Add { .. } => None,
    }).filter(|lo| record_step::is_reached(lo.0, receipt.system_time.0))
}

fn check_globals(tx: &ResolvedTransact, ops: &[adapter::Mutation], writes: &[adapter::Write]) -> Result<()> {
    if !has_global_work(tx, ops, writes) { return Ok(()); }
    let receipt = &tx.receipt;
    let declared = declared_globals(ops);
    let mut applied_globals = super::super::Metadata::default();
    applied_globals.set_globals(writes);
    applied_globals.set_instant_series(receipt.basis.version(), writes);
    require_record(applied_globals.same_instant_series(&tx.metadata))?;
    require_record(instant_edits_agree(tx, ops))?;
    check_global_values(tx, &applied_globals, &declared)
}

fn has_global_work(tx: &ResolvedTransact, ops: &[adapter::Mutation], writes: &[adapter::Write]) -> bool {
    record_step::globals_needed(
        ops.iter().any(|op| matches!(op, adapter::Mutation::SetGlobal { .. } | adapter::Mutation::InstantSeries(_))),
        writes.iter().any(|write| matches!(write, adapter::Write::SetGlobal { .. } | adapter::Write::InstantSeries(_))),
        tx.metadata.globals().is_some(), !tx.metadata.instant_edits().is_empty(),
    )
}

fn declared_globals(ops: &[adapter::Mutation]) -> BTreeMap<Vec<u8>, [u8; 32]> {
    ops.iter().filter_map(|op| {
        let adapter::Mutation::SetGlobal { key, value_digest } = op else { return None; };
        Some((key.clone(), *value_digest))
    }).collect()
}

fn instant_edits_agree(tx: &ResolvedTransact, ops: &[adapter::Mutation]) -> bool {
    let requested = ops.iter().filter_map(|op| {
        let adapter::Mutation::InstantSeries(edit) = op else { return None; };
        Some(edit.at_commit(tx.receipt.system_time.0))
    });
    requested.eq(tx.metadata.instant_edits().iter().cloned().map(Some))
}

fn check_global_values(
    tx: &ResolvedTransact, applied_globals: &super::super::Metadata, declared: &BTreeMap<Vec<u8>, [u8; 32]>,
) -> Result<()> {
    if applied_globals.globals() != tx.metadata.globals()
        || applied_globals.globals().map(|changes| &changes.0) != (!declared.is_empty()).then_some(declared)
    {
        return Err(invalid_record());
    }
    Ok(())
}

fn is_definition(write: &adapter::Write) -> bool {
    matches!(write, adapter::Write::Define { .. })
}

fn check_definitions(tx: &ResolvedTransact, writes: &[adapter::Write]) -> Result<()> {
    if !writes.iter().any(is_definition) { return Ok(()); }
    check_definition_images(tx, writes)
}

fn check_definition_images(tx: &ResolvedTransact, writes: &[adapter::Write]) -> Result<()> {
    let grounds = definition_grounds(tx);
    for write in writes {
        if let adapter::Write::Define { def, uncovered_fields, .. } = write {
            let id = cells::definition_id(&def.table);
            let ground = grounds.get(id.as_slice()).ok_or_else(invalid_record)?;
            let stored = cells::decode_definition(ground)?;
            require_record(&stored.uncovered_fields == uncovered_fields)?;
        }
        check_visibility(tx, write)?;
    }
    Ok(())
}

fn check_visibility(tx: &ResolvedTransact, write: &adapter::Write) -> Result<()> {
    if let adapter::Write::Define { def, visibility: Some(expected), .. } = write {
        let table = def.table.table_ref();
        let actual = tx.metadata.defines().iter().rev().find(|(defined, _)| *defined == table)
            .and_then(|(_, definition)| definition.visibility.as_ref());
        if actual != Some(expected) { return Err(invalid_record()); }
    }
    Ok(())
}

fn definition_grounds(tx: &ResolvedTransact) -> BTreeMap<&[u8], &StructFields<Value>> {
    let mut grounds = BTreeMap::<&[u8], &StructFields<Value>>::new();
    let catalog = cells::definitions_table_ref();
    for effect in &tx.effects {
        if let Effect::Put { table, cells, .. } = effect && table == catalog && let Some(Value::Binary(key)) = cells.get("_id") {
            grounds.entry(key).or_insert(cells);
        }
    }
    grounds
}

fn check_lowering(tx: &ResolvedTransact, view: &HeadState, ops: &[adapter::Mutation], writes: &[adapter::Write], applied: Head) -> Result<()> {
    let receipt = &tx.receipt;
    let cut = receipt.timed_cut();
    // Match deletes over their exact valid-time interval as well as their keys.
    let from_commit = rtdb_value::time::Interval::new(receipt.system_time, Timestamp::MAX)?;
    let closed = closed_units(ops);
    if record_step::direct_batch(!closed.is_empty(), !tx.metadata.defines().is_empty())
        && check_plain_puts_fast(tx, view, writes, cut, from_commit, applied.cut.through.0)
    {
        return Ok(());
    }
    check_lowered_rows(tx, view, writes, applied, from_commit, &closed)
}

fn check_lowered_rows(
    tx: &ResolvedTransact, view: &HeadState, writes: &[adapter::Write], applied: Head,
    from_commit: Interval, closed: &BTreeSet<Vec<u8>>,
) -> Result<()> {
    let receipt = &tx.receipt;
    let cut = receipt.timed_cut();
    let placed = |table: &TableRef| view.snapshot().placement(table).placed_by_key_place();
    let lowered = lower(writes, closed, applied.cut.through.0, receipt.system_time, &placed)?;
    // Candidate::write may split a lowered put at the inherited table TTL.
    let mut rows = tx.effects.iter().filter(|effect| effect.written_table().is_some()).peekable();
    let mut replay = RowReplay { view, cut, from_commit, declared: BTreeMap::new(), storage: BTreeMap::new() };
    let mut definitions = tx.metadata.defines().iter();
    for op in lowered {
        if replay.apply_definition(&op, &mut definitions)? { continue; }
        replay.check_op(op, &mut rows)?;
    }
    require_record(record_step::lowering_complete(!closed.is_empty(), rows.peek().is_some(), definitions.next().is_some()))?;
    // An erase by unit also takes the learned models that a closed unit trained. The frame names none of them.
    let models = view.snapshot().iids(&rtdb_index::generation::router_models_table());
    crate::transact::decide::router::check_erased_models(rows, receipt.basis.version(), |id| models.of(id))?;
    check_remainders(tx, writes, closed)?;
    check_applied_folds(tx, writes, &replay.declared)
}

fn table_matches_index(actual: &TableRef, table: &TableName, index: Index) -> bool {
    actual.schema == table.schema
        && actual.table.strip_prefix(table.name.as_str())
            .and_then(|rest| rest.strip_prefix('$'))
            == Some(index.suffix())
}

fn same_units_list(stored: &Value, expected: &BTreeSet<Vec<u8>>) -> bool {
    let Value::List(list) = stored else { return false };
    if list.len() != expected.len() { return false; }
    let view = list.view();
    expected.iter().enumerate().all(|(i, unit)| view.binary(i) == Some(unit.as_slice()))
}

fn same_typed_cell(stored: &Value, expected: &typed::Value) -> bool {
    match (stored, expected) {
        (Value::F64(a), typed::Value::Float64(b)) => record_step::same_float(*a == b.0, a.is_nan(), b.0.is_nan()),
        _ => same_member(stored, expected),
    }
}

/// Compare the physical representation written by typed_cell::stored without constructing it.
/// Nested NaNs still go through the full image comparison, which can require bit identity across a whole list.
fn same_member(stored: &Value, expected: &typed::Value) -> bool {
    use rtdb_fold_persisted::typed_cell::{LATITUDE, LONGITUDE, stored_type};
    use rtdb_storage_encoding::list_value::FloatComponent;

    match expected {
        typed::Value::Null => matches!(stored, Value::Null),
        typed::Value::Bool(b) => matches!(stored, Value::Bool(a) if a == b),
        typed::Value::Int64(b) => matches!(stored, Value::I64(a) if a == b),
        typed::Value::Float64(b) => matches!(stored, Value::F64(a) if *a == b.0),
        typed::Value::Utf8(s) => matches!(stored, Value::Utf8(actual) if actual == s),
        typed::Value::Binary(b) | typed::Value::Id(b) | typed::Value::Geometry(b) => binary_cell(Some(stored), b),
        typed::Value::Timestamp(t) => timestamp_cell(Some(stored), *t),
        typed::Value::Decimal { scale, unscaled } => {
            let Value::Decimal(actual) = stored else { return false; };
            let ty = typed::ColumnType::Decimal { precision: typed::MAX_DECIMAL_PRECISION, scale: *scale };
            actual.unscaled.as_slice() == unscaled.to_be_bytes() && stored.logical_type() == stored_type(&ty)
        }
        typed::Value::Vector(values) => {
            let Value::List(list) = stored else { return false; };
            let view = list.view();
            record_step::member_width(view.len(), values.len()) && values.iter().enumerate().all(|(i, v)| {
                matches!(view.typed_float(i), Some(FloatComponent::F32(actual)) if actual == v.0)
            })
        }
        typed::Value::Point { lon, lat } => {
            let Value::Struct(fields) = stored else { return false; };
            record_step::member_width(fields.len(), 2)
                && fields.get(LONGITUDE) == Some(&Value::F64(lon.0))
                && fields.get(LATITUDE) == Some(&Value::F64(lat.0))
        }
        typed::Value::List(values) => same_list(stored, values),
        typed::Value::Struct(fields) => {
            let Value::Struct(actual) = stored else { return false; };
            same_fields(actual, fields).is_some_and(|count| record_step::member_width(actual.len(), count))
        }
    }
}

fn same_list(stored: &Value, values: &[typed::Value]) -> bool {
    let Value::List(list) = stored else { return false; };
    let view = list.view();
    record_step::member_width(view.len(), values.len()) && values.iter().enumerate().all(|(i, value)| match value {
        typed::Value::Utf8(text) => view.utf8(i) == Some(text.as_str()),
        typed::Value::Binary(bytes) | typed::Value::Id(bytes) | typed::Value::Geometry(bytes) =>
            view.binary(i) == Some(bytes.as_slice()),
        _ => view.get(i).is_some_and(|member| same_member(&member, value)),
    })
}

fn same_fields(actual: &StructFields<Value>, fields: &BTreeMap<String, typed::Value>) -> Option<usize> {
    let mut count = 0;
    for (name, value) in fields {
        let agrees = (!value.is_null()).then(|| actual.get(name).is_some_and(|cell| same_member(cell, value)));
        count = record_step::count_field(count, agrees)?;
    }
    Some(count)
}

fn binary_cell(stored: Option<&Value>, expected: &[u8]) -> bool {
    matches!(stored, Some(Value::Binary(bytes)) if bytes.as_slice() == expected)
}

fn timestamp_cell(stored: Option<&Value>, expected: i64) -> bool {
    use rtdb_storage_encoding::logical::TimeUnit;
    let Some(Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some(zone), .. }) = stored else {
        return false;
    };
    record_step::utc_micros(*value, expected, zone.as_str() == "UTC")
}

/// Return the stored key only after checking both components and the rest of the row.
fn same_row_put_direct<'s>(
    stored: &'s StructFields<Value>, row: &typed::Row, prefix: &[u8], basis_bytes: &[u8],
) -> Option<&'s [u8]> {
    let Value::Binary(key) = stored.get("_id")? else { return None; };
    if !record_step::row_header(
        key.strip_prefix(prefix) == Some(row.key.suffix.as_slice()),
        binary_cell(stored.get(SystemColumn::WrittenBasis.name()), basis_bytes),
        binary_cell(stored.get(typed::KEY_PREFIX), &row.key.prefix),
        stored.get(typed::UNITS).is_some_and(|units| same_units_list(units, &row.units)),
        row.expires.is_none_or(|at| timestamp_cell(stored.get(typed::EXPIRES), at)),
    ) {
        return None;
    }
    let mut non_null = 0usize;
    for (name, val) in &row.columns {
        if val.is_null() { continue; }
        if !same_typed_cell(stored.get(name)?, val) { return None; }
        non_null += 1;
    }
    record_step::typed_row_width(stored.len(), row.expires.is_some(), non_null).then_some(key.as_slice())
}

fn binary_parts(stored: Option<&Value>, parts: &[&[u8]]) -> bool {
    let Some(Value::Binary(bytes)) = stored else { return false; };
    let mut tail = bytes.as_slice();
    for &part in parts {
        let Some(rest) = tail.strip_prefix(part) else { return false; };
        tail = rest;
    }
    tail.is_empty()
}

fn inherits_ttl(view: &HeadState, table: &TableRef, basis: Basis) -> bool {
    view.meta.definition(table, basis).is_some_and(|d| d.ttl_micros.is_some())
}

fn plain_write(write: &adapter::Write) -> bool {
    match write {
        adapter::Write::Put { row, .. } => !row.columns.keys().any(|k| k.starts_with('_')),
        adapter::Write::Delete { units, .. } => units.is_empty(),
        adapter::Write::SetGlobal { .. } => true,
        _ => false,
    }
}

fn valid_put(row: &typed::Row, valid: Interval) -> bool {
    let end = match row.valid.to { Some(end) => end, None => i64::MAX };
    let Ok(expected) = Interval::from_micros(row.valid.from, end) else { return false; };
    record_step::put_interval(expected.is_empty(), valid == expected)
}

fn direct_row<'a>(
    actual: Option<&'a Effect>, view: &HeadState, basis: Basis, table: &TableName, row: &typed::Row,
    bound: bool, from_commit: Interval,
) -> Option<(&'a TableRef, &'a StructFields<Value>)> {
    let Effect::Put { table: put, valid, cells } = actual? else { return None; };
    if !record_step::put_target(inherits_ttl(view, put, basis), put.schema == table.schema, put.table == table.name) {
        return None;
    }
    let valid_ok = if bound { *valid == from_commit } else { valid_put(row, *valid) };
    valid_ok.then_some((put, cells))
}

fn direct_delete_interval(valid: &adapter::DeleteValidTime, from_commit: Interval) -> Option<Interval> {
    match valid {
        adapter::DeleteValidTime::FromCommit => Some(from_commit),
        adapter::DeleteValidTime::All => Some(Interval::ALL),
        adapter::DeleteValidTime::Interval(v) => {
            let end = match v.to { Some(end) => end, None => i64::MAX };
            Interval::from_micros(v.from, end).ok().filter(|interval| !interval.is_empty())
        }
    }
}

/// Any discrepancy sends the entire batch to the authoritative lowering path.
fn check_plain_puts_fast(
    tx: &ResolvedTransact, view: &HeadState, writes: &[adapter::Write],
    cut: Cut, from_commit: Interval, position: u64,
) -> bool {
    if !writes.iter().all(plain_write) { return false; }
    let mut rows = tx.effects.iter().filter(|effect| effect.written_table().is_some());
    if !direct_rows(view, writes, cut, from_commit, position, &mut rows) { return false; }
    direct_tail(tx, writes, rows.next().is_some())
}

fn direct_tail(tx: &ResolvedTransact, writes: &[adapter::Write], extra: bool) -> bool {
    !extra && check_remainders(tx, writes, &BTreeSet::new()).is_ok()
        && check_applied_folds(tx, writes, &BTreeMap::new()).is_ok()
}

fn direct_rows<'a>(
    view: &HeadState, writes: &[adapter::Write], cut: Cut, from_commit: Interval, position: u64,
    rows: &mut impl Iterator<Item = &'a Effect>,
) -> bool {
    let snapshot = view.snapshot();
    let mut cached_table: Option<(&TableName, bool)> = None;
    let basis_bytes = cut.basis.to_bytes();
    writes.iter().all(|write| match write {
        adapter::Write::Put { table, row } => {
            let bound = rtdb_bounds::bound::is_bound_table(table);
            let Some((put, stored)) = direct_row(rows.next(), view, cut.basis, table, row, bound, from_commit) else {
                return false;
            };
            rtdb_storage_encoding::row_key::with_row_key(&row.key.prefix, &[], |prefix| {
                let Some(key) = same_row_put_direct(stored, row, prefix, &basis_bytes) else { return false; };
                if bound {
                    return true;
                }
                let placed = table_placement(&mut cached_table, table, || snapshot.placement(put).placed_by_key_place());
                let index = PutIndex { view, basis: cut.basis, table, from_commit, row, placed, basis_bytes: &basis_bytes };
                index.check(prefix, key, position, rows)
            })
        }
        adapter::Write::SetGlobal { .. } => true,
        adapter::Write::Delete { table, key, valid, units } if units.is_empty() => {
            let Some(expected_valid) = direct_delete_interval(valid, from_commit) else { return false; };
            let (target, placed_iid) = match rows.next() {
                Some(Effect::Delete {
                    table: target,
                    id: EntityId::Binary(actual_key),
                    valid: actual_valid,
                    units: actual_units,
                }) => {
                    if target.schema != table.schema
                        || target.table != table.name
                        || actual_key.as_slice() != key.as_slice()
                        || *actual_valid != expected_valid
                        || !actual_units.is_empty()
                    {
                        return false;
                    }
                    (target, None)
                }
                Some(Effect::DeletePlaced {
                    table: target,
                    id: EntityId::Binary(actual_key),
                    iid: actual_iid,
                    valid: actual_valid,
                    units: actual_units,
                }) => {
                    if target.schema != table.schema
                        || target.table != table.name
                        || actual_key.as_slice() != key.as_slice()
                        || *actual_valid != expected_valid
                        || !actual_units.is_empty()
                    {
                        return false;
                    }
                    (target, Some(*actual_iid))
                }
                _ => return false,
            };
            let class = snapshot.placement(target);
            let Some((place, suffix)) = rtdb_storage_encoding::index_key::split_ordered_component_cow(key) else {
                return false;
            };
            match placed_iid {
                None => {
                    if class.column().is_some_and(|col| col != "_id") {
                        return false;
                    }
                }
                Some(actual_iid) => {
                    if !class.placed_by_key_place() {
                        return false;
                    }
                    let iids = rtdb_storage_encoding::id::RowIids::new(snapshot.lineage_keys().table(target), class.clone());
                    let expected_iid = iids.of(&EntityId::Binary(key.clone()), Some(&EntityId::Binary(place.to_vec())));
                    if expected_iid != Some(actual_iid) {
                        return false;
                    }
                }
            }
            if rtdb_bounds::bound::is_bound_table(table) {
                return true;
            }
            let placed = table_placement(&mut cached_table, table, || class.placed_by_key_place());
            let Some(Effect::Put { table: idx_table, valid: idx_valid, cells }) = rows.next() else {
                return false;
            };
            rtdb_storage_encoding::row_key::with_row_key(place.as_ref(), &[], |prefix| {
                let holds = |name: &str, expected: &[u8]| binary_cell(cells.get(name), expected);
                record_step::index_entry_agrees(
                    inherits_ttl(view, idx_table, cut.basis),
                    table_matches_index(idx_table, table, Index::Changes) && *idx_valid == from_commit,
                    cells.len(),
                    record_step::index_cells(
                        binary_parts(cells.get("_id"), &[prefix, &position.to_be_bytes(), suffix]),
                        holds(SystemColumn::WrittenBasis.name(), &basis_bytes),
                        holds(index::ROW_CELL, key),
                    ),
                    placed.then(|| holds(typed::KEY_PREFIX, place.as_ref())),
                )
            })
        }
        _ => false,
    })
}

fn table_placement<'a>(
    cached: &mut Option<(&'a TableName, bool)>, table: &'a TableName, lookup: impl FnOnce() -> bool,
) -> bool {
    if let Some((name, placed)) = *cached && name == table { return placed; }
    let placed = lookup();
    *cached = Some((table, placed));
    placed
}

struct PutIndex<'a> {
    view: &'a HeadState,
    basis: Basis,
    table: &'a TableName,
    from_commit: Interval,
    row: &'a typed::Row,
    placed: bool,
    basis_bytes: &'a [u8],
}

impl PutIndex<'_> {
    fn accepts(&self, effect: Option<&Effect>, index: Index, entry: &[&[u8]], row: &[u8]) -> bool {
        let Some(Effect::Put { table, valid, cells }) = effect else { return false; };
        let holds = |name: &str, expected: &[u8]| binary_cell(cells.get(name), expected);
        record_step::index_entry_agrees(
            inherits_ttl(self.view, table, self.basis),
            table_matches_index(table, self.table, index) && *valid == self.from_commit,
            cells.len(),
            record_step::index_cells(
                binary_parts(cells.get("_id"), entry), holds(SystemColumn::WrittenBasis.name(), self.basis_bytes), holds(index::ROW_CELL, row),
            ),
            self.placed.then(|| holds(typed::KEY_PREFIX, &self.row.key.prefix)),
        )
    }

    fn check<'a>(&self, prefix: &[u8], key: &[u8], position: u64, rows: &mut impl Iterator<Item = &'a Effect>) -> bool {
        if !self.accepts(rows.next(), Index::Places, &[prefix], prefix) { return false; }
        let suffix = self.row.key.suffix.as_slice();
        if !self.accepts(rows.next(), Index::Changes, &[prefix, &position.to_be_bytes(), suffix], key) { return false; }
        for unit in &self.row.units {
            let digest = rtdb_storage_encoding::key_id::KeyId::of(unit);
            if !self.accepts(rows.next(), Index::Units, &[&digest.0, key], key) { return false; }
        }
        let Some(at) = self.row.expires else { return true; };
        let expiry = rtdb_storage_encoding::signed_word::ordered_instant(at);
        self.accepts(rows.next(), Index::Expires, &[prefix, &expiry, suffix], key)
    }
}

fn entity_id_matches_value(id: &EntityId, value: &Value) -> bool {
    match (id, value) {
        (EntityId::Binary(a), Value::Binary(b)) => a == b,
        (EntityId::String(a), Value::Utf8(b)) => a == b,
        (EntityId::Integer(a), Value::I64(b)) => a == b,
        (EntityId::Uuid(a), Value::Uuid(b)) => a == b,
        (EntityId::Keyword(a), Value::Keyword(b)) => a == b,
        _ => false,
    }
}

fn same_put_image(stored: &StructFields<Value>, cells: &StructFields<Value>, id: &EntityId, basis_bytes: &[u8]) -> bool {
    let written_basis = SystemColumn::WrittenBasis.name();
    let Some(stored_id) = stored.get("_id") else { return false };
    if !entity_id_matches_value(id, stored_id) { return false; }
    if !binary_cell(stored.get(written_basis), basis_bytes) { return false; }
    record_step::image_width(
        stored.len(), cells.len(), cells.contains_key("_id"), cells.contains_key(written_basis),
    ) && image_cells(stored, cells, written_basis)
}

fn image_cells(stored: &StructFields<Value>, cells: &StructFields<Value>, written_basis: &str) -> bool {
    stored.iter().all(|(name, value)| name == "_id" || name == written_basis || same_cell(value, cells.get(name)))
}

/// Whether a stored cell holds what the request wrote there. A struct compares by its image.
fn same_cell(stored: &Value, written: Option<&Value>) -> bool {
    match (stored, written) {
        (Value::Struct(one), Some(Value::Struct(other))) => crate::record_effect::same_image(one, other),
        (one, Some(other)) => one == other || one.is_same(other),
        (_, None) => false,
    }
}

pub(super) fn next_put(cut: Cut, actual: Option<&Effect>, table: &TableRef, id: &EntityId, valid: Interval, cells: StructFields<Value>) -> Result<()> {
    match actual {
        Some(Effect::Put { table: put, valid: over, cells: stored })
            if put == table && *over == valid && same_put_image(stored, &cells, id, &cut.basis.to_bytes()) => Ok(()),
        _ => Err(invalid_record()),
    }
}

struct RowReplay<'a> {
    view: &'a HeadState,
    cut: Cut,
    from_commit: Interval,
    declared: BTreeMap<TableRef, PlacementClass>,
    storage: BTreeMap<TableRef, BranchTable>,
}

impl RowReplay<'_> {
    fn current(&self, table: &TableRef) -> Option<&BranchTable> {
        self.storage.get(table).or_else(|| self.view.meta.definition(table, self.cut.basis))
    }

    fn current_storage(&self, table: &TableRef) -> BranchTable {
        self.current(table).cloned().unwrap_or_default()
    }

    fn storage_edit<'a>(&self, op: &'a LoweredOp) -> Result<Option<(&'a TableRef, BranchTable)>> {
        if let LoweredOp::TypedStorage { table, columns } = op {
            let storage = super::super::candidate::typed_storage(self.current_storage(table), columns)
                .map_err(|_| invalid_record())?;
            return Ok(Some((table, storage)));
        }
        let LoweredOp::Catalog(CatalogEffect::Declare { table, change }) = op else { return Ok(None); };
        Ok(self.catalog_storage(table, change)?.map(|storage| (table, storage)))
    }

    fn catalog_storage(&self, table: &TableRef, change: &Declaration) -> Result<Option<BranchTable>> {
        if let Declaration::Drop = change {
            return Ok(Some(super::super::candidate::dropped_storage(self.current_storage(table), self.cut.basis.position())));
        }
        let Declaration::Visibility(label) = change else { return Ok(None); };
        let mut definition = self.current(table).cloned().ok_or_else(invalid_record)?;
        definition.visibility = Some(label.clone());
        Ok(Some(definition))
    }

    fn apply_definition(&mut self, op: &LoweredOp, definitions: &mut std::slice::Iter<'_, (TableRef, BranchTable)>) -> Result<bool> {
        let edit = self.storage_edit(op)?;
        if let Some((table, definition)) = edit {
            if !definitions.next().is_some_and(|(name, actual)| name == table && actual == &definition) {
                return Err(invalid_record());
            }
            self.storage.insert(table.clone(), definition);
            return Ok(true);
        }
        Ok(false)
    }

    fn delete_iid(&self, table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>) -> Result<Option<Iid>> {
        let snapshot = self.view.snapshot();
        let class = self.prior_placement(table);
        if class.column().is_none_or(|column| column == "_id") { return Ok(None); }
        rtdb_fold_persisted::live::row_iid(snapshot.lineage_keys(), table, class, id, cells)
            .map(Some).map_err(|_| invalid_record())
    }

    fn check_op<'r>(&mut self, op: LoweredOp, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        match op {
            LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class) }) =>
                self.check_place(table, class, rows),
            LoweredOp::CloseUnits(units) => self.check_closures(units, rows),
            LoweredOp::Row(row) => self.check_row(row, rows),
            single @ (LoweredOp::Put { .. } | LoweredOp::Delete { .. } | LoweredOp::EraseVersions { .. }) =>
                self.check_single(single, rows),
            LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. } | LoweredOp::FoldExpired { .. } => Ok(()),
        }
    }

    fn check_single<'r>(&self, op: LoweredOp, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        match op {
            LoweredOp::Put { table, id, cells, valid } => self.check_put(table, id, cells, valid, rows),
            LoweredOp::Delete { table, id, locality, valid, units } => {
                let interval = replay_interval(valid, self.from_commit)?;
                self.check_deletion(&table, &id, locality.as_ref(), interval, &units, rows)
            }
            LoweredOp::EraseVersions { table, id, versions, ends_visible, .. } =>
                self.check_versions(table, id, versions, ends_visible, rows),
            LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. } | LoweredOp::FoldExpired { .. }
            | LoweredOp::CloseUnits(_) | LoweredOp::Row(_) => Err(invalid_record()),
        }
    }

    fn check_deletion<'r>(
        &self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>, interval: Interval,
        units: &BTreeSet<Vec<u8>>, rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        let cells = locality.map(|key| StructFields::from([(typed::KEY_PREFIX.to_owned(), key.as_value())]));
        let iid = self.delete_iid(table, id, cells.as_ref())?;
        check_delete(rows.next(), table, id, iid, interval, units)
    }

    fn check_closures<'r>(&self, units: BTreeSet<Vec<u8>>, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        for unit in units {
            next_put(self.cut, rows.next(), erased_units::marker_table_ref(), &erased_units::marker_id(&unit),
                Interval::ALL, StructFields::default())?;
        }
        Ok(())
    }

    fn check_place<'r>(&mut self, table: TableRef, class: PlacementClass, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        let prior = self.prior_placement(&table);
        match record_step::placing(prior == &class, prior.is_home(), class.is_home()) {
            Placing::Stands => {}
            Placing::Records => require_record(rows.next() == Some(&Effect::Place {
                table: table.clone(), placement: class.clone(),
            }))?,
            Placing::Refused => return Err(invalid_record()),
        }
        if !class.is_home() { self.declared.insert(table, class); }
        Ok(())
    }

    fn prior_placement(&self, table: &TableRef) -> &PlacementClass {
        self.declared.get(table).unwrap_or_else(|| self.view.snapshot().placement(table))
    }

    fn check_put<'r>(
        &self, table: TableRef, id: EntityId, cells: StructFields<Value>, valid: Option<ValidTime>, rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        let (cut, from_commit) = (self.cut, self.from_commit);
        // A drop followed by a fresh declaration resets even an inherited TTL.
        let expires = self.current(&table).and_then(|def| def.ttl_micros)
            .map(|ttl| super::super::candidate::expiry(cut.system_time, ttl)).transpose()
            .map_err(|_| invalid_record())?;
        let interval = replay_interval(valid, from_commit)?;
        if interval.is_empty() { return Err(invalid_record()); }
        let (live, expired) = super::super::candidate::put_intervals(interval, expires)?;
        let tail = expired.map(|span| self.delete_iid(&table, &id, Some(&cells)).map(|iid| (span, iid))).transpose()?;
        if let Some(span) = live { next_put(cut, rows.next(), &table, &id, span, cells)?; }
        if let Some((span, iid)) = tail {
            check_delete(rows.next(), &table, &id, iid, span, &BTreeSet::new())?;
        }
        Ok(())
    }

    fn check_row<'r>(&self, row: RowEffect, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        match row {
            RowEffect::Delete { table, ids, valid } =>
                self.check_deletions(&table, valid, ids.into_iter().map(|id| (id, None)), rows),
            RowEffect::DeletePlaced { table, rows: placed, valid } =>
                self.check_deletions(&table, valid, placed.into_iter().map(|row| (row.id, Some(row.locality))), rows),
            RowEffect::Erase { table, ids } => self.check_erases(table, ids, rows),
            RowEffect::ErasePlaced { table, rows: placed } => self.check_placed_erases(table, placed, rows),
            RowEffect::Put { .. } => Ok(()),
        }
    }

    fn check_deletions<'r>(
        &self, table: &TableRef, valid: Option<ValidTime>, ids: impl Iterator<Item = (EntityId, Option<EntityId>)>,
        rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        let interval = replay_interval(valid, self.from_commit)?;
        for (id, locality) in ids {
            self.check_deletion(table, &id, locality.as_ref(), interval, &BTreeSet::new(), rows)?;
        }
        Ok(())
    }

    fn check_erases<'r>(&self, table: TableRef, ids: Vec<EntityId>, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        for id in ids {
            require_record(matches!(rows.next(), Some(Effect::Erase { table: target, id: address })
                if target == &table && address == &id))?;
        }
        Ok(())
    }

    fn check_placed_erases<'r>(
        &self, table: TableRef, placed_rows: Vec<crate::model::PlacedEntity>, rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        for row in placed_rows {
            let cells = StructFields::from([(typed::KEY_PREFIX.to_owned(), row.locality.as_value())]);
            let iid = self.delete_iid(&table, &row.id, Some(&cells))?.ok_or_else(invalid_record)?;
            require_record(matches!(rows.next(), Some(Effect::EraseIid { table: target, id, iid: routed })
                if target == &table && id == &row.id && *routed == iid))?;
        }
        Ok(())
    }

    fn check_versions<'r>(
        &self, table: TableRef, id: EntityId, versions: Vec<EraseMark>, ends_visible: bool,
        rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        let snapshot = self.view.snapshot();
        let EntityId::Binary(key) = &id else { return Err(invalid_record()); };
        let class = self.prior_placement(&table);
        let iid = crate::typed::placer::row_iid(snapshot.lineage_keys(), class, &table, key)
            .map_err(|_| invalid_record())?;
        Self::expect_versions(rows.next(), table, id, iid, versions, ends_visible)
    }

    fn expect_versions(actual: Option<&Effect>, table: TableRef, id: EntityId, iid: Iid, versions: Vec<EraseMark>, ends_visible: bool) -> Result<()> {
        let Some(Effect::EraseVersions {
            table: target, id: address, iid: routed, versions: marks, ends_visible: ends, ..
        }) = actual else { return Err(invalid_record()); };
        require_record(record_step::version_image(
            target == &table, address == &id, *routed == iid, marks == &versions, *ends == ends_visible,
        ))
    }
}

fn check_remainders(tx: &ResolvedTransact, writes: &[adapter::Write], closed: &BTreeSet<Vec<u8>>) -> Result<()> {
    if tx.effects.iter().any(rows_owed) {
        require_record(change_step::may_owe_rows(!closed.is_empty(), rtdb_query::erase::parts::names_only_changed(writes)))?;
    }
    require_record(!tx.effects.iter().any(|effect| replay_w31_step::is_stray(
        effect.written_table().is_some(), effect.is_tally(), rows_owed(effect),
    )))
}

fn rows_owed(effect: &Effect) -> bool {
    matches!(effect, Effect::RowsOwed { .. })
}

type FoldImage<'a> = (&'a TableName, &'a [u8], &'a [u8; 32], &'a BTreeSet<ExpiredEvent>);

fn requested_fold(write: &adapter::Write) -> Option<FoldImage<'_>> {
    let adapter::Write::FoldExpired { table, place, projection, events } = write else { return None; };
    record_step::records_fold(events.len()).then_some((table, place.as_slice(), projection, events))
}

fn recorded_fold(effect: &Effect) -> Option<FoldImage<'_>> {
    let Effect::FoldExpired { table, place, projection, events } = effect else { return None; };
    Some((table, place.as_slice(), projection, events))
}

fn check_applied_folds(tx: &ResolvedTransact, writes: &[adapter::Write], declared: &BTreeMap<TableRef, PlacementClass>) -> Result<()> {
    let folded = writes.iter().filter_map(requested_fold);
    require_record(folded.eq(tx.effects.iter().filter_map(recorded_fold)))?;
    check_declared_placements(tx, declared)
}

fn check_declared_placements(tx: &ResolvedTransact, declared: &BTreeMap<TableRef, PlacementClass>) -> Result<()> {
    if tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class)) {
        return Err(invalid_record());
    }

    Ok(())
}

fn check_refused(tx: &ResolvedTransact, adapter: &SubmissionView<'_>, frame: &SubmitFrame, cause: &Refusal) -> Result<()> {
    let receipt = &tx.receipt;
    let effects = reclaim_effects(frame.reclaimed_bounds(), receipt.timed_cut())?;
    if tx.effects != effects || !tx.metadata.is_empty()
    {
        return Err(invalid_record());
    }
    if let Some(disclosure) = cause.bound_denial() {
        check_bound_crossing(adapter.kept_ops(), disclosure)?;
    }
    Ok(())
}

/// The rows that the writes of a frame end, and the versions that they erase. Only an expiry fold asks for them.
#[derive(Default)]
struct Ended<'w> {
    rows: BTreeSet<(&'w TableName, Cow<'w, [u8]>)>,
    versions: BTreeSet<(&'w TableName, &'w [u8], VersionAt)>,
}

impl<'w> Ended<'w> {
    fn by(writes: &'w [adapter::Write]) -> Self {
        let mut ended = Self::default();
        if writes.iter().any(|write| matches!(write, adapter::Write::FoldExpired { .. })) {
            for write in writes { ended.add(write); }
        }
        ended
    }

    fn add(&mut self, write: &'w adapter::Write) {
        match write {
            adapter::Write::Put { table, row } => { self.rows.insert((table, Cow::Owned(row.key()))); }
            adapter::Write::Delete { table, key, .. } => { self.rows.insert((table, Cow::Borrowed(key.as_slice()))); }
            adapter::Write::Erase { table, key, versions, ends_visible: true, .. } => {
                self.versions.extend(versions.iter().map(|version| (table, key.as_slice(), *version)));
            }
            _ => {}
        }
    }

    /// Whether the frame ends the row or the version of `event`, whose deadline has come at `time`.
    fn explains(&self, table: &'w TableName, event: &'w adapter::ExpiredEvent, time: Timestamp) -> bool {
        let key = event.key.as_slice();
        let version = VersionAt { system_from: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal };
        let row_ended = self.rows.contains(&(table, Cow::Borrowed(key)));
        record_step::expiry_explained(event.deadline, time.0, row_ended, self.versions.contains(&(table, key, version)))
    }
}

/// Table and row evidence are kept together so they cannot describe different writes.
struct WriteEvidence<'w> {
    table: &'w TableName,
    change: Change,
    asks: Asks,
    bare: bool,
}

fn changed<'w>(write: &'w adapter::Write, asked: &Asked<'_>, ended: &Ended<'w>, time: Timestamp) -> Option<WriteEvidence<'w>> {
    let (table, change, asks) = match write {
        adapter::Write::SetGlobal { .. } => return None,
        adapter::Write::Define { def: TableDef { table, .. }, .. } | adapter::Write::InstantSeries(rtdb_series::instant::Edit { table, .. }) =>
            (table, Change::Declare, Asks::default()),
        adapter::Write::Drop(table) => (table, Change::Drop, Asks { table: asked.drops(table), ..Asks::default() }),
        adapter::Write::EndExpiries { table, .. } => (table, Change::EndExpiries, Asks::default()),
        rows => return asks_of(rows, asked, ended, time),
    };
    Some(WriteEvidence { table, change, asks, bare: true })
}

fn removal(valid: &adapter::DeleteValidTime) -> Change {
    match valid {
        adapter::DeleteValidTime::All => Change::RemoveAlways,
        adapter::DeleteValidTime::FromCommit => Change::RemoveFromCommit,
        adapter::DeleteValidTime::Interval(_) => Change::RemoveInterval,
    }
}

/// What the operations say of a write, and whether it depends on no erasure unit.
fn asks_of<'w>(write: &'w adapter::Write, asked: &Asked<'_>, ended: &Ended<'w>, time: Timestamp) -> Option<WriteEvidence<'w>> {
    let (table, change, asks, bare) = match write {
        adapter::Write::FoldExpired { table, events, .. } => (table, Change::Fold, fold_asks(ended, table, events, time), true),
        adapter::Write::Put { table, row } => (table, Change::Put, asked.puts(table, &row.key), row.units.is_empty()),
        adapter::Write::Erase { table, units, .. } => (table, Change::Erase, Asks { units: asked.erases(units), ..Asks::default() }, units.is_empty()),
        adapter::Write::Delete { table, key, valid, units } =>
            (table, removal(valid), Asks { row: asked.ends(table, key, units, valid, time), ..Asks::default() }, units.is_empty()),
        adapter::Write::Define { .. } | adapter::Write::InstantSeries(_) | adapter::Write::Drop(_) | adapter::Write::EndExpiries { .. } | adapter::Write::SetGlobal { .. } => return None,
    };
    Some(WriteEvidence { table, change, asks, bare })
}

fn fold_asks<'w>(ended: &Ended<'w>, table: &'w TableName, events: &'w BTreeSet<ExpiredEvent>, time: Timestamp) -> Asks {
    let all = events.iter().all(|event| ended.explains(table, event, time));
    Asks { row: replay_w32_step::fold_explained(events.len(), all), ..Asks::default() }
}

fn decided_by(sweeps: bool, reclaims: bool) -> By {
    match replay_w32_step::page_of(sweeps, reclaims) {
        Page::Sweep => By::Sweep,
        Page::Reclaim => By::Reclaim,
        Page::None => By::Batch,
    }
}

/// What the check of a frame rules on its writes, with the changes that it only reports.
struct Rulings<'w> {
    by: By,
    occasion: Occasion,
    unexplained: BTreeSet<(&'w TableName, Change)>,
}

impl<'w> Rulings<'w> {
    fn allow(&mut self, write: &'w adapter::Write, asked: &Asked<'_>, ended: &Ended<'w>, time: Timestamp) -> bool {
        // A global lies in no table.
        let Some(WriteEvidence { table, change, asks, bare }) = changed(write, asked, ended, time) else {
            return matches!(self.by, By::Batch);
        };
        match ruling(self.occasion, licensed(self.by, owner_of(table), change, names(change, asks), bare)) {
            Ruling::Pass => true,
            Ruling::Report => { self.unexplained.insert((table, change)); true }
            Ruling::Refuse => false,
        }
    }
}

/// Check writes against the submitted mutations and report unexplained changes.
fn check_changes<'w>(
    sole: Option<&adapter::Submit>, ops: &[adapter::Mutation],
    writes: &'w [adapter::Write], time: Timestamp, occasion: Occasion,
) -> Result<BTreeSet<(&'w TableName, Change)>> {
    let page = sole.and_then(adapter::Submit::sweep_entries);
    if let Some(entries) = page { check_sweep(entries, writes)?; }
    let reclaimed = sole.and_then(adapter::Submit::bound_reclaim);
    if let Some(rows) = reclaimed { check_bound_reclaim(rows, writes)?; }
    check_put_images(ops, writes, time)?;
    let ended = Ended::by(writes);
    let asked = Asked::by(ops);
    let mut rulings = Rulings { by: decided_by(page.is_some(), reclaimed.is_some()), occasion, unexplained: BTreeSet::new() };
    for write in writes {
        require_record(rulings.allow(write, &asked, &ended, time))?;
    }
    Ok(rulings.unexplained)
}

/// Consume row images in mutation order so an earlier put cannot stand in for an add on the same key.
fn check_put_images(ops: &[adapter::Mutation], writes: &[adapter::Write], time: Timestamp) -> Result<()> {
    let mut puts = writes.iter().filter_map(put_image);
    for op in ops {
        check_mutation_image(op, &mut puts, time)?;
    }
    Ok(())
}

fn put_image(write: &adapter::Write) -> Option<(&TableName, &typed::Row)> {
    let adapter::Write::Put { table, row } = write else { return None; };
    Some((table, row))
}

fn check_mutation_image<'a>(
    op: &adapter::Mutation, puts: &mut impl Iterator<Item = (&'a TableName, &'a typed::Row)>, time: Timestamp,
) -> Result<()> {
    if let adapter::Mutation::Put { table, row } = op {
        let found = next_put_image(puts, table, &row.key.prefix, &row.key.suffix);
        return require_record(replay_w49_step::accept_put(found.map(|stored| stored.units == row.units)));
    }
    if let adapter::Mutation::AtomicAdd(add) = op {
        let row = next_put_image(puts, &add.table, &add.key.prefix, &add.key.suffix).ok_or_else(invalid_record)?;
        check_added_row(add, row, time)?;
    }
    Ok(())
}

fn next_put_image<'a>(
    puts: &mut impl Iterator<Item = (&'a TableName, &'a typed::Row)>, table: &TableName, place: &[u8], id: &[u8],
) -> Option<&'a typed::Row> {
    puts.find(|(target, row)| {
        change_step::put_target(*target == table, row.key.prefix == place, row.key.suffix == id)
    }).map(|(_, row)| row)
}

/// The frame carries the resulting image. For creation, `next == delta` witnesses a zero opening even if zero is out of bounds.
fn check_added_row(add: &adapter::AtomicAdd, row: &typed::Row, time: Timestamp) -> Result<()> {
    let Some(typed::Value::Int64(next)) = row.columns.get(&add.column) else { return Err(invalid_record()); };
    let (min, max) = change_step::add_limits(add.min, add.max);
    let reachable = rtdb_query::judge::atomic_add::may_reach(add.delta, *next, min, max);
    if !change_step::add_fits(row.valid.contains(time.0), row.live_at(time.0), reachable) {
        return Err(invalid_record());
    }
    Ok(())
}

/// Whether `op` changes a row that one of `writes` names, an index of a written table, or the definition of one. The check
/// asks an operation for each write, so with this an operation asks for each row that the lowering names.
#[cfg(test)]
fn lowers_a_write(writes: &[adapter::Write], op: &LoweredOp) -> bool {
    use adapter::Write::{Define, Delete, Drop, EndExpiries, Erase, FoldExpired, InstantSeries, Put, SetGlobal};

    let definition = |table: &TableRef, id: &EntityId| *table == cells::definitions() && writes.iter().any(|write| match write {
        Define { def, .. } => *id == entity_id(&cells::definition_id(&def.table)),
        Drop(table) => *id == entity_id(&cells::definition_id(table)),
        _ => false,
    });
    let index = |table: &TableRef| writes.iter().any(|write| match write {
        Put { table: of, .. } | Delete { table: of, .. } | Erase { table: of, .. } | EndExpiries { table: of, .. } =>
            Index::ALL.iter().any(|kind| kind.of(of) == *table),
        Define { .. } | Drop(_) | FoldExpired { .. } | SetGlobal { .. } | InstantSeries(_) => false,
    });
    let row = |table: &TableRef, id: &EntityId| writes.iter().any(|write| match write {
        Put { table: of, row } => of.table_ref() == *table && entity_id(&row.key()) == *id,
        Delete { table: of, key, .. } | Erase { table: of, key, .. } => of.table_ref() == *table && entity_id(key) == *id,
        Define { .. } | Drop(_) | EndExpiries { .. } | FoldExpired { .. } | SetGlobal { .. } | InstantSeries(_) => false,
    });
    match op {
        LoweredOp::Put { table, id, .. } => row(table, id) || index(table) || definition(table, id),
        LoweredOp::Delete { table, id, .. } | LoweredOp::EraseVersions { table, id, .. } => row(table, id),
        LoweredOp::Row(RowEffect::Delete { table, ids, .. }) => index(table) || ids.iter().all(|id| definition(table, id)),
        LoweredOp::Row(effect) => index(effect.table()),
        LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. } | LoweredOp::CloseUnits(_) | LoweredOp::FoldExpired { .. } => true,
    }
}

/// The part of the check before an append that reads only `submit` and what the judge decided of it at `time`. A test of the
/// judge over a predecessor of its own holds no head that a whole record could follow.
#[cfg(test)]
pub(crate) fn check_decision(submit: &adapter::Submit, batch: &rtdb_query::judge::PreparedBatch) -> Result<()> {
    match batch.outcome() {
        BatchOutcome::Writes { writes, .. } => {
            let ops = submit.ops.as_slice();
            let sole = submit.guards.is_empty().then_some(submit);
            if let Some(page) = sole.and_then(adapter::Submit::bound_seed) && !seeds_only(page, writes) { return Err(invalid_record()); }
            check_changes(sole, ops, writes, batch.time(), Occasion::BeforeAppend)?;
            let lowered = lower(writes, &closed_units(ops), batch.position().0, batch.time(), &|_| false)?;
            if lowered.iter().all(|op| lowers_a_write(writes, op)) { Ok(()) } else { Err(invalid_record()) }
        }
        BatchOutcome::Refused(cause) => {
            let basis = Basis::new([0; 16], batch.position().0);
            reclaim_effects(batch.reclaimed_bounds(), Cut { basis, system_time: batch.time() })?;
            let Some(disclosure) = cause.bound_denial() else { return Ok(()) };
            check_bound_crossing(&submit.ops, disclosure)
        }
    }
}

/// A stale page may skip a row or end a subset of its expiry postings. After its rows come the folds of what expired and the
/// refunds of the bounds that counted a deleted row.
/// Deleting the row consumes the complete nominated group, in page order.
fn check_sweep(entries: &[adapter::ExpiryEntry], writes: &[adapter::Write]) -> Result<()> {
    let mut pending = writes.iter().peekable();
    for group in entries.chunk_by(|a, b| record_step::same_posting_row(a.table == b.table, a.key == b.key)) {
        check_sweep_group(group, &mut pending)?;
    }
    require_record(pending.all(follows_page))
}

fn check_sweep_group(
    group: &[adapter::ExpiryEntry], pending: &mut std::iter::Peekable<std::slice::Iter<'_, adapter::Write>>,
) -> Result<()> {
    let first = group.first().ok_or_else(invalid_record)?;
    let delete = pending.next_if(|write| deletes_entry(write, first)).is_some();
    let ended = pending.next_if(|write| ended_expiries(write, first).is_some()).and_then(|write| ended_expiries(write, first));
    let nominated = ended.is_none_or(|expiries| nominates(group, expiries));
    require_record(page_step::sweeps(delete, ended.map(BTreeSet::len), nominated, group.len()))
}

/// Whether the postings of one row on a page name each of `expiries`.
fn nominates(group: &[adapter::ExpiryEntry], expiries: &BTreeSet<i64>) -> bool {
    expiries.iter().all(|expiry| group.binary_search_by_key(expiry, |entry| entry.expires).is_ok())
}

/// Whether a write may stand behind the rows of a page: the fold of what expired, or the refund of a bound.
fn follows_page(write: &adapter::Write) -> bool {
    matches!(write, adapter::Write::FoldExpired { .. }) || moves_ledger(write)
}

/// Whether `write` ends the row of `entry` over all of valid time and rests on no erasure unit.
fn deletes_entry(write: &adapter::Write, entry: &adapter::ExpiryEntry) -> bool {
    let adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All, units } = write else { return false };
    change_step::ends_row(units.is_empty(), table == &entry.table, key == &entry.key)
}

/// The postings of the row of `entry` that `write` ends, if it ends any.
fn ended_expiries<'w>(write: &'w adapter::Write, entry: &adapter::ExpiryEntry) -> Option<&'w BTreeSet<i64>> {
    match write {
        adapter::Write::EndExpiries { table, key, expiries, .. } if table == &entry.table && key == &entry.key => Some(expiries),
        _ => None,
    }
}

/// Whether the judge moved a bound's ledger by this write, as it does for each change of a quantity that the bound counts.
/// How far a bound's seeding has read is not a part of its ledger.
fn moves_ledger(write: &adapter::Write) -> bool {
    use rtdb_bounds::bound::{bound_seeds_table, is_bound_table};
    let (adapter::Write::Put { table, .. } | adapter::Write::Delete { table, .. }) = write else { return false };
    change_step::is_ledger(is_bound_table(table), *table == bound_seeds_table().table)
}

/// A reclamation deletes only rows its page nominated, in the page's order. The page kept the others.
fn check_bound_reclaim(rows: &[adapter::LedgerRow], writes: &[adapter::Write]) -> Result<()> {
    let deletes = |row: usize, write: usize| match (rows.get(row), writes.get(write)) {
        (Some(row), Some(adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All, units })) =>
            change_step::ends_row(units.is_empty(), row.table == *table, row.key == *key),
        _ => false,
    };
    if page_step::names_in_order(rows.len(), writes.len(), deletes) { Ok(()) } else { Err(invalid_record()) }
}

/// A seeding page advances its own seed to where it read and otherwise moves only the ledger.
fn seeds_only(page: &adapter::BoundSeedPage, writes: &[adapter::Write]) -> bool {
    use rtdb_bounds::bound::{SeedRow, bound_seeds_table};
    let seeds = bound_seeds_table().table;
    let [adapter::Write::Put { table, row }, moved @ ..] = writes else { return false };
    record_step::seed_page(
        *table == seeds, SeedRow::read(row).is_some_and(|seed| seed_advances(&seed, page)), moved.iter().all(moves_ledger),
    )
}

/// Whether a stored seed is the one of `page`, moved to where the page read.
fn seed_advances(seed: &rtdb_bounds::bound::SeedRow, page: &adapter::BoundSeedPage) -> bool {
    let same_seed = seed.table == page.table && seed.index == page.index && seed.generation == page.generation;
    let reached = page.through.as_ref().or(page.after.as_ref());
    change_step::seed_fits(same_seed, seed.whole, page.through.is_none(), seed.reached.as_ref() == reached)
}

fn check_bound_crossing(
    ops: &[adapter::Mutation], disclosure: &adapter::CapacityDisclosure,
) -> Result<()> {
    use adapter::Mutation;
    let crossing = disclosure.first_crossing.ok_or_else(invalid_record)?;
    require_record(record_step::crossing_disclosed(
        record_step::tells_room(disclosure.full, crossing.headroom),
        disclosure.contributors.mutations.contains(&crossing.mutation_index),
    ))?;
    for &ordinal in &disclosure.contributors.mutations {
        let op = ops.get(ordinal as usize).ok_or_else(invalid_record)?;
        let table = match op {
            Mutation::Put { table, .. } | Mutation::Delete { table, .. } | Mutation::Retract { table, .. } => table,
            Mutation::AtomicAdd(add) => &add.table,
            _ => return Err(invalid_record()),
        };
        require_record(*table == disclosure.table)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

fn check_delete(
    actual: Option<&Effect>, table: &TableRef, id: &EntityId, expected: Option<Iid>, span: Interval, units: &BTreeSet<Vec<u8>>,
) -> Result<()> {
    let (target, key, address, valid, carried) = match actual {
        Some(Effect::Delete { table, id, valid, units }) => (table, id, None, valid, units),
        Some(Effect::DeletePlaced { table, id, iid, valid, units }) => (table, id, Some(*iid), valid, units),
        _ => return Err(invalid_record()),
    };
    if !change_step::delete_fits(target == table && key == id, address != expected, *valid == span, carried == units) {
        return Err(invalid_record());
    }
    Ok(())
}

fn replay_interval(valid: Option<ValidTime>, from_commit: rtdb_value::time::Interval) -> Result<rtdb_value::time::Interval> {
    match valid {
        Some(ValidTime::Literal(interval)) => Ok(interval),
        None => Ok(from_commit),
        Some(_) => Err(invalid_record()),
    }
}

/// What a record keeps of its request binds the slot and the digest.
fn check_typed_identity(tx: &ResolvedTransact, request: &Recorded, head: Cut) -> Result<()> {
    let submission = request.submission().ok_or_else(invalid_record)?;
    if super::receipt_admission::check_seat(head, &submission.principal, &submission.submit, &request.key).is_err()
        || !same_slot(request.key.as_bytes(), None, tx.receipt.key.as_bytes(), tx.receipt_namespace)
        || crate::adapter::recorded_fingerprint(submission)? != tx.fingerprint
    {
        return Err(invalid_record());
    }
    Ok(())
}
