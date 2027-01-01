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

type Removals<'a> = BTreeMap<(&'a TableName, Vec<u8>), Vec<&'a adapter::Mutation>>;
type Erases<'a> = BTreeMap<&'a [u8], Vec<&'a adapter::EraseScope>>;

fn removals_of(ops: &[adapter::Mutation]) -> Removals<'_> {
    let mut removals = Removals::new();
    for op in ops {
        if let adapter::Mutation::Delete { table, key, .. } | adapter::Mutation::Retract { table, key, .. } = op {
            removals.entry((table, key.encoded())).or_default().push(op);
        }
    }
    removals
}

fn erases_of(ops: &[adapter::Mutation]) -> Erases<'_> {
    let mut erases = Erases::new();
    for op in ops {
        if let adapter::Mutation::Erase(erase) = op {
            for unit in &erase.scope_keys { erases.entry(unit.as_slice()).or_default().push(erase); }
        }
    }
    erases
}

/// What the operations of an applied arm ask for.
struct Asked<'a> {
    rows: BTreeSet<(TableName, Vec<u8>)>,
    /// The deletes and retracts, by the row that each names.
    removals: Removals<'a>,
    dropped: BTreeSet<&'a TableName>,
    /// The erases by each unit that they name, since an erase writes any number of rows.
    erases: Erases<'a>,
}

impl<'a> Asked<'a> {
    fn by(ops: &'a [adapter::Mutation]) -> Self {
        Self {
            rows: adapter::row_addresses(ops), removals: removals_of(ops), erases: erases_of(ops),
            dropped: ops.iter().filter_map(|op| match op { adapter::Mutation::DropTable { table, .. } => Some(table), _ => None }).collect(),
        }
    }

    fn drops(&self, table: &TableName) -> bool { self.dropped.contains(table) }

    /// What the operations say of a put to the row.
    fn puts(&self, table: &TableName, key: Vec<u8>) -> Asks {
        Asks {
            row: self.rows.contains(&(table.clone(), key)), table: self.drops(table), units: false,
        }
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

    fn removals<'s>(&'s self, table: &'s TableName, key: &[u8]) -> impl Iterator<Item = &'s adapter::Mutation> {
        self.removals.get(&(table, key.to_vec())).into_iter().flatten().copied()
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
    fn kept(answered: Answered) -> bool {
        matches!(answered, Answered::Applied | Answered::Full)
    }

    fn from_recorded(sub: &'a RecordedSubmission) -> Self {
        Self {
            principal: &sub.principal,
            expected_incarnation: sub.expected_incarnation,
            counter_actor: sub.counter_actor,
            publication_manifest: sub.publication_manifest,
            answered: sub.answered,
            has_premises: sub.sole().is_none() && Self::kept(sub.answered),
            submit: &sub.submit,
            kept_ops: sub.kept_ops(),
        }
    }

    fn from_author(author: &'a AuthorSubmission<'a>, answered: Answered) -> Self {
        let kept_ops: &[adapter::Mutation] = if Self::kept(answered) { &author.submit.ops } else { &[] };
        let has_counter = kept_ops.iter().any(|op| matches!(op, adapter::Mutation::AddOwnerCounter(_)));
        let counter_actor = has_counter.then_some(author.counter_actor).flatten();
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
        if Self::kept(self.answered) && !self.has_premises { Some(self.submit) } else { None }
    }

    fn maintenance(&self) -> Option<&'a adapter::Submit> {
        if Self::kept(self.answered) && *self.principal == adapter::SWEEP_PRINCIPAL && self.publication_manifest.is_none() {
            self.sole()
        } else {
            None
        }
    }

    fn applied_ops(&self) -> Option<&'a [adapter::Mutation]> {
        match self.answered {
            Answered::Applied => Some(self.kept_ops),
            Answered::Full | Answered::Refused => None,
        }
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
    let occasion = if reports.is_some() { Occasion::Recorded } else { Occasion::BeforeAppend };
    let head = order.head();
    let meta = &view.meta;
    if meta.placed() { return Err(rtdb_format_keys::log_record::extension_unsupported()); }
    let (Some(frame), Some(frame_bytes)) = (tx.submit_frame()?, &tx.adapter_frame) else {
        return check_unframed(tx);
    };
    if let Some(author) = author {
        if tx.request.is_none() {
            return Err(invalid_record());
        }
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
    if super::receipt_admission::check_seat(head, &author.principal, author.submit, author.key).is_err()
        || !same_slot(author.key.as_bytes(), None, tx.receipt.key.as_bytes(), tx.receipt_namespace)
        || author.fingerprint != tx.fingerprint
    {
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
    if frame.principal() != principal || frame.retry_key() != &submit.retry_key
        || frame.fingerprint() != &tx.fingerprint
        || receipt.adapter != Some(frame.evidence(adapter::batch_digest(frame_bytes)))
    {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_manifest(tx: &ResolvedTransact, adapter: &SubmissionView<'_>, frame: &SubmitFrame, order: crate::model::RecordOrder) -> Result<()> {
    let manifest = adapter.publication_manifest;
    if !frame.matches_order(&order)
        || frame.publication_manifest() != manifest
        || tx.staging_settlement().is_some_and(|edit| {
            !record_step::gives_back(edit.decision_time().is_some(), edit.next.charged_bytes(), edit.predecessor.charged_bytes())
                || (manifest.is_none() && !tx.has_erasure_staging_release())
        })
    {
        return Err(invalid_record());
    }
    Ok(())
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
    let submit = adapter.submit;
    if submit.names_sweep().is_some() && (
        !adapter.maintenance().and_then(adapter::Submit::sweep_entries).is_some_and(|entries| entries.iter().all(|entry| entry.expires <= receipt.system_time.0))
        || !matches!(frame.outcome(), BatchOutcome::Writes { .. })
    ) {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_bound_maintenance(adapter: &SubmissionView<'_>, frame: &SubmitFrame) -> Result<()> {
    let submit = adapter.submit;
    if submit.names_bound_reclaim().is_some() && (
        adapter.maintenance().and_then(adapter::Submit::bound_reclaim).is_none()
        || !matches!(frame.outcome(), BatchOutcome::Writes { .. })
    ) {
        return Err(invalid_record());
    }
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
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return false; };
    let [adapter::Write::Define {
        def, lineage: adapter::Lineage::Evolves { adds, staged, .. }, visibility: None, ..
    }, ends @ ..] = writes.as_slice() else { return false; };
    if !adds.is_empty() || !ends.iter().all(is_bound_end) { return false; }
    adapter.maintenance().and_then(adapter::Submit::index_activation).is_some_and(|expiry|
        expiry.table == def.table && staged.iter().all(|stage| stage.index.name != expiry.name))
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
    if manifest.is_some() && tx.staging_settlement().is_none() {
        return Err(invalid_record());
    }
    let ops = adapter.applied_ops().ok_or_else(invalid_record)?;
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
            if !record_step::answers_operation(add.mutation_ordinal, ordinal)
                || spec.delta != add.effective_delta
            {
                return Err(invalid_record());
            }
        }
        if let adapter::Mutation::Erase(_) = op {
            erased = erasures::take(erased, applied.cut.through, ordinal).ok_or_else(invalid_record)?;
        }
    }
    if !replay_w50_step::ordinals_complete(adds.next().is_some(), erased.len()) {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_counter(tx: &ResolvedTransact, view: &HeadState, adapter: &SubmissionView<'_>, ops: &[adapter::Mutation]) -> Result<()> {
    let (meta, receipt, submit) = (&view.meta, &tx.receipt, adapter.submit);
    let owner = submit.owner_counter_settlement()
        .map_or(HOME_OWNER, |settlement| settlement.serving_owner);
    let edit = tx.metadata.owner_counter_edit();
    if owner == HOME_OWNER {
        let lo = counter_lower(tx);
        let expected = super::judgment::counter_decision(ops, adapter.counter_actor, lo)?;
        if edit.map(|edit| &edit.decision) != expected.as_ref() {
            return Err(invalid_record());
        }
        if let Some(edit) = edit {
            if !change_step::tenure_fits(edit.tenure.owner == owner, edit.tenure.database == receipt.basis.database) {
                return Err(invalid_record());
            }
            meta.check_owner_counter_edit(edit, receipt.system_time)?;
        }
    } else if edit.is_some() {
        return Err(invalid_record());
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
    let has_op = ops.iter().any(|op| matches!(op, adapter::Mutation::SetGlobal { .. } | adapter::Mutation::InstantSeries(_)));
    let has_write = writes.iter().any(|write| matches!(write, adapter::Write::SetGlobal { .. } | adapter::Write::InstantSeries(_)));
    if !has_op && !has_write && tx.metadata.globals().is_none() && tx.metadata.instant_edits().is_empty() {
        return Ok(());
    }
    let receipt = &tx.receipt;
    let declared: BTreeMap<_, _> = ops.iter().filter_map(|op| match op {
        adapter::Mutation::SetGlobal { key, value_digest } => Some((key.clone(), *value_digest)),
        _ => None,
    }).collect();
    let mut applied_globals = super::super::Metadata::default();
    applied_globals.set_globals(writes);
    applied_globals.set_instant_series(receipt.basis.version(), writes);
    let requested = ops.iter().filter_map(|op| match op {
        adapter::Mutation::InstantSeries(edit) => Some(edit.at_commit(receipt.system_time.0)),
        _ => None,
    });
    if !applied_globals.same_instant_series(&tx.metadata)
        || !requested.eq(tx.metadata.instant_edits().iter().cloned().map(Some))
    {
        return Err(invalid_record());
    }
    check_global_values(tx, &applied_globals, &declared)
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

fn check_definitions(tx: &ResolvedTransact, writes: &[adapter::Write]) -> Result<()> {
    if !writes.iter().any(|write| matches!(write, adapter::Write::Define { .. })) { return Ok(()); }
    let grounds = definition_grounds(tx);
    for write in writes {
        if let adapter::Write::Define { def, uncovered_fields, .. } = write {
            let id = cells::definition_id(&def.table);
            let ground = grounds.get(id.as_slice()).ok_or_else(invalid_record)?;
            let stored = cells::decode_definition(ground)?;
            if &stored.uncovered_fields != uncovered_fields { return Err(invalid_record()); }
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
    let catalog = cells::definitions();
    for effect in &tx.effects {
        if let Effect::Put { table, cells, .. } = effect && *table == catalog && let Some(Value::Binary(key)) = cells.get("_id") {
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
    if closed.is_empty()
        && tx.metadata.defines().is_empty()
        && check_plain_puts_fast(tx, view, writes, cut, from_commit, applied.cut.through.0)?
    {
        return Ok(());
    }
    let placed = |table: &TableRef| view.snapshot().placement(table).placed_by_key_place();
    let lowered = lower(writes, &closed, applied.cut.through.0, receipt.system_time, &placed)?;
    // Candidate::write may split a lowered put at the inherited table TTL.
    let mut rows = tx.effects.iter().filter(|effect| effect.written_table().is_some());
    let mut replay = RowReplay { view, cut, from_commit, declared: BTreeMap::new(), storage: BTreeMap::new() };
    let mut definitions = tx.metadata.defines().iter();
    for op in lowered {
        if replay.apply_definition(&op, &mut definitions)? { continue; }
        replay.check_op(op, &mut rows)?;
    }
    if closed.is_empty() && rows.next().is_some() || definitions.next().is_some() { return Err(invalid_record()); }
    // An erase by unit also takes the learned models that a closed unit trained. The frame names none of them.
    let models = view.snapshot().iids(&rtdb_index::generation::router_models_table());
    crate::transact::decide::router::check_erased_models(rows, receipt.basis.version(), |id| models.of(id))?;
    check_remainders(tx, writes, &closed)?;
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

fn same_typed_cell(stored: &Value, expected: &typed::Value) -> Result<bool> {
    Ok(match expected {
        typed::Value::Bool(b) => matches!(stored, Value::Bool(s) if s == b),
        typed::Value::Int64(n) => matches!(stored, Value::I64(s) if s == n),
        typed::Value::Float64(f) => matches!(stored, Value::F64(s) if *s == f.0 || (s.is_nan() && f.0.is_nan())),
        typed::Value::Utf8(u) => matches!(stored, Value::Utf8(s) if s == u),
        typed::Value::Binary(b) | typed::Value::Id(b) | typed::Value::Geometry(b) => {
            matches!(stored, Value::Binary(s) if s == b)
        }
        typed::Value::Timestamp(t) => matches!(
            stored,
            Value::Timestamp { value, unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone: Some(tz), .. }
                if *value == *t && tz.as_str() == "UTC"
        ),
        _ => same_cell(stored, Some(&cells::stored(expected)?)),
    })
}

fn same_row_put_direct(
    stored: &StructFields<Value>, row: &typed::Row, key: &[u8], basis_bytes: &[u8],
) -> Result<bool> {
    let written_basis = SystemColumn::WrittenBasis.name();
    let Some(Value::Binary(stored_id)) = stored.get("_id") else { return Ok(false) };
    if stored_id.as_slice() != key { return Ok(false); }
    let Some(Value::Binary(stored_basis)) = stored.get(written_basis) else { return Ok(false) };
    if stored_basis.as_slice() != basis_bytes { return Ok(false); }
    let Some(Value::Binary(stored_prefix)) = stored.get(typed::KEY_PREFIX) else { return Ok(false) };
    if stored_prefix.as_slice() != row.key.prefix.as_slice() { return Ok(false); }
    let Some(stored_units) = stored.get(typed::UNITS) else { return Ok(false) };
    if !same_units_list(stored_units, &row.units) { return Ok(false); }
    if let Some(expires) = row.expires {
        let Some(stored_expires) = stored.get(typed::EXPIRES) else { return Ok(false) };
        if !matches!(
            stored_expires,
            Value::Timestamp { value, unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone: Some(tz), .. }
                if *value == expires && tz.as_str() == "UTC"
        ) {
            return Ok(false);
        }
    }
    let mut non_null = 0usize;
    for (name, val) in &row.columns {
        if val.is_null() { continue; }
        non_null += 1;
        let Some(actual) = stored.get(name) else { return Ok(false) };
        if !same_typed_cell(actual, val)? { return Ok(false); }
    }
    Ok(record_step::typed_row_width(stored.len(), row.expires.is_some(), non_null))
}

fn check_index_entry_put(
    actual: Option<&Effect>, view: &HeadState, basis: Basis, table: &TableName, index: Index,
    from_commit: Interval, expected_id: &[u8], expected_row: &[u8], place: &[u8], is_placed: bool,
    basis_bytes: &[u8],
) -> bool {
    let Some(Effect::Put { table: put, valid, cells: stored }) = actual else {
        return false;
    };
    let holds = |name: &str, expected: &[u8]| matches!(stored.get(name), Some(Value::Binary(held)) if held.as_slice() == expected);
    record_step::index_entry_agrees(
        view.meta.definition(put, basis).is_some_and(|d| d.ttl_micros.is_some()),
        table_matches_index(put, table, index) && *valid == from_commit,
        stored.len(),
        holds("_id", expected_id) && holds(SystemColumn::WrittenBasis.name(), basis_bytes) && holds(index::ROW_CELL, expected_row),
        is_placed.then(|| holds(typed::KEY_PREFIX, place)),
    )
}

/// Zero-allocation streaming verification for pure non-bound `Write::Put` batches without TTLs.
/// Returns `Ok(true)` only when every effect is proven identical to the `lower` path;
/// returns `Ok(false)` on any discrepancy or non-plain shape so the caller always falls back
/// to the authoritative `lower` verifier (never false-rejects).
fn check_plain_puts_fast(
    tx: &ResolvedTransact, view: &HeadState, writes: &[adapter::Write],
    cut: Cut, from_commit: Interval, position: u64,
) -> Result<bool> {
    for write in writes {
        match write {
            adapter::Write::Put { table, row } => {
                let reserved = row.columns.keys().any(|k| k.starts_with('_'));
                if !record_step::plain_put(rtdb_bounds::bound::is_bound_table(table), reserved) {
                    return Ok(false);
                }
            }
            _ => return Ok(false),
        }
    }
    let basis_bytes = cut.basis.to_bytes();
    let snapshot = view.snapshot();
    let mut rows = tx.effects.iter().filter(|effect| effect.written_table().is_some());
    let mut key_buf = Vec::new();
    let mut entry_buf = Vec::new();
    let mut cached_table: Option<(&TableName, bool)> = None;
    for write in writes {
        let adapter::Write::Put { table, row } = write else { return Ok(false) };
        let Some(Effect::Put { table: put, valid, cells: stored }) = rows.next() else {
            return Ok(false);
        };
        if view.meta.definition(put, cut.basis).is_some_and(|d| d.ttl_micros.is_some()) {
            return Ok(false);
        }
        if put.schema != table.schema || put.table != table.name {
            return Ok(false);
        }
        let is_placed = match cached_table {
            Some((t, p)) if t == table => p,
            _ => {
                let p = snapshot.placement(put).placed_by_key_place();
                cached_table = Some((table, p));
                p
            }
        };
        let Ok(expected_valid) = Interval::from_micros(row.valid.from, row.valid.to.unwrap_or(i64::MAX)) else {
            return Ok(false);
        };
        if expected_valid.is_empty() || *valid != expected_valid {
            return Ok(false);
        }
        key_buf.clear();
        rtdb_storage_encoding::index_key::ordered_bytes(&row.key.prefix, &mut key_buf);
        key_buf.extend_from_slice(&row.key.suffix);
        if same_row_put_direct(stored, row, &key_buf, &basis_bytes).ok() != Some(true) {
            return Ok(false);
        }
        // 1. Places index entry
        entry_buf.clear();
        rtdb_storage_encoding::index_key::ordered_bytes(&row.key.prefix, &mut entry_buf);
        if !check_index_entry_put(
            rows.next(), view, cut.basis, table, Index::Places, from_commit,
            &entry_buf, &entry_buf, &row.key.prefix, is_placed, &basis_bytes,
        ) {
            return Ok(false);
        }
        // 2. Changes index entry
        entry_buf.clear();
        rtdb_storage_encoding::index_key::ordered_bytes(&row.key.prefix, &mut entry_buf);
        entry_buf.extend_from_slice(&position.to_be_bytes());
        entry_buf.extend_from_slice(&row.key.suffix);
        if !check_index_entry_put(
            rows.next(), view, cut.basis, table, Index::Changes, from_commit,
            &entry_buf, &key_buf, &row.key.prefix, is_placed, &basis_bytes,
        ) {
            return Ok(false);
        }
        // 3. Units index entries
        for unit in &row.units {
            let digest = rtdb_storage_encoding::key_id::KeyId::of(unit).0;
            entry_buf.clear();
            entry_buf.extend_from_slice(&digest);
            entry_buf.extend_from_slice(&key_buf);
            if !check_index_entry_put(
                rows.next(), view, cut.basis, table, Index::Units, from_commit,
                &entry_buf, &key_buf, &row.key.prefix, is_placed, &basis_bytes,
            ) {
                return Ok(false);
            }
        }
        // 4. Expires index entry
        if let Some(at) = row.expires {
            entry_buf.clear();
            rtdb_storage_encoding::index_key::ordered_bytes(&row.key.prefix, &mut entry_buf);
            entry_buf.extend_from_slice(&rtdb_storage_encoding::signed_word::ordered_instant(at));
            entry_buf.extend_from_slice(&row.key.suffix);
            if !check_index_entry_put(
                rows.next(), view, cut.basis, table, Index::Expires, from_commit,
                &entry_buf, &key_buf, &row.key.prefix, is_placed, &basis_bytes,
            ) {
                return Ok(false);
            }
        }
    }
    if rows.next().is_some() {
        return Ok(false);
    }
    let empty_closed = BTreeSet::new();
    if check_remainders(tx, writes, &empty_closed).is_err()
        || check_applied_folds(tx, writes, &BTreeMap::new()).is_err()
    {
        return Ok(false);
    }
    Ok(true)
}

fn entity_id_matches_value(id: &EntityId, value: &Value) -> bool {
    match (id, value) {
        (EntityId::Binary(a), Value::Binary(b)) => a == b,
        (EntityId::String(a), Value::Utf8(b)) => a == b,
        (EntityId::Integer(a), Value::I64(b)) => a == b,
        (EntityId::Uuid(a), Value::Uuid(b)) => a == b,
        _ => *value == id.as_value(),
    }
}

fn same_put_image(stored: &StructFields<Value>, cells: &StructFields<Value>, id: &EntityId, basis_bytes: &[u8]) -> bool {
    let written_basis = SystemColumn::WrittenBasis.name();
    let Some(stored_id) = stored.get("_id") else { return false };
    if !entity_id_matches_value(id, stored_id) { return false; }
    let Some(Value::Binary(stored_basis)) = stored.get(written_basis) else { return false };
    if stored_basis.as_slice() != basis_bytes { return false; }
    record_step::image_width(
        stored.len(), cells.len(), cells.contains_key("_id"), cells.contains_key(written_basis),
    ) && stored.iter().all(|(name, value)| name == "_id" || name == written_basis || same_cell(value, cells.get(name)))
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
        let cut = self.cut;
        Ok(match op {
            LoweredOp::TypedStorage { table, columns } => Some((table,
                super::super::candidate::typed_storage(self.current_storage(table), columns)
                    .map_err(|_| invalid_record())?)),
            LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Drop }) => Some((table,
                super::super::candidate::dropped_storage(self.current_storage(table), cut.basis.position()))),
            LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Visibility(label) })
                => {
                let mut definition = self.current(table).cloned().ok_or_else(invalid_record)?;
                definition.visibility = Some(label.clone());
                Some((table, definition))
            }
            _ => None,
        })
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
        let class = self.declared.get(table).unwrap_or_else(|| snapshot.placement(table));
        if class.column().is_none_or(|column| column == "_id") { return Ok(None); }
        rtdb_fold_persisted::live::row_iid(snapshot.lineage_keys(), table, class, id, cells)
            .map(Some).map_err(|_| invalid_record())
    }

    fn check_op<'r>(&mut self, op: LoweredOp, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        match op {
            LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class) }) =>
                self.check_place(table, class, rows)?,
            LoweredOp::Put { table, id, cells, valid } => self.check_put(table, id, cells, valid, rows)?,
            LoweredOp::CloseUnits(units) => self.check_closures(units, rows)?,
            LoweredOp::Delete { table, id, locality, valid, units } => {
                let interval = replay_interval(valid, self.from_commit)?;
                let cells = locality.map(|locality| StructFields::from([(typed::KEY_PREFIX.to_owned(), locality.as_value())]));
                let iid = self.delete_iid(&table, &id, cells.as_ref())?;
                check_delete(rows.next(), &table, &id, iid, interval, &units)?;
            }
            LoweredOp::Row(row) => self.check_row(row, rows)?,
            LoweredOp::EraseVersions { table, id, versions, ends_visible, .. } =>
                self.check_versions(table, id, versions, ends_visible, rows)?,
            _ => {}
        }
        Ok(())
    }

    fn check_closures<'r>(&self, units: BTreeSet<Vec<u8>>, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        for unit in units {
            next_put(self.cut, rows.next(), &erased_units::marker_table(), &erased_units::marker_id(&unit),
                Interval::ALL, StructFields::default())?;
        }
        Ok(())
    }

    fn check_place<'r>(&mut self, table: TableRef, class: PlacementClass, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        let snapshot = self.view.snapshot();
        let declared = &mut self.declared;
        let prior = declared.get(&table).unwrap_or_else(|| snapshot.placement(&table));
        match record_step::placing(prior == &class, prior.is_home(), class.is_home()) {
            Placing::Stands => {}
            Placing::Records => {
                if rows.next() != Some(&Effect::Place { table: table.clone(), placement: class.clone() }) {
                    return Err(invalid_record());
                }
            }
            Placing::Refused => return Err(invalid_record()),
        }
        if !class.is_home() { declared.insert(table, class); }
        Ok(())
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
        let from_commit = self.from_commit;
        match row {
            RowEffect::Delete { table, ids, valid } => {
                let interval = replay_interval(valid, from_commit)?;
                for id in ids {
                    let iid = self.delete_iid(&table, &id, None)?;
                    check_delete(rows.next(), &table, &id, iid, interval, &BTreeSet::new())?;
                }
            }
            RowEffect::DeletePlaced { table, rows: placed_rows, valid } => {
                let interval = replay_interval(valid, from_commit)?;
                for row in placed_rows {
                    let cells = StructFields::from([(typed::KEY_PREFIX.to_owned(), row.locality.as_value())]);
                    let iid = self.delete_iid(&table, &row.id, Some(&cells))?;
                    check_delete(rows.next(), &table, &row.id, iid, interval, &BTreeSet::new())?;
                }
            }
            RowEffect::Erase { table, ids, .. } => self.check_erases(table, ids, rows)?,
            RowEffect::ErasePlaced { table, rows: placed_rows, .. } => self.check_placed_erases(table, placed_rows, rows)?,
            RowEffect::Put { .. } => {}
        }
        Ok(())
    }

    fn check_erases<'r>(&self, table: TableRef, ids: Vec<EntityId>, rows: &mut impl Iterator<Item = &'r Effect>) -> Result<()> {
        for id in ids {
            if rows.next() != Some(&Effect::Erase { table: table.clone(), id }) {
                return Err(invalid_record());
            }
        }
        Ok(())
    }

    fn check_placed_erases<'r>(
        &self, table: TableRef, placed_rows: Vec<crate::model::PlacedEntity>, rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        for row in placed_rows {
            let cells = StructFields::from([(typed::KEY_PREFIX.to_owned(), row.locality.as_value())]);
            let iid = self.delete_iid(&table, &row.id, Some(&cells))?.ok_or_else(invalid_record)?;
            if rows.next() != Some(&Effect::EraseIid { table: table.clone(), id: row.id, iid }) {
                return Err(invalid_record());
            }
        }
        Ok(())
    }

    fn check_versions<'r>(
        &self, table: TableRef, id: EntityId, versions: Vec<EraseMark>, ends_visible: bool,
        rows: &mut impl Iterator<Item = &'r Effect>,
    ) -> Result<()> {
        let snapshot = self.view.snapshot();
        let EntityId::Binary(key) = &id else { return Err(invalid_record()); };
        let class = self.declared.get(&table).unwrap_or_else(|| snapshot.placement(&table));
        let iid = crate::typed::placer::row_iid(snapshot.lineage_keys(), class, &table, key)
            .map_err(|_| invalid_record())?;
        Self::expect_versions(rows.next(), table, id, iid, versions, ends_visible)
    }

    fn expect_versions(actual: Option<&Effect>, table: TableRef, id: EntityId, iid: Iid, versions: Vec<EraseMark>, ends_visible: bool) -> Result<()> {
        if !matches!(actual, Some(Effect::EraseVersions {
            table: actual, id: address, iid: routed, versions: marks, ends_visible: ends, ..
        }) if actual == &table && address == &id && *routed == iid && marks == &versions && *ends == ends_visible) {
            return Err(invalid_record());
        }
        Ok(())
    }
}

fn check_remainders(tx: &ResolvedTransact, writes: &[adapter::Write], closed: &BTreeSet<Vec<u8>>) -> Result<()> {
    // An erase that leaves rows to later records names only those that the batch changes in another way too.
    if tx.effects.iter().any(|effect| matches!(effect, Effect::RowsOwed { .. }))
        && !change_step::may_owe_rows(!closed.is_empty(), rtdb_query::erase::parts::names_only_changed(writes))
    {
        return Err(invalid_record());
    }
    if tx.effects.iter().any(|effect| replay_w31_step::is_stray(effect.written_table().is_some(), effect.is_tally(),
        matches!(effect, Effect::RowsOwed { .. })))
    {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_applied_folds(tx: &ResolvedTransact, writes: &[adapter::Write], declared: &BTreeMap<TableRef, PlacementClass>) -> Result<()> {
    let folded = writes.iter().filter_map(|write| {
        let adapter::Write::FoldExpired { table, place, projection, events } = write else { return None; };
        let events = events.clone();
        (!events.is_empty()).then_some((table, place, projection, events))
    }).collect::<Vec<_>>();
    let applied_folds = tx.effects.iter().filter_map(|effect| match effect {
        Effect::FoldExpired { table, place, projection, events } => Some((table, place, projection, events.clone())),
        _ => None,
    }).collect::<Vec<_>>();
    if folded != applied_folds { return Err(invalid_record()); }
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
    rows: BTreeSet<(&'w TableName, Vec<u8>)>,
    versions: BTreeSet<((&'w TableName, Vec<u8>), VersionAt)>,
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
            adapter::Write::Put { table, row } => { self.rows.insert((table, row.key())); }
            adapter::Write::Delete { table, key, .. } => { self.rows.insert((table, key.clone())); }
            adapter::Write::Erase { table, key, versions, ends_visible: true, .. } => {
                self.versions.extend(versions.iter().map(|version| ((table, key.clone()), *version)));
            }
            _ => {}
        }
    }

    /// Whether the frame ends the row or the version of `event`, whose deadline has come at `time`.
    fn explains(&self, table: &'w TableName, event: &adapter::ExpiredEvent, time: Timestamp) -> bool {
        let row = (table, event.key.clone());
        let version = VersionAt { system_from: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal };
        let row_ended = self.rows.contains(&row);
        record_step::expiry_explained(event.deadline, time.0, row_ended, self.versions.contains(&(row, version)))
    }
}

/// The table that a write changes, and how. A global lies in no table.
fn changed(write: &adapter::Write) -> Option<(&TableName, Change)> {
    Some(match write {
        adapter::Write::SetGlobal { .. } => return None,
        adapter::Write::FoldExpired { table, .. } => (table, Change::Fold),
        adapter::Write::Define { def: TableDef { table, .. }, .. } | adapter::Write::InstantSeries(rtdb_series::instant::Edit { table, .. }) => (table, Change::Declare),
        adapter::Write::Put { table, .. } => (table, Change::Put),
        adapter::Write::Drop(table) => (table, Change::Drop),
        adapter::Write::Erase { table, .. } => (table, Change::Erase),
        adapter::Write::EndExpiries { table, .. } => (table, Change::EndExpiries),
        adapter::Write::Delete { table, valid, .. } => (table, removal(valid)),
    })
}

fn removal(valid: &adapter::DeleteValidTime) -> Change {
    match valid {
        adapter::DeleteValidTime::All => Change::RemoveAlways,
        adapter::DeleteValidTime::FromCommit => Change::RemoveFromCommit,
        adapter::DeleteValidTime::Interval(_) => Change::RemoveInterval,
    }
}

/// What the operations say of a write, and whether it depends on no erasure unit.
fn asks_of<'w>(write: &'w adapter::Write, asked: &Asked<'_>, ended: &Ended<'w>, time: Timestamp) -> (Asks, bool) {
    match write {
        adapter::Write::FoldExpired { table, events, .. } => {
            let all = events.iter().all(|event| ended.explains(table, event, time));
            (Asks { row: replay_w32_step::fold_explained(events.len(), all), ..Asks::default() }, true)
        }
        adapter::Write::Put { table, row } => (asked.puts(table, row.key()), row.units.is_empty()),
        adapter::Write::Drop(table) => (Asks { table: asked.drops(table), ..Asks::default() }, true),
        adapter::Write::Erase { units, .. } => (Asks { units: asked.erases(units), ..Asks::default() }, units.is_empty()),
        adapter::Write::Delete { table, key, valid, units } =>
            (Asks { row: asked.ends(table, key, units, valid, time), ..Asks::default() }, units.is_empty()),
        adapter::Write::Define { .. } | adapter::Write::InstantSeries(_) | adapter::Write::EndExpiries { .. }
        | adapter::Write::SetGlobal { .. } => (Asks::default(), true),
    }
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
        let Some((table, change)) = changed(write) else { return matches!(self.by, By::Batch) };
        let (asks, bare) = asks_of(write, asked, ended, time);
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
        if !rulings.allow(write, &asked, &ended, time) { return Err(invalid_record()); }
    }
    Ok(rulings.unexplained)
}

/// Consume row images in mutation order so an earlier put cannot stand in for an add on the same key.
fn check_put_images(ops: &[adapter::Mutation], writes: &[adapter::Write], time: Timestamp) -> Result<()> {
    let mut puts = writes.iter().filter_map(|write| match write {
        adapter::Write::Put { table, row } => Some((table, row)),
        _ => None,
    });
    for op in ops {
        match op {
            adapter::Mutation::Put { table, row } => {
                let found = next_put_image(&mut puts, table, &row.key.prefix, &row.key.suffix);
                if !replay_w49_step::accept_put(found.map(|stored| stored.units == row.units)) {
                    return Err(invalid_record());
                }
            }
            adapter::Mutation::AtomicAdd(add) => {
                let row = next_put_image(&mut puts, &add.table, &add.key.prefix, &add.key.suffix).ok_or_else(invalid_record)?;
                check_added_row(add, row, time)?;
            }
            _ => {}
        }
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
    for group in entries.chunk_by(|a, b| a.table == b.table && a.key == b.key) {
        let [first, ..] = group else { continue };
        let delete = pending.next_if(|write| deletes_entry(write, first)).is_some();
        let ended = pending.next_if(|write| ended_expiries(write, first).is_some()).and_then(|write| ended_expiries(write, first));
        let nominated = ended.is_none_or(|expiries| nominates(group, expiries));
        if !page_step::sweeps(delete, ended.map(BTreeSet::len), nominated, group.len()) { return Err(invalid_record()); }
    }
    if !pending.all(follows_page) { return Err(invalid_record()); }
    Ok(())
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
    *table == seeds
        && SeedRow::read(row).is_some_and(|seed| seed_advances(&seed, page))
        && moved.iter().all(moves_ledger)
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
    if !record_step::tells_room(disclosure.full, crossing.headroom)
        || !disclosure.contributors.mutations.contains(&crossing.mutation_index)
    {
        return Err(invalid_record());
    }
    for &ordinal in &disclosure.contributors.mutations {
        let table = match ops.get(ordinal as usize).ok_or_else(invalid_record)? {
            Mutation::Put { table, .. }
            | Mutation::Delete { table, .. } | Mutation::Retract { table, .. } => table,
            Mutation::AtomicAdd(add) => &add.table,
            _ => return Err(invalid_record()),
        };
        if *table != disclosure.table { return Err(invalid_record()); }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::licence::Licence;
    use adapter::Mutation;

    #[test]
    fn replay_requires_the_exact_put_scope_keys() {
        let table = TableName::new("app", "stock").unwrap();
        let ops = [Mutation::Put { table: table.clone(), row: rtdb_submit::submit::PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: [vec![0, 1]].into(), valid_from: None, valid_to: None,
            expires: None, columns: Default::default(),
        } }];
        let image = |unit| adapter::Write::Put { table: table.clone(), row: typed::Row {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: [unit].into(), valid: typed::ValidTime::ALWAYS, expires: None,
            columns: Default::default(),
        } };
        assert!(check_put_images(&ops, &[image(vec![0, 1])], Timestamp(10)).is_ok());
        assert!(check_put_images(&ops, &[image(vec![0, 2])], Timestamp(10)).is_err());
    }

    #[test]
    fn replay_needs_a_live_in_bounds_image_for_each_atomic_add() {
        let table = TableName::new("app", "stock").unwrap();
        let add = Mutation::AtomicAdd(rtdb_submit::submit::AtomicAdd {
            table: table.clone(), key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, column: "count".into(),
            delta: 1, min: Some(1), max: Some(5),
        });
        let put = Mutation::Put { table: table.clone(), row: rtdb_submit::submit::PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: BTreeSet::new(), valid_from: None, valid_to: None,
            expires: None, columns: Default::default(),
        } };
        let image = |value, expires| adapter::Write::Put { table: table.clone(), row: typed::Row {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS, expires,
            columns: [("count".into(), typed::Value::Int64(value))].into(),
        } };
        let at = Timestamp(10);
        assert!(check_put_images(std::slice::from_ref(&add), &[image(1, None)], at).is_ok());
        assert!(check_put_images(std::slice::from_ref(&add), &[image(0, None)], at).is_err());
        let ops = [put, add];
        assert!(check_put_images(&ops, &[image(4, None), image(5, None)], at).is_ok());
        assert!(check_put_images(&ops, &[image(4, None)], at).is_err());
        assert!(check_put_images(&ops, &[image(4, None), image(6, None)], at).is_err());
        assert!(check_put_images(&ops, &[image(4, None), image(5, Some(10))], at).is_err());
    }

    #[test]
    fn a_change_that_no_operation_names_is_refused_before_its_append_and_reported_after() {
        let table = TableName::new("app", "stock").unwrap();
        let other = TableName::new("app", "orders").unwrap();
        let key = |id: &[u8]| rtdb_storage_encoding::row_key::row_key(b"place", id);
        let none = BTreeSet::new();
        let erase = || Mutation::Erase(adapter::EraseScope { scope_keys: [b"unit".to_vec()].into() });
        let ops = [
            Mutation::Delete { table: table.clone(), key: rtdb_schema::model::PrimaryKey { prefix: b"place".to_vec(), suffix: b"one".to_vec() }, units: BTreeSet::new() },
            Mutation::DropTable { table: other.clone(), permit: [7; 32] },
            erase(),
            Mutation::Erase(adapter::EraseScope { scope_keys: [b"other".to_vec()].into() }),
        ];
        let asked = Asked::by(&ops);
        let unasked = Asks::default();
        assert_eq!(unasked, Asks { row: false, table: false, units: false });
        assert_eq!(asked.puts(&table, key(b"one")), Asks { row: true, ..unasked });
        assert_eq!(asked.puts(&table, key(b"two")), unasked);
        assert_eq!(asked.puts(&other, key(b"two")), Asks { table: true, ..unasked });
        assert!(!names(Change::Put, unasked) && !names(Change::Erase, Asks { row: true, ..unasked }));
        assert!(asked.deletes(&table, &key(b"one"), &none) && !asked.deletes(&table, &key(b"two"), &none));
        assert!(asked.drops(&other) && !asked.drops(&table));
        assert!(asked.erases(&[b"unit".to_vec()].into()));
        assert!(!asked.erases(&[b"unit".to_vec(), b"other".to_vec()].into()));
        assert!(!asked.erases(&BTreeSet::new()) && !asked.erases(&[b"else".to_vec()].into()));

        let bounds = rtdb_bounds::bound::bounds_table().table;
        for change in [Change::Put, Change::Erase, Change::Drop, Change::RemoveFromCommit] {
            let licence = licensed(By::Batch, owner_of(&table), change, false, true);
            assert_eq!(ruling(Occasion::BeforeAppend, licence), Ruling::Refuse);
            assert_eq!(ruling(Occasion::Recorded, licence), Ruling::Report);
        }
        for (change, bare) in [(Change::RemoveFromCommit, false), (Change::RemoveAlways, true), (Change::RemoveInterval, true), (Change::EndExpiries, true), (Change::Fold, true)] {
            assert_eq!(ruling(Occasion::Recorded, licensed(By::Batch, owner_of(&table), change, false, bare)), Ruling::Refuse);
        }
        assert_eq!(licensed(By::Batch, owner_of(&bounds), Change::Put, false, true), Licence::Given);
        assert_eq!(licensed(By::Reclaim, owner_of(&bounds), Change::RemoveAlways, false, true), Licence::Given);
        assert_eq!(licensed(By::Reclaim, owner_of(&table), Change::RemoveAlways, true, true), Licence::Refused);
        for by in [By::Batch, By::Sweep, By::Refusal] {
            for end in [Change::RemoveFromCommit, Change::RemoveAlways] {
                assert_eq!(licensed(by, owner_of(&bounds), end, false, true), Licence::Given, "the old end of a ledger row and the new one");
            }
        }
        for refund in [Change::Put, Change::RemoveFromCommit] {
            assert_eq!(licensed(By::Sweep, owner_of(&bounds), refund, false, true), Licence::Given);
            assert_eq!(licensed(By::Sweep, owner_of(&table), refund, false, true), Licence::Refused);
        }
    }

    #[test]
    fn sweep_cannot_omit_or_duplicate_the_ends_of_a_deleted_row() {
        let table = TableName::new("app", "stock").unwrap();
        let key = rtdb_storage_encoding::row_key::row_key(b"place", b"id");
        let page = [1, 2].map(|expires| adapter::ExpiryEntry { table: table.clone(), key: key.clone(), expires });
        let delete = adapter::Write::Delete {
            table: table.clone(), key: key.clone(), valid: adapter::DeleteValidTime::All, units: BTreeSet::new(),
        };
        let end = |expiries| adapter::Write::EndExpiries { table: table.clone(), key: key.clone(), expiries };
        assert!(check_sweep(&page, &[]).is_ok());
        assert!(check_sweep(&page, &[end([1].into())]).is_ok());
        assert!(check_sweep(&page, &[delete.clone(), end([1, 2].into())]).is_ok());
        assert!(check_sweep(&page, &[delete.clone()]).is_err());
        assert!(check_sweep(&page, &[delete.clone(), end([2].into())]).is_err());
        assert!(check_sweep(&page, &[end([1].into()), end([1].into())]).is_err());

        for valid in [adapter::DeleteValidTime::FromCommit, adapter::DeleteValidTime::All] {
            let refund = |table: TableName| adapter::Write::Delete { table, key: key.clone(), valid, units: BTreeSet::new() };
            let swept = |last| check_sweep(&page, &[delete.clone(), end([1, 2].into()), last]);
            assert!(swept(refund(rtdb_bounds::bound::bound_blocks_table().table)).is_ok());
            assert!(swept(refund(rtdb_bounds::bound::bounds_table().table)).is_ok());
            assert!(swept(refund(rtdb_bounds::bound::bound_seeds_table().table)).is_err());
            assert!(swept(refund(TableName::new("app", "other").unwrap())).is_err());
        }
    }

    #[test]
    fn redeclaration_after_drop_does_not_inherit_the_old_ttl() {
        use super::super::super::candidate::{dropped_storage, typed_storage};
        let prior = BranchTable { ttl_micros: Some(5), ..BranchTable::default() };
        let evolved = typed_storage(prior, &StructFields::new()).unwrap();
        assert_eq!(evolved.ttl_micros, Some(5));
        let fresh = typed_storage(dropped_storage(evolved, 9), &StructFields::new()).unwrap();
        assert_eq!(fresh.generation, 9);
        assert_eq!(fresh.ttl_micros, None);
        assert!(!fresh.dropped);
    }

    #[test]
    fn a_placed_delete_must_address_the_derived_row() {
        let table = TableRef::new("app", "stock");
        let id = entity_id(b"row");
        let units = BTreeSet::new();
        let iid = Iid([1; 16]);
        let placed = Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid, valid: Interval::ALL, units: units.clone() };
        let check = |expected| check_delete(Some(&placed), &table, &id, expected, Interval::ALL, &units);
        assert!(check(Some(iid)).is_ok());
        assert!(check(Some(Iid([2; 16]))).is_err());
        assert!(check(None).is_err());
        let ordinary = Effect::Delete { table: table.clone(), id: id.clone(), valid: Interval::ALL, units: units.clone() };
        assert!(check_delete(Some(&ordinary), &table, &id, Some(iid), Interval::ALL, &units).is_err());
    }

}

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
