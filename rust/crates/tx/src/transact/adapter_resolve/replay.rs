//! Validate a resolved record against its authenticated typed submit frame.

use rtdb_value::{coord::{DatabaseId, HOME_OWNER}, id::{Iid, PlacementClass}};
use rtdb_fold_persisted::history::held_copies_step::HeldCopiesStep;
use rtdb_domain::retry_identity::same_slot;
use super::*;
use rtdb_typed::{erase::binding::{self, BindingDecision, BindingIntent, BindingPoint, BindingRef, BoundUnit}, judge::bounded_add};
use super::licence::{Asks, By, Change, Occasion, Ruling, licensed, names, ruling};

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
mod replay_w41_step;
use replay_w41_step::stands_once;
use replay_w32_step::Page;

fn owner_of(table: &TableName) -> rtdb_typed::client_write::gate::Owner {
    rtdb_typed::client_write::owner(&table.schema, &table.name)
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
type Erases<'a> = BTreeMap<[u8; 32], BTreeMap<&'a [u8], Vec<&'a adapter::EraseUnits>>>;

fn removals_of(ops: &[adapter::Mutation]) -> Removals<'_> {
    let mut removals = Removals::new();
    for op in ops {
        if let adapter::Mutation::Delete { table, place, id, .. } | adapter::Mutation::Retract { table, place, id, .. } = op {
            removals.entry((table, rtdb_value::place::row_key(place, id))).or_default().push(op);
        }
    }
    removals
}

fn erases_of(ops: &[adapter::Mutation]) -> Erases<'_> {
    let mut erases = Erases::new();
    for op in ops {
        if let adapter::Mutation::Erase(erase) = op {
            let named = erases.entry(erase.permit).or_default();
            for unit in &erase.units { named.entry(unit.as_slice()).or_default().push(erase); }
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
    /// The erases by their permit and by each unit that they name, since an erase writes any number of rows.
    erases: Erases<'a>,
    holds: bool,
}

impl<'a> Asked<'a> {
    fn by(ops: &'a [adapter::Mutation], adds: &[adapter::BoundedAdd]) -> Self {
        Self {
            rows: adapter::row_addresses(ops, adds), removals: removals_of(ops), erases: erases_of(ops),
            dropped: ops.iter().filter_map(|op| match op { adapter::Mutation::DropTable { table, .. } => Some(table), _ => None }).collect(),
            holds: ops.iter().any(|op| matches!(op, adapter::Mutation::Erase(erase) if erase.hold.is_some())),
        }
    }

    fn drops(&self, table: &TableName) -> bool { self.dropped.contains(table) }

    /// What the operations say of a put to the row.
    fn puts(&self, table: &TableName, key: Vec<u8>) -> Asks {
        Asks {
            row: self.rows.contains(&(table.clone(), key)), table: self.drops(table), units: false,
            copies: self.holds && table.is_retention_hold(),
        }
    }

    fn deletes(&self, table: &TableName, key: &[u8], units: &BTreeSet<Vec<u8>>) -> bool {
        self.removals(table, key).any(|op| matches!(op, adapter::Mutation::Delete { units: carried, .. } if carried == units))
    }

    /// Whether an operation asks for a delete of the row over `valid`. The deciding view chooses the all-time span for a table
    /// without valid time, and the span from the commit for one with it. `check_binding_writes` matches each ended attachment
    /// with its adoption.
    fn ends(&self, table: &TableName, key: &[u8], units: &BTreeSet<Vec<u8>>, valid: &adapter::DeleteValidTime, time: Timestamp) -> bool {
        match valid {
            adapter::DeleteValidTime::All => replay_w32_step::names_delete(
                binding::is_system_table(table), *table == binding::attachment_table(), self.deletes(table, key, units),
            ),
            adapter::DeleteValidTime::FromCommit => self.deletes(table, key, units),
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

    fn erases(&self, permit: &[u8; 32], units: &BTreeSet<Vec<u8>>) -> bool {
        let Some(named) = self.erases.get(permit) else { return false };
        // One erase names every unit of the write, so each erase that names the first of them is asked.
        units.first().is_none_or(|unit| named.get(unit.as_slice()).into_iter().flatten().any(|erase| units.is_subset(&erase.units)))
    }
}

/// The checks a follower makes of an adapter record against the submit frame it carries, with no prior rows: the
/// frame decodes and binds the request, the receipt is the frame's, and a whole record repeats every lowered storage definition and row effect in order.
/// A record without a frame carries no adapter receipt.
///
/// A check that is newer than records which this build opens may refuse a record only [`Occasion::BeforeAppend`]. Of a record
/// that the log holds it reports the finding as an incident, and it refuses what each earlier build refused.
pub(in crate::transact) fn check_record(
    tx: &ResolvedTransact, view: &rtdb_fold_persisted::head::HeadState, order: crate::model::RecordOrder, occasion: Occasion,
) -> Result<()> {
    let head = order.head();
    let meta = &view.meta;
    if meta.placed() { return Err(rtdb_format::log_record::extension_unsupported()); }
    let (Some(frame), Some(frame_bytes)) = (tx.submit_frame()?, &tx.adapter_frame) else {
        return if tx.receipt.adapter.is_some() || (tx.staging_settlement().is_some() && !tx.has_erasure_staging_release())
            || tx.metadata.generation_floors().is_some()
            || tx.metadata.fence_edits().is_some() || tx.metadata.sets_globals() || tx.metadata.owner_counter_edit().is_some()
            || tx.retained_copies != 0
            || tx.effects.iter().any(|effect| matches!(effect, Effect::LineageAttach(_)))
        { Err(invalid_record()) } else { Ok(()) };
    };
    let request = tx.decoded_request().map_err(|_| invalid_record())?;
    check_typed_identity(tx, request, head)?;
    let adapter = request.submission().ok_or_else(invalid_record)?;
    let (principal, submit) = (&adapter.principal, &adapter.submit);
    // The record keeps the arm its own frame says was applied or full, and no other.
    if adapter.answered != Answered::of(frame.outcome()) {
        return Err(invalid_record());
    }
    if matches!(tx.receipt.outcome, Outcome::Then)
        && super::judgment::revoked_action(meta.principal_revocations(), principal, adapter.writes_fence(), &adapter.fences)
    {
        return Err(invalid_record());
    }
    let manifest = adapter.publication_manifest;
    frame.check_metadata_digest(tx.metadata.submit_digest()?)?;
    let receipt = &tx.receipt;
    crate::transact::outcome::check_adapter_receipt(receipt)?;
    let applied = frame.head();

    if !frame.matches_order(&order)
        || frame.publication_manifest() != manifest
        || tx.staging_settlement().is_some_and(|edit| {
            !record_step::gives_back(edit.decision_time().is_some(), edit.next.charged_bytes(), edit.predecessor.charged_bytes())
                || (manifest.is_none() && !tx.has_erasure_staging_release())
        })
        || frame.principal() != principal || frame.retry_key() != &submit.retry_key
        || frame.fingerprint() != &tx.fingerprint
        || receipt.adapter != Some(frame.evidence(adapter::batch_digest(frame_bytes)))
    {
        return Err(invalid_record());
    }
    if submit.names_sweep().is_some() && (
        !adapter.maintenance().and_then(adapter::Submit::sweep_entries).is_some_and(|entries| entries.iter().all(|entry| entry.expires <= receipt.system_time.0))
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, .. })
    ) {
        return Err(invalid_record());
    }
    if submit.names_bound_reclaim().is_some() && (
        adapter.maintenance().and_then(adapter::Submit::bound_reclaim).is_none()
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, .. })
    ) {
        return Err(invalid_record());
    }
    if submit.names_bound_seed().is_some() && (
        !matches!((adapter.maintenance().and_then(adapter::Submit::bound_seed), frame.outcome()), (Some(page), BatchOutcome::Writes { branch: adapter::Branch::Primary, writes, .. })
            if seeds_only(page, writes))
    ) {
        return Err(invalid_record());
    }
    if submit.names_index_expiry().is_some() && (
        !adapter.maintenance().and_then(adapter::Submit::index_stage_expiry).is_some_and(|expiry| {
            !rtdb_index::lifecycle::stage_live_at(receipt.system_time.0, expiry.expires_at_micros)
        })
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, writes, .. }
            if matches!(writes.as_slice(), [adapter::Write::Define {
                def, lineage: adapter::Lineage::Evolves { adds, staged, .. }, visibility: None, ..
            }, ends @ ..] if adds.is_empty() && ends.iter().all(|write| matches!(write, adapter::Write::Put { table, .. }
                if *table == rtdb_typed::bound::bound_ends_table().table)) && adapter.maintenance().and_then(adapter::Submit::index_stage_expiry).is_some_and(|expiry|
                expiry.table == def.table && staged.iter().all(|stage| stage.index.name != expiry.name))))
    ) {
        return Err(invalid_record());
    }
    match frame.outcome() {
        BatchOutcome::Writes { branch, writes, adds: added, condition_adds, row_deadlines, cancelled, erasures, .. } => {
            let cut = receipt.timed_cut();
            if manifest.is_some() && tx.staging_settlement().is_none() {
                return Err(invalid_record());
            }
            let ops = adapter.applied_ops(*branch).ok_or_else(invalid_record)?;
            frame.check_empty_order(adapter)?;
            check_binding_writes(ops, writes, &tx.effects, receipt.basis.version(), view)?;
            let operations = super::super::fences::selected_fence_operations(ops);
            let namespace = adapter.fence_namespace();
            match (tx.metadata.fence_edits(), frame.fences()) {
                (Some(edits), Some(states)) if !operations.is_empty()
                    && edits.operations() == operations.as_slice()
                    && Some(edits.namespace()) == namespace
                    && edits.incarnation() == meta.fence_incarnation() =>
                {
                    let folded = edits.fold(meta.fence_floors(), receipt.basis.version())?;
                    if folded.states != states {
                        return Err(invalid_record());
                    }
                    if !replay_w31_step::fence_only_fits(adapter.sole().is_some_and(adapter::Submit::fence_only), writes.len()) {
                        return Err(invalid_record());
                    }
                }
                (None, None) if operations.is_empty() => {}
                _ => return Err(invalid_record()),
            }
            tx.metadata.check_generation_floors(ops)?;
            let unexplained = check_changes(
                adapter.sole(), ops, adapter.condition_adds(), condition_adds, writes, receipt.system_time, occasion,
            )?;
            let mut adds = added.iter();
            let mut erased = erasures.as_slice();
            let mut deadlines = row_deadlines.iter();
            for (ordinal, op) in ops.iter().enumerate() {
                if let adapter::Mutation::Add(spec) = op {
                    let add = adds.next().ok_or_else(invalid_record)?;
                    let refuses = spec.overflow == rtdb_index::total::Overflow::Refuse;
                    if !record_step::answers_operation(add.mutation_ordinal, ordinal)
                        || !bounded_add::may_apply(refuses, spec.delta, add.effective_delta)
                    {
                        return Err(invalid_record());
                    }
                }
                if let adapter::Mutation::Erase(_) = op {
                    erased = erasures::take(erased, applied.cut.through, ordinal).ok_or_else(invalid_record)?;
                }
                if let adapter::Mutation::RowDeadline(edit) = op {
                    let expected = rtdb_typed::judge::row_deadline_receipt(edit, ordinal, frame.fingerprint(), receipt.system_time, applied.cut.through)
                        .map_err(|_| invalid_record())?;
                    if deadlines.next() != Some(&expected) { return Err(invalid_record()); }
                }
            }
            if adds.next().is_some() || !erased.is_empty() || deadlines.next().is_some() {
                return Err(invalid_record());
            }
            // Only an erase under a hold copies anything.
            if tx.retained_copies != 0 && !ops.iter().any(|op| matches!(op, adapter::Mutation::Erase(erase) if erase.hold.is_some())) {
                return Err(invalid_record());
            }
            use rtdb_fold_persisted::history::CounterDecision;
            let owner = submit.owner_counter_settlement().filter(|_| !adapter.has_alternative())
                .map_or(HOME_OWNER, |settlement| settlement.serving_owner);
            let edit = tx.metadata.owner_counter_edit();
            if owner == HOME_OWNER {
                let lo = edit.and_then(|edit| match &edit.decision {
                    CounterDecision::Settle { witnessed_lo, .. } => Some(*witnessed_lo),
                    CounterDecision::Add { .. } => None,
                }).filter(|lo| record_step::is_reached(lo.0, receipt.system_time.0));
                let expected = super::judgment::counter_decision(ops, adapter.fence_actor, lo)?;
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
            if applied_globals.globals() != tx.metadata.globals()
                || applied_globals.globals().map(|changes| &changes.0) != (!declared.is_empty()).then_some(&declared)
            {
                return Err(invalid_record());
            }
            // Each cancelled deadline's row is one the frame's writes remove, or one they write to, whose deadline had ended
            // before. Which of them had ended the record alone says: the slices that showed it may be gone.
            let (mut removed, mut dropped) = (BTreeSet::new(), BTreeSet::new());
            for write in writes.iter().filter(|_| !cancelled.is_empty()) {
                match write {
                    adapter::Write::Delete { table, key, .. } | adapter::Write::Erase { table, key, .. } => {
                        removed.insert((table.table_ref(), key.clone()));
                    }
                    adapter::Write::Put { table, row } => { removed.insert((table.table_ref(), row.key())); }
                    adapter::Write::Drop(table) => { dropped.insert(table.table_ref()); }
                    adapter::Write::Define { .. } | adapter::Write::EndExpiries { .. } | adapter::Write::FoldExpired { .. } | adapter::Write::SetGlobal { .. }
                    | adapter::Write::InstantSeries(_) => {}
                }
            }
            if !cancelled.iter().all(|ended| {
                let key = &ended.address.key;
                change_step::deadline_grounded(
                    dropped.contains(&key.table), removed.contains(&(key.table.clone(), key.bytes.to_vec())),
                )
            }) {
                return Err(invalid_record());
            }
            let mut grounds = BTreeMap::<&[u8], &StructFields<Value>>::new();
            if writes.iter().any(|write| matches!(write, adapter::Write::Define { .. })) {
                let catalog = cells::definitions();
                for effect in &tx.effects {
                    if let Effect::Put { table, cells, .. } = effect && *table == catalog && let Some(Value::Binary(key)) = cells.get("_id") {
                        grounds.entry(key).or_insert(cells);
                    }
                }
            }
            for write in writes {
                if let adapter::Write::Define { def, uncovered_fields, .. } = write {
                    let id = cells::definition_id(&def.table);
                    let ground = grounds.get(id.as_slice()).ok_or_else(invalid_record)?;
                    let stored = cells::decode_definition(ground)?;
                    if &stored.uncovered_fields != uncovered_fields { return Err(invalid_record()); }
                }
                if let adapter::Write::Define { def, visibility: Some(expected), .. } = write {
                    let table = def.table.table_ref();
                    let actual = tx.metadata.defines().iter().rev().find(|(defined, _)| *defined == table)
                        .and_then(|(_, definition)| definition.visibility.as_ref());
                    if actual != Some(expected) { return Err(invalid_record()); }
                }
            }
            // Match deletes over their exact valid-time interval as well as their keys.
            let from_commit = rtdb_value::time::Interval::new(receipt.system_time, Timestamp::MAX)?;
            let closed = closed_units(ops);
            if tx.metadata.fence_edits().is_some() {
                for write in writes {
                    let adapter::Write::Put { table, row } = write else { continue; };
                    if !rtdb_typed::bound::is_bound_table(table) { continue; }
                    check_bound_put(table, row, cells::cells(row)?, &tx.effects, cut)?;
                }
            }
            let placed = |table: &TableRef| view.snapshot().placement(table).placed_by_key_place();
            let lowered = lower(writes, &closed, applied.cut.through.0, receipt.system_time, &placed)?;
            // Candidate::write may split a lowered put at the inherited table TTL.
            let mut rows = tx.effects.iter().filter(|effect| effect.written_table().is_some());
            let next_put = |actual: Option<&Effect>, table: &TableRef, id: &EntityId, valid, mut cells: StructFields<Value>| -> Result<()> {
                cells.insert("_id".into(), id.as_value());
                cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
                match actual {
                    Some(Effect::Put { table: put, valid: over, cells: stored })
                        if put == table && *over == valid && crate::record_effect::same_image(stored, &cells) => Ok(()),
                    _ => Err(invalid_record()),
                }
            };
            let mut declared = BTreeMap::<TableRef, PlacementClass>::new();
            let mut definitions = tx.metadata.defines().iter();
            let mut storage = BTreeMap::<TableRef, BranchTable>::new();
            for op in lowered {
                let current = |table: &TableRef| storage.get(table).or_else(|| meta.definition(table, cut.basis));
                let edit = match &op {
                    LoweredOp::TypedStorage { table, columns } => Some((table,
                        super::super::candidate::typed_storage(current(table).cloned().unwrap_or_default(), columns)
                            .map_err(|_| invalid_record())?)),
                    LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Drop }) => Some((table,
                        super::super::candidate::dropped_storage(current(table).cloned().unwrap_or_default(), cut.basis.position()))),
                    LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Visibility(label) })
                        if ScopeTagColumn::builtin(table).is_none() => {
                        let mut definition = current(table).cloned().ok_or_else(invalid_record)?;
                        definition.visibility = Some(label.clone());
                        Some((table, definition))
                    }
                    _ => None,
                };
                if let Some((table, definition)) = edit {
                    if !definitions.next().is_some_and(|(name, actual)| name == table && actual == &definition) {
                        return Err(invalid_record());
                    }
                    storage.insert(table.clone(), definition);
                    continue;
                }
                let snapshot = view.snapshot();
                let delete_iid = |table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>| -> Result<Option<Iid>> {
                    let class = declared.get(table).unwrap_or_else(|| snapshot.placement(table));
                    if class.column().is_none_or(|column| column == "_id") { return Ok(None); }
                    rtdb_fold_persisted::live::row_iid(snapshot.lineage_keys(), table, class, id, cells)
                        .map(Some).map_err(|_| invalid_record())
                };
                match op {
                    LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class) }) => {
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
                    }
                    LoweredOp::Put { table, id, cells, valid } => {
                        // A drop followed by a fresh declaration resets even an inherited TTL.
                        let expires = current(&table).and_then(|def| def.ttl_micros)
                            .map(|ttl| super::super::candidate::expiry(cut.system_time, ttl)).transpose()
                            .map_err(|_| invalid_record())?;
                        let interval = replay_interval(valid, from_commit)?;
                        if interval.is_empty() { return Err(invalid_record()); }
                        let (live, expired) = super::super::candidate::put_intervals(interval, expires)?;
                        let tail = expired.map(|span| delete_iid(&table, &id, Some(&cells)).map(|iid| (span, iid))).transpose()?;
                        if let Some(span) = live { next_put(rows.next(), &table, &id, span, cells)?; }
                        if let Some((span, iid)) = tail {
                            check_delete(rows.next(), &table, &id, iid, span, &BTreeSet::new())?;
                        }
                    }
                    LoweredOp::CloseUnits(units) => {
                        for unit in units {
                            next_put(rows.next(), &erased_units::marker_table(), &erased_units::marker_id(&unit),
                                rtdb_value::time::Interval::ALL, StructFields::default())?;
                        }
                    }
                    LoweredOp::Delete { table, id, locality, valid, units } => {
                        let interval = replay_interval(valid, from_commit)?;
                        let cells = locality.map(|locality| StructFields::from([(typed::PLACE.to_owned(), locality.as_value())]));
                        let iid = delete_iid(&table, &id, cells.as_ref())?;
                        check_delete(rows.next(), &table, &id, iid, interval, &units)?;
                    }
                    LoweredOp::Row(RowEffect::Delete { table, ids, valid }) => {
                        let interval = replay_interval(valid, from_commit)?;
                        for id in ids {
                            let iid = delete_iid(&table, &id, None)?;
                            check_delete(rows.next(), &table, &id, iid, interval, &BTreeSet::new())?;
                        }
                    }
                    LoweredOp::Row(RowEffect::DeletePlaced { table, rows: placed_rows, valid }) => {
                        let interval = replay_interval(valid, from_commit)?;
                        for row in placed_rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            let iid = delete_iid(&table, &row.id, Some(&cells))?;
                            check_delete(rows.next(), &table, &row.id, iid, interval, &BTreeSet::new())?;
                        }
                    }
                    LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => {
                        for id in ids {
                            if rows.next() != Some(&Effect::Erase { table: table.clone(), id }) {
                                return Err(invalid_record());
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::ErasePlaced { table, rows: placed_rows, .. }) => {
                        for row in placed_rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            let iid = delete_iid(&table, &row.id, Some(&cells))?.ok_or_else(invalid_record)?;
                            if rows.next() != Some(&Effect::EraseIid { table: table.clone(), id: row.id, iid }) {
                                return Err(invalid_record());
                            }
                        }
                    }
                    LoweredOp::EraseVersions { table, id, versions, ends_visible, .. } => {
                        let EntityId::Binary(key) = &id else { return Err(invalid_record()); };
                        let class = declared.get(&table).unwrap_or_else(|| snapshot.placement(&table));
                        let iid = crate::typed::placer::row_iid(snapshot.lineage_keys(), class, &table, key)
                            .map_err(|_| invalid_record())?;
                        if !matches!(rows.next(), Some(Effect::EraseVersions {
                            table: actual, id: address, iid: routed, versions: marks, ends_visible: ends, ..
                        }) if actual == &table && address == &id && *routed == iid && marks == &versions && *ends == ends_visible) {
                            return Err(invalid_record());
                        }
                    }
                    _ => {}
                }
            }
            if closed.is_empty() && rows.next().is_some() || definitions.next().is_some() { return Err(invalid_record()); }
            // An erase by unit also takes the learned models that a closed unit trained. The frame names none of them.
            let models = view.snapshot().iids(&rtdb_index::generation::router_models_table());
            crate::transact::decide::router::check_erased_models(rows, receipt.basis.version(), |id| models.of(id))?;
            // An erase that leaves rows to later records names only those that the batch changes in another way too.
            if tx.effects.iter().any(|effect| matches!(effect, Effect::RowsOwed { .. }))
                && !change_step::may_owe_rows(!closed.is_empty(), rtdb_typed::erase::parts::names_only_changed(writes))
            {
                return Err(invalid_record());
            }
            // The copies that records ahead of it wrote are among those it counts. The head's register compares them with what
            // those records put ([`rtdb_fold_persisted::history::held_copies_step`]).
            if tx.effects.iter().any(|effect| matches!(effect, Effect::HeldCopies { step, .. }
                if !record_step::copies_counted(finished_copies(step), tx.retained_copies)))
            {
                return Err(invalid_record());
            }
            // Every row effect was matched above, and an expiry fold is matched below. A record carries no other effect.
            if tx.effects.iter().any(|effect| replay_w31_step::is_stray(effect.written_table().is_some(), effect.is_tally(),
                matches!(effect, Effect::BindingPremise { .. } | Effect::LineageAttach(_) | Effect::RowsOwed { .. }
                    | Effect::HeldCopies { .. })))
            {
                return Err(invalid_record());
            }
            let folded = writes.iter().filter_map(|write| {
                let adapter::Write::FoldExpired { table, place, projection, events } = write else { return None; };
                let events = events.clone();
                (!events.is_empty()).then_some((table, place, projection, events))
            }).collect::<Vec<_>>();
            let applied_folds = tx.effects.iter().filter_map(|effect| match effect {
                Effect::FoldExpired { table, place, projection, events } => Some((table, place, projection, events.clone())),
                _ => None,
            }).collect::<Vec<_>>();
            if folded != applied_folds
                || tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))
            {
                return Err(invalid_record());
            }
            let unexplained = unexplained.into_iter().map(|(table, change)| (table.to_string(), kind_of(change))).collect();
            crate::unexplained::report(receipt.basis.database_id(), receipt.basis.position(), &unexplained);
        }
        BatchOutcome::Refused(cause) => {
            let effects = reclaim_effects(frame.reclaimed_bounds(), receipt.timed_cut())?;
            if tx.effects != effects || !tx.metadata.is_empty() || tx.retained_copies != 0
            {
                return Err(invalid_record());
            }
            if let Refusal::Fence(cause) = cause
                && !adapter.fences.claims.iter().any(|claim| claim.fence == cause.fence())
            {
                return Err(invalid_record());
            }
            if let Some((branch, disclosure)) = cause.bound_denial() {
                check_bound_crossing(adapter.kept_ops(), adapter.condition_adds(), branch, disclosure)?;
            }
        }

    }
    Ok(())
}

/// The copies that a step names in all, where it is the one that finishes.
fn finished_copies(step: &HeldCopiesStep) -> Option<u64> {
    match step {
        HeldCopiesStep::Finished { copies } => Some(*copies),
        HeldCopiesStep::Written { .. } | HeldCopiesStep::Removed { .. } => None,
    }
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
        adapter::Write::Define { def: TableDef { table, .. }, .. } | adapter::Write::InstantSeries(rtdb_typed::instant::Edit { table, .. }) => (table, Change::Declare),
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
        adapter::Write::Erase { permit, units, .. } => (Asks { units: asked.erases(permit, units), ..Asks::default() }, units.is_empty()),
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

/// Checks each write of an applied arm against the operations of the arm and the rows that a page names, which needs no prior
/// row. `sole` is the submission where nothing of it was withheld, and `condition` the adds of its condition with their
/// `results`. It answers the changes that no operation names, which a replay reports.
fn check_changes<'w>(
    sole: Option<&adapter::Submit>, ops: &[adapter::Mutation], condition: &[adapter::BoundedAdd], results: &[adapter::AddResult],
    writes: &'w [adapter::Write], time: Timestamp, occasion: Occasion,
) -> Result<BTreeSet<(&'w TableName, Change)>> {
    let page = sole.and_then(adapter::Submit::sweep_entries);
    if let Some(entries) = page { check_sweep(entries, writes)?; }
    let reclaimed = sole.and_then(adapter::Submit::bound_reclaim);
    if let Some(rows) = reclaimed { check_bound_reclaim(rows, writes)?; }
    let ended = Ended::by(writes);
    let asked = Asked::by(ops, condition);
    let mut rulings = Rulings { by: decided_by(page.is_some(), reclaimed.is_some()), occasion, unexplained: BTreeSet::new() };
    for write in writes {
        if !rulings.allow(write, &asked, &ended, time) { return Err(invalid_record()); }
    }
    check_condition_adds(condition, results, writes, time)?;
    Ok(rulings.unexplained)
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
pub(crate) fn check_decision(submit: &adapter::Submit, batch: &rtdb_typed::judge::PreparedBatch) -> Result<()> {
    let kept = |branch| Ok::<_, Anomaly>((submit.selected_ops(branch).ok_or_else(invalid_record)?, submit.selected_adds(branch)));
    match batch.outcome() {
        BatchOutcome::Writes { branch, writes, condition_adds, .. } => {
            let (ops, condition) = kept(*branch)?;
            let sole = (submit.guards.is_empty() && submit.alternative.is_none()).then_some(submit);
            if let Some(page) = sole.and_then(adapter::Submit::bound_seed) && !seeds_only(page, writes) { return Err(invalid_record()); }
            check_changes(sole, ops, condition, condition_adds, writes, batch.time(), Occasion::BeforeAppend)?;
            let lowered = lower(writes, &closed_units(ops), batch.position().0, batch.time(), &|_| false)?;
            if lowered.iter().all(|op| lowers_a_write(writes, op)) { Ok(()) } else { Err(invalid_record()) }
        }
        BatchOutcome::Refused(cause) => {
            let basis = Basis::new([0; 16], batch.position().0);
            reclaim_effects(batch.reclaimed_bounds(), Cut { basis, system_time: batch.time() })?;
            let Some((branch, disclosure)) = cause.bound_denial() else { return Ok(()) };
            let (ops, condition) = kept(branch)?;
            check_bound_crossing(ops, condition, branch, disclosure)
        }
    }
}

/// Frame decoding checks the contiguous result ordinals. Bind every one to
/// the selected request and the corresponding put before any arm edits.
/// A follower has no opening row with which to rejudge the condition.
fn check_condition_adds(
    condition: &[adapter::BoundedAdd], results: &[adapter::AddResult], writes: &[adapter::Write], time: Timestamp,
) -> Result<()> {
    if condition.len() != results.len() || writes.len() < condition.len() { return Err(invalid_record()); }
    for ((add, result), write) in condition.iter().zip(results).zip(writes) {
        check_condition_add(add, result, write, time)?;
    }
    Ok(())
}

fn check_condition_add(add: &adapter::BoundedAdd, result: &adapter::AddResult, write: &adapter::Write, time: Timestamp) -> Result<()> {
    let adapter::Write::Put { table, row } = write else { return Err(invalid_record()) };
    let Some(typed::Value::Int64(next)) = row.columns.get(&add.column) else { return Err(invalid_record()) };
    if result.effective_delta != add.delta || table != &add.table || row.place != add.place || row.id != add.id
        || !row.live_at(time.0) || !bounded_add::may_reach(add.delta, *next, add.min, add.max)
    {
        return Err(invalid_record());
    }
    Ok(())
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
    use rtdb_typed::bound::{bound_seeds_table, is_bound_table};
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
    use rtdb_typed::bound::{SeedRow, bound_seeds_table};
    let seeds = bound_seeds_table().table;
    let [adapter::Write::Put { table, row }, moved @ ..] = writes else { return false };
    *table == seeds
        && SeedRow::read(row).is_some_and(|seed| seed_advances(&seed, page))
        && moved.iter().all(moves_ledger)
}

/// Whether a stored seed is the one of `page`, moved to where the page read.
fn seed_advances(seed: &rtdb_typed::bound::SeedRow, page: &adapter::BoundSeedPage) -> bool {
    let same_seed = seed.table == page.table && seed.index == page.index && seed.generation == page.generation;
    let reached = page.through.as_ref().or(page.after.as_ref());
    change_step::seed_fits(same_seed, seed.whole, page.through.is_none(), seed.reached.as_ref() == reached)
}

fn check_bound_crossing(
    ops: &[adapter::Mutation], adds: &[adapter::BoundedAdd], branch: adapter::Branch, disclosure: &adapter::CapacityDisclosure,
) -> Result<()> {
    use adapter::{Mutation, SubmitSite};
    let group = adapter::BoundGroup {
        table: disclosure.table.clone(),
        index: disclosure.index.clone(),
        scope: disclosure.scope.clone(),
    };
    let crossing = disclosure.first_crossing.ok_or_else(invalid_record)?;
    let index = crossing.mutation_index as usize;
    let (debits, contributes) = match crossing.site {
        SubmitSite::Condition => (
            adds.get(index).map(|add| &add.bound_debits),
            disclosure.contributors.condition_adds.contains(&crossing.mutation_index),
        ),
        site if site == SubmitSite::from(branch) => (
            ops.get(index).and_then(Mutation::bound_debits),
            disclosure.contributors.mutations.contains(&crossing.mutation_index),
        ),
        _ => return Err(invalid_record()),
    };
    if !contributes
        || !debits.is_some_and(|debits| debits.groups().contains(&group))
    {
        return Err(invalid_record());
    }
    check_disclosed(disclosure, crossing.headroom, ops.len(), adds.len())
}

/// A disclosure tells the room of its bound, and names only contributors among `ops` operations and `adds` adds.
fn check_disclosed(disclosure: &adapter::CapacityDisclosure, headroom: u64, ops: usize, adds: usize) -> Result<()> {
    if !replay_w32_step::discloses(
        record_step::tells_room(disclosure.full, headroom),
        record_step::ordinals_fit(disclosure.contributors.mutations.last().copied(), ops),
        record_step::ordinals_fit(disclosure.contributors.condition_adds.last().copied(), adds),
    ) {
        return Err(invalid_record());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::licence::Licence;
    use adapter::{Alternative, BoundContributors, BoundCrossing, BoundDebits,
        BoundedAdd, BoundedAddGroup, Branch, CapacityDisclosure, Condition, Mutation, SubmitSite};

    #[test]
    fn replay_needs_each_condition_occurrence_even_when_the_net_is_zero() {
        let table = TableName::new("app", "stock").unwrap();
        let add = |id, delta| BoundedAdd {
            table: table.clone(), place: vec![1], id: vec![id], column: "units".into(), delta,
            min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse, expires: Some(12),
            units_on_create: BTreeSet::new(), bound_debits: BoundDebits::default(), bindings: Vec::new(),
        };
        let put = |id| adapter::Write::Put { table: table.clone(), row: typed::Row {
            place: vec![1], id: vec![id], units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS,
            expires: Some(12), columns: [("units".into(), typed::Value::Int64(2))].into(),
        }};
        let condition = [add(1, 1), add(2, 0), add(3, -1)];
        let results = [
            adapter::AddResult { mutation_ordinal: 0, effective_delta: 1 },
            adapter::AddResult { mutation_ordinal: 1, effective_delta: 0 },
            adapter::AddResult { mutation_ordinal: 2, effective_delta: -1 },
        ];
        let writes = [put(1), put(2), put(3)];
        assert!(check_condition_adds(&condition, &results, &writes, Timestamp(11)).is_ok());
        assert!(check_condition_adds(&condition, &[], &writes, Timestamp(11)).is_err());
        assert!(check_condition_adds(&condition, &results, &writes[..2], Timestamp(11)).is_err());
        assert!(check_condition_adds(&condition, &results, &[put(1), put(3), put(2)], Timestamp(11)).is_err());
        assert!(check_condition_adds(&condition, &results, &writes, Timestamp(12)).is_err());
        assert!(check_condition_adds(&[], &[], &[], Timestamp(11)).is_ok());
        assert!(check_condition_adds(&[], &results, &writes, Timestamp(11)).is_err());
    }

    /// An older build gave the row that an add creates all of valid time, whatever slices the row had beside it.
    #[test]
    fn a_created_counter_replays_over_all_of_valid_time_and_over_a_gap() {
        let table = TableName::new("app", "stock").unwrap();
        let add = BoundedAdd {
            table: table.clone(), place: vec![1], id: vec![2], column: "units".into(), delta: 1,
            min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse, expires: None,
            units_on_create: BTreeSet::new(), bound_debits: BoundDebits::default(), bindings: Vec::new(),
        };
        let result = adapter::AddResult { mutation_ordinal: 0, effective_delta: 1 };
        for valid in [typed::ValidTime::ALWAYS, typed::ValidTime { from: 5, to: Some(20) }] {
            let writes = [adapter::Write::Put { table: table.clone(), row: typed::Row {
                place: vec![1], id: vec![2], units: BTreeSet::new(), valid, expires: None,
                columns: [("units".into(), typed::Value::Int64(1))].into(),
            } }];
            for occasion in [Occasion::BeforeAppend, Occasion::Recorded] {
                let ops = [Mutation::Add(add.clone())];
                assert!(check_changes(None, &ops, &[], &[], &writes, Timestamp(11), occasion).unwrap().is_empty());
                assert!(check_changes(None, &[], std::slice::from_ref(&add), std::slice::from_ref(&result), &writes, Timestamp(11), occasion)
                    .unwrap().is_empty());
            }
        }
    }

    #[test]
    fn a_change_that_no_operation_names_is_refused_before_its_append_and_reported_after() {
        let table = TableName::new("app", "stock").unwrap();
        let other = TableName::new("app", "orders").unwrap();
        let held = TableName::new("rtdb", "held").unwrap();
        let key = |id: &[u8]| rtdb_value::place::row_key(b"place", id);
        let none = BTreeSet::new();
        let erase = |hold| Mutation::Erase(adapter::EraseUnits {
            units: [b"unit".to_vec()].into(), permit: [7; 32], hold, requested_at: None,
        });
        let ops = [
            Mutation::Delete { table: table.clone(), place: b"place".to_vec(), id: b"one".to_vec(), units: BTreeSet::new() },
            Mutation::DropTable { table: other.clone(), permit: [7; 32] },
            erase(None),
        ];
        let asked = Asked::by(&ops, &[]);
        let unasked = Asks::default();
        assert_eq!(asked.puts(&table, key(b"one")), Asks { row: true, ..unasked });
        assert_eq!(asked.puts(&table, key(b"two")), unasked);
        assert_eq!(asked.puts(&other, key(b"two")), Asks { table: true, ..unasked });
        assert_eq!(asked.puts(&held, key(b"two")), unasked);
        assert!(!names(Change::Put, unasked) && !names(Change::Erase, Asks { row: true, ..unasked }));
        assert!(asked.deletes(&table, &key(b"one"), &none) && !asked.deletes(&table, &key(b"two"), &none));
        assert!(asked.drops(&other) && !asked.drops(&table));
        assert!(asked.erases(&[7; 32], &[b"unit".to_vec()].into()));
        assert!(!asked.erases(&[8; 32], &[b"unit".to_vec()].into()) && !asked.erases(&[7; 32], &[b"else".to_vec()].into()));
        let holds = [erase(Some(adapter::Hold { id: vec![1; 16], at: adapter::HoldAt::Source, on: [(b"unit".to_vec(), adapter::HeldUnit::MayBeGone)].into(), rows: [].into() }))];
        assert_eq!(Asked::by(&holds, &[]).puts(&held, key(b"two")), Asks { copies: true, ..unasked });

        let bounds = rtdb_typed::bound::bounds_table().table;
        for change in [Change::Put, Change::Erase, Change::Drop, Change::RemoveFromCommit] {
            let licence = licensed(By::Batch, owner_of(&table), change, false, true);
            assert_eq!(ruling(Occasion::BeforeAppend, licence), Ruling::Refuse);
            assert_eq!(ruling(Occasion::Recorded, licence), Ruling::Report);
        }
        for (change, bare) in [(Change::RemoveFromCommit, false), (Change::RemoveAlways, true), (Change::RemoveInterval, true), (Change::EndExpiries, true), (Change::Fold, true)] {
            assert_eq!(ruling(Occasion::Recorded, licensed(By::Batch, owner_of(&table), change, false, bare)), Ruling::Refuse);
        }
        assert_eq!(licensed(By::Batch, owner_of(&bounds), Change::Put, false, true), Licence::Given);
        assert_eq!(licensed(By::Batch, owner_of(&rtdb_typed::erase::binding::table()), Change::Put, false, true), Licence::Given);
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
        let key = rtdb_value::place::row_key(b"place", b"id");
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
            assert!(swept(refund(rtdb_typed::bound::bound_blocks_table().table)).is_ok());
            assert!(swept(refund(rtdb_typed::bound::bounds_table().table)).is_ok());
            assert!(swept(refund(rtdb_typed::bound::bound_seeds_table().table)).is_err());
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

    #[test]
    fn a_crossing_requires_a_refusable_group_at_its_exact_site() {
        let group = adapter::BoundGroup {
            table: TableName::new("app", "stock").unwrap(), index: "item_count".into(), scope: Vec::new(),
        };
        let add = |group: adapter::BoundGroup, debits: Vec<adapter::BoundGroup>| BoundedAdd {
            table: group.table.clone(), place: vec![1], id: vec![2], column: "units".into(), delta: 1,
            min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse,
            expires: None, units_on_create: BTreeSet::new(),
            bound_debits: BoundDebits::new(debits).unwrap(),
            bindings: Vec::new(),
        };
        let submit = adapter::Submit {
            fence_lineage: None, blinding: None,
            database_id: [1; 32], retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(), guards: Vec::new(),
            ops: vec![Mutation::Add(add(group.clone(), Vec::new()))],
            alternative: Some(Alternative {
                condition: Condition::Adds(BoundedAddGroup::new(vec![add(group.clone(), vec![group.clone()])]).unwrap()),
                on_false: Vec::new(),
            }),
            within: None,
        };
        let disclosure = CapacityDisclosure {
            table: group.table, index: group.index, scope: group.scope, full: true,
            contributors: BoundContributors { mutations: BTreeSet::from([0]), condition_adds: BTreeSet::from([0]) },
            first_crossing: Some(BoundCrossing { site: SubmitSite::Condition, mutation_index: 0, headroom: 0 }),
            exact_bound: false,
        };
        assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &disclosure).is_ok());
        for site in [SubmitSite::Primary, SubmitSite::Alternative] {
            let mut changed = disclosure.clone();
            changed.first_crossing.as_mut().unwrap().site = site;
            assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &changed).is_err());
        }
        let mut missing = disclosure.clone();
        missing.contributors.condition_adds.clear();
        assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &missing).is_err());
        let mut wrong = disclosure;
        wrong.index = "another_total".into();
        assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &wrong).is_err());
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

/// The bindings that the operations of a batch ask for. A client chooses how many units its batch binds, so each lookup is by
/// key and the check stays linear.
#[derive(Default)]
struct Bindings<'a> {
    issued: BTreeMap<(Vec<u8>, BoundUnit), &'a BindingRef>,
    attaches: BTreeMap<Vec<u8>, Vec<&'a BindingRef>>,
    adopts: BTreeMap<Vec<u8>, Vec<&'a BindingRef>>,
    expected: BTreeSet<(BoundUnit, DatabaseId)>,
}

impl<'a> Bindings<'a> {
    fn of(ops: &'a [adapter::Mutation]) -> Self {
        let Self { mut issued, mut attaches, mut adopts, mut expected } = Self::default();
        for binding in ops.iter().flat_map(adapter::Mutation::binding_refs) {
            match binding.intent {
                BindingIntent::Propose(unit) => { issued.entry((binding.key(), unit)).or_insert(binding); }
                BindingIntent::Adopt { unit, .. } => {
                    issued.entry((binding.key(), unit)).or_insert(binding);
                    adopts.entry(binding.attachment_key()).or_default().push(binding);
                }
                BindingIntent::Attach { unit, descendant } => {
                    attaches.entry(binding.attachment_key()).or_default().push(binding);
                    expected.insert((unit, descendant));
                }
                BindingIntent::Existing(_) => {}
            }
        }
        Self { issued, attaches, adopts, expected }
    }
}

/// A write that carries bindings: its table, the key of its row, the bindings, and the units that it names itself.
type Carrier<'a> = (&'a TableName, Vec<u8>, &'a Vec<BindingRef>, Option<&'a BTreeSet<Vec<u8>>>);

/// The first stored put of each row, and every put of the frame. A batch without a carrier has a use for neither: any write of
/// a binding in it is refused.
#[derive(Default)]
struct Puts<'a> {
    stored: BTreeMap<(&'a TableRef, &'a [u8]), &'a StructFields<Value>>,
    framed: BTreeMap<(&'a TableName, Vec<u8>), Vec<&'a typed::Row>>,
}

impl<'a> Puts<'a> {
    fn of(effects: &'a [Effect], writes: &'a [adapter::Write]) -> Self {
        let mut puts = Self::default();
        for effect in effects {
            if let Effect::Put { table, cells, .. } = effect && let Some(Value::Binary(id)) = cells.get("_id") {
                puts.stored.entry((table, id.as_slice())).or_insert(cells);
            }
        }
        for write in writes {
            if let adapter::Write::Put { table, row } = write { puts.framed.entry((table, row.key())).or_default().push(row); }
        }
        puts
    }
}

fn check_binding_writes(
    ops: &[adapter::Mutation], writes: &[adapter::Write], effects: &[Effect], position: Version,
    head: &rtdb_fold_persisted::head::HeadState,
) -> Result<()> {
    let bindings = Bindings::of(ops);
    // Each carrier of bindings: a bound put names its exact units, and a bound add only the units it binds, since a
    // live counter keeps its own.
    let carriers: Vec<_> = ops.iter().filter_map(|op| match op {
        adapter::Mutation::PutBound { table, row, bindings } =>
            Some((table, rtdb_value::place::row_key(&row.place, &row.id), bindings, Some(&row.units))),
        adapter::Mutation::Add(add) if !add.bindings.is_empty() =>
            Some((&add.table, rtdb_value::place::row_key(&add.place, &add.id), &add.bindings, None)),
        _ => None,
    }).collect();
    let puts = if carriers.is_empty() { Puts::default() } else { Puts::of(effects, writes) };
    let position = i64::try_from(position.0).map_err(|_| invalid_record())?;
    let created = created_bindings(&bindings, &puts, writes, position)?;
    check_attachments(&bindings, &puts, &created, writes, position)?;
    let held = adopted_from(effects, bindings.expected)?;
    let premises = premises_of(carriers, &puts, &created, &held, head)?;
    check_premises(effects, &premises)
}

/// The bindings that the record creates, each by its key. Each is one that the batch issued, and is stored as it was issued.
fn created_bindings(
    bindings: &Bindings<'_>, puts: &Puts<'_>, writes: &[adapter::Write], position: i64,
) -> Result<BTreeMap<Vec<u8>, BoundUnit>> {
    let table = binding::table();
    let live_storage = table.table_ref();
    let mut created = BTreeMap::new();
    for write in writes {
        let adapter::Write::Put { table: target, row } = write else { continue; };
        if *target != table { continue; }
        let Some(typed::Value::Binary(bytes)) = row.columns.get(binding::UNIT) else { return Err(invalid_record()); };
        let unit = BoundUnit::from_bytes(bytes).ok_or_else(invalid_record)?;
        let key = row.key();
        let named = bindings.issued.get(&(key.clone(), unit)).ok_or_else(invalid_record)?;
        let cells = puts.stored.get(&(&live_storage, key.as_slice())).ok_or_else(invalid_record)?;
        let fits = stores_binding(named, row, cells, unit, position);
        if !stands_once(fits, created.insert(key, unit).is_some()) { return Err(invalid_record()); }
    }
    Ok(created)
}

/// Whether the frame and the stored cells both hold `named` with `unit`, issued at `position`.
fn stores_binding(named: &BindingRef, row: &typed::Row, cells: &StructFields<Value>, unit: BoundUnit, position: i64) -> bool {
    replay_w31_step::stores_binding(
        *row == named.live_row(unit, position),
        matches!(cells.get(binding::UNIT), Some(Value::Binary(value)) if *value == unit.bytes()),
        matches!(cells.get(binding::SUBJECT), Some(Value::Binary(value)) if value.as_slice() == named.subject.as_slice()),
        matches!(cells.get(binding::ISSUED), Some(Value::I64(value)) if *value == position),
        erased_units::row_units(cells.get(typed::UNITS)) == vec![unit.bytes()],
    )
}

/// Checks each attachment that the record writes or ends, each of them once.
fn check_attachments(
    bindings: &Bindings<'_>, puts: &Puts<'_>, created: &BTreeMap<Vec<u8>, BoundUnit>, writes: &[adapter::Write], position: i64,
) -> Result<()> {
    let attachments = binding::attachment_table();
    let storage = attachments.table_ref();
    let (mut attached, mut removed) = (BTreeSet::new(), BTreeSet::new());
    for write in writes {
        let stands = match write {
            adapter::Write::Put { table, row } if *table == attachments => {
                let key = row.key();
                let stored = puts.stored.get(&(&storage, key.as_slice())).copied();
                stands_once(stores_attachment(bindings, stored, row, &key, position)?, !attached.insert(key))
            }
            adapter::Write::Delete { table, key, valid, units } if *table == attachments => {
                let ends = replay_w31_step::ends_attachment(
                    units.is_empty(), *valid == adapter::DeleteValidTime::All, is_adopted(bindings, created, key),
                );
                stands_once(ends, !removed.insert(key))
            }
            _ => true,
        };
        if !stands { return Err(invalid_record()); }
    }
    Ok(())
}

/// Whether the attachment in `row` is one that the batch asked for, and its `stored` cells hold it.
fn stores_attachment(
    bindings: &Bindings<'_>, stored: Option<&StructFields<Value>>, row: &typed::Row, key: &[u8], position: i64,
) -> Result<bool> {
    let asked = bindings.attaches.get(key).into_iter().flatten().any(|binding| binding.intent.descendant()
        .is_some_and(|descendant| *row == binding.attachment_row(descendant, position)));
    if !asked { return Ok(false); }
    let physical = cells::cells(row)?;
    Ok(stored.is_some_and(|cells| physical.iter().all(|(name, value)| cells.get(name) == Some(value))))
}

/// Whether the record creates a binding that adopts the attachment at `key`.
fn is_adopted(bindings: &Bindings<'_>, created: &BTreeMap<Vec<u8>, BoundUnit>, key: &[u8]) -> bool {
    bindings.adopts.get(key).into_iter().flatten().any(|binding| created.get(&binding.key()) == Some(&binding.intent.unit()))
}

type Adopted = (rtdb_domain::cell::Cell, BindingPoint, BoundUnit, DatabaseId);

/// The premises that adopt a unit from a descendant, once the record is found to attach exactly the units that were `expected`.
fn adopted_from(effects: &[Effect], expected: BTreeSet<(BoundUnit, DatabaseId)>) -> Result<BTreeSet<Adopted>> {
    let mut recorded = BTreeSet::new();
    let mut held = BTreeSet::new();
    for effect in effects {
        match effect {
            Effect::LineageAttach(attach) => {
                if !recorded.insert((attach.unit, attach.descendant)) { return Err(invalid_record()); }
            }
            Effect::BindingPremise { carrier, point, decision, adopted_from: Some(from) } => {
                held.insert((*carrier, *point, decision.unit(), *from));
            }
            _ => {}
        }
    }
    if recorded != expected { return Err(invalid_record()); }
    Ok(held)
}

/// What a premise may say: the carrier's cell, the binding, and whether this batch created it.
type Premises = BTreeMap<(rtdb_domain::cell::Cell, BindingPoint, BoundUnit, Option<DatabaseId>), bool>;

/// What the premises of a record may say of its `carriers`.
fn premises_of(
    carriers: Vec<Carrier<'_>>, puts: &Puts<'_>, created: &BTreeMap<Vec<u8>, BoundUnit>, held: &BTreeSet<Adopted>,
    head: &rtdb_fold_persisted::head::HeadState,
) -> Result<Premises> {
    let mut premises = Premises::new();
    for carrier in carriers {
        check_carrier(&carrier, &puts.framed)?;
        let (table, key, bindings, _) = carrier;
        let carrier_table = table.table_ref();
        if !puts.stored.contains_key(&(&carrier_table, key.as_slice())) { continue; }
        let carrier = crate::typed::placer::declared_cell(head, &carrier_table, &key);
        for binding in bindings.iter().filter(|binding| !binding.intent.attach_only()) {
            let unit = binding.intent.unit();
            let point = binding.point(unit.anchor().cell_number());
            let descendant = binding.intent.descendant();
            if let Some(from) = descendant && !held.contains(&(carrier, point, unit, from)) { return Err(invalid_record()); }
            let creates = created.get(&binding.key()) == Some(&unit);
            *premises.entry((carrier, point, unit, descendant)).or_insert(false) |= creates;
        }
    }
    Ok(premises)
}

/// A batch may put one row more than once, so some put of the row carries these units and not each. The effects match the
/// writes one by one, with their units.
fn check_carrier(carrier: &Carrier<'_>, puts: &BTreeMap<(&TableName, Vec<u8>), Vec<&typed::Row>>) -> Result<()> {
    let (table, key, bindings, units) = carrier;
    let bound: BTreeSet<_> = bindings.iter().map(|binding| binding.intent.unit().bytes()).collect();
    let exact = units.map(|units| units.union(&bound).cloned().collect::<BTreeSet<_>>());
    if bindings.is_empty() || !puts.get(&(*table, key.clone())).into_iter().flatten().any(|applied| match &exact {
        Some(exact) => applied.units == *exact,
        None => bound.is_subset(&applied.units),
    }) {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_premises(effects: &[Effect], premises: &Premises) -> Result<()> {
    for effect in effects {
        let Effect::BindingPremise { carrier, point, decision, adopted_from } = effect else { continue; };
        let created = premises.get(&(*carrier, *point, decision.unit(), *adopted_from)).copied();
        if !record_step::premise_holds(created, matches!(decision, BindingDecision::Create(_))) { return Err(invalid_record()); }
    }
    Ok(())
}

/// Checks the payload of a frame put, which its record carries once.
pub(super) fn check_bound_put(
    table: &TableName, row: &typed::Row, mut expected: StructFields<Value>, effects: &[Effect], cut: Cut,
) -> Result<()> {
    let id = entity_id(&row.key()).as_value();
    expected.insert("_id".to_owned(), id.clone());
    expected.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    let table = table.table_ref();
    let mut puts = effects.iter().filter(|effect| matches!(effect, Effect::Put { table: target, cells, .. }
        if *target == table && cells.get("_id") == Some(&id)));
    match (puts.next(), puts.next()) {
        (Some(Effect::Put { valid, cells, .. }), None)
            if record_step::spans(valid.lower().0, valid.upper().0, cut.system_time.0, Timestamp::MAX.0) && *cells == expected => Ok(()),
        _ => Err(invalid_record()),
    }
}

/// What a record keeps of its request binds the slot and the digest.
fn check_typed_identity(tx: &ResolvedTransact, request: &Recorded, head: Cut) -> Result<()> {
    let submission = request.submission().ok_or_else(invalid_record)?;
    if super::receipt_admission::check_seat(head, &submission.principal, &submission.submit, &request.key).is_err()
        || !same_slot(request.key.as_bytes(), None, tx.receipt.key.as_bytes(), tx.receipt_namespace)
        || crate::adapter::recorded_fingerprint(submission, request.custody_edep(), request.client_admission_digest())? != tx.fingerprint
    {
        return Err(invalid_record());
    }
    Ok(())
}
