//! `TransactState`: decisions over a [`HeadState`] and a prefetched [`ReadSet`]
//! (`dev/doc/bounded-writer-cutover.md` §2.7).

use rtdb_value::coord::HOME_OWNER;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{CatalogEvent, OwedNotice, Taint};
use rtdb_fold_persisted::live::StagedWrite;
use rtdb_fold_persisted::sections::TextEraseCorrections;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::TimedCut as Cut, ordered::StructFields, value::Value};

use crate::{record_effect::Effect, typed::derive::RowHistories};

use super::held::{Held, Records};
use super::judged::Judged;
use super::db_writer::{
    DbHead, HeadState, ReceiptKeys, ReceiptRow, Reads, RecordBody, RecordEndedLabels, RecordRowAddresses, RecordTextWrites, Staged,
    Version, head_cut, point, stage, whole_table,
};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch, read_admission};
use super::*;

/// The bytes the reads one applied record derives its index entries from may hold: the histories of the rows it writes
/// in typed tables, and the definition registry.
const INDEX_READ_BYTES: u64 = 64 << 20;

/// The outcome of one resolve round.
pub enum Resolved {
    /// Reply now: a replayed receipt, a validation or a missed session resolution. Nothing is written.
    Answered(Receipt),
    /// Non-terminal refusal when `witnessed_lo < not_before`: writes nothing and receipts nothing.
    NotYet { retry_after: std::time::Duration },
    /// Append the record, whose staged rows join the live index once it publishes.
    Decided(PreparedAppend),
    /// The decision reads keys the read set lacks: prefetch them into the same admission and resolve again.
    NeedReads(BTreeSet<ReadKey>),
}

/// One decision ready to append: its record with the rows staged from it, which no caller can take apart and rejoin.
pub struct PreparedAppend {
    judged: Judged<TransactionRecord, Arc<StagedWrite>>,
    /// The metadata once the record publishes.
    meta: Arc<DbHead>,
    /// The owner sections of the record's metadata, as its staged write built them.
    sections: super::MetadataSections,
}

/// A resolver-certified batch (ordinary single-table put/delete or standard typed adapter submit) and its ledger entry.
/// No decision or catalog lookup is needed to apply the captured census events to a later compatible head.
pub struct RebindableAppend {
    prepared: PreparedAppend,
    footprint: rtdb_fold_persisted::persisted::ReadFootprint,
    /// Data tables whose L0 backlog weighs on admission (`WriteView::admit_prepared`).
    tables: Vec<TableRef>,
    kind: RebindableKind,
    snapshot_cut: Cut,
    original_request: Box<GuardedWrite>,
    canonical_len: usize,
    _payload: Arc<rtdb_budget::memory::MemoryReservation>,
}

struct MeasuredCensusRow {
    iid: rtdb_value::id::Iid,
    ordinal: u64,
    valid_time: Interval,
    kind: MeasuredCensusKind,
}

enum MeasuredCensusKind {
    Put {
        bucket: usize,
        counter_slots: Vec<u8>,
        counter: i64,
        size: rtdb_fold_persisted::census::RowSize,
    },
    ChangesPut {
        key: Vec<u8>,
        pos_offset: usize,
        counter_value: Option<i64>,
        size: rtdb_fold_persisted::census::RowSize,
    },
    Delete,
}

fn measure_census_event(
    table: &TableRef,
    definition: Option<&BranchTable>,
    register: &rtdb_format::census::CensusRegister,
    event: rtdb_format::event::StoredEvent,
    changes_pos_offset: Option<usize>,
) -> Result<Option<MeasuredCensusRow>> {
    let Some(pos) = event.position else { return Ok(None) };
    let iid = event.iid;
    let valid_time = event.valid_time;
    let kind = match event.operation {
        rtdb_format::event::StoredOperation::Put(cells) => {
            if let Some(pos_offset) = changes_pos_offset {
                let counter_value = match cells.get(rtdb_format::census::COUNTER_FIELD) {
                    Some(Value::I64(value)) => Some(*value),
                    _ => None,
                };
                let (key, size) = rtdb_fold_persisted::census::measure(table, definition, cells)?;
                MeasuredCensusKind::ChangesPut { key, pos_offset, counter_value, size }
            } else {
                let counter_slots: Vec<u8> = match cells.get("_id") {
                    Some(Value::Binary(key) | Value::FixedSizeBinary(key)) => {
                        register.counters().iter().enumerate()
                            .filter(|(_, counter)| counter.table == *table && counter.key == *key)
                            .map(|(index, _)| index as u8)
                            .collect()
                    }
                    _ => Vec::new(),
                };
                let counter = match cells.get(rtdb_format::census::COUNTER_FIELD) {
                    Some(Value::I64(value)) if !counter_slots.is_empty() => *value,
                    _ => 0,
                };
                let (key, size) = rtdb_fold_persisted::census::measure(table, definition, cells)?;
                let bucket = register.bucket(table, &key);
                MeasuredCensusKind::Put { bucket, counter_slots, counter, size }
            }
        }
        rtdb_format::event::StoredOperation::Delete(_) | rtdb_format::event::StoredOperation::Redacted => {
            MeasuredCensusKind::Delete
        }
        rtdb_format::event::StoredOperation::Erase => return Ok(None),
    };
    Ok(Some(MeasuredCensusRow { iid, ordinal: pos.ordinal, valid_time, kind }))
}

enum RebindableKind {
    Plain {
        table: TableRef,
        table_id: rtdb_value::id::Iid,
        rows: Vec<MeasuredCensusRow>,
    },
    Adapter(Box<AdapterRebindable>),
}

enum AdapterTableRebind {
    Data,
    Index,
    Changes { pos_offsets: Vec<usize> },
}

struct AdapterTableMeta {
    table: TableRef,
    table_id: rtdb_value::id::Iid,
    rebind: AdapterTableRebind,
    rows: Vec<MeasuredCensusRow>,
}

struct SplitSubmitFrame {
    /// Pre-encoded field 1 (`database_id`), immutable across order rebinding.
    field1: Vec<u8>,
    /// Pre-encoded fields 7..=20 (principal, retry_key, fingerprint, outcome, fences, metadata_digest), immutable across order rebinding.
    middle: Vec<u8>,
}

impl SplitSubmitFrame {
    fn from_proto(mut frame: crate::family::proto::SubmitFrame) -> Self {
        use prost::Message as _;
        let head = crate::family::proto::SubmitFrame {
            database_id: frame.database_id.take(),
            ..Default::default()
        };
        let field1 = head.encode_to_vec();
        crate::model::OrderFields::take(&mut frame);
        let middle = frame.encode_to_vec();
        Self { field1, middle }
    }

    fn encode_rebound(&self, order: crate::model::FrameOrder) -> Vec<u8> {
        use prost::Message as _;
        let fields = order.fields();
        let mut order_head = crate::family::proto::SubmitFrame::default();
        let mut order_tail = crate::family::proto::SubmitFrame::default();
        fields.write_head(&mut order_head);
        fields.write_tail(&mut order_tail);
        let mut out = Vec::with_capacity(
            self.field1.len() + order_head.encoded_len() + self.middle.len() + order_tail.encoded_len(),
        );
        out.extend_from_slice(&self.field1);
        order_head.encode(&mut out).expect("in-memory Vec encode never fails");
        out.extend_from_slice(&self.middle);
        order_tail.encode(&mut out).expect("in-memory Vec encode never fails");
        out
    }
}

struct AdapterRebindable {
    split_frame: SplitSubmitFrame,
    tables: Vec<AdapterTableMeta>,
    /// Indices into `tx.effects` for `$places` / `$units` puts whose `valid` is `[cut.system_time, MAX)`.
    index_effect_indices: Vec<usize>,
    /// `(effect_index, pos_offset)` into `tx.effects` for `$changes` puts whose `_id` carries `position` at `pos_offset`.
    changes_effect_offsets: Vec<(usize, usize)>,
    sliced_sections: BTreeSet<rtdb_index::section::SectionKey>,
    keyed_row_addresses: Option<Vec<rtdb_fold_persisted::sections::KeyedRowAddress>>,
    unchanged_bases: Vec<u64>,
    before_bound: Option<Timestamp>,
    lineage_keys: rtdb_keys::lineage::LineageKeys,
}

fn is_plain_adapter_submission(adapter: &AdapterSubmission) -> bool {
    adapter.span.is_none()
        && adapter.custody_edep.is_none()
        && adapter.generation_lease.is_none()
        && adapter.fences.claims.is_empty()
        && adapter.fences.expected_incarnation.is_none()
        && adapter.fence_gate.is_none()
        && adapter.fence_admission.is_none()
        && adapter.fence_read_count.is_none()
        && adapter.fence_actor.is_none()
        && adapter.work.is_none()
        && adapter.publication_manifest.is_none()
        && adapter.publication_intent.is_none()
        && adapter.publication_settlement.is_none()
        && adapter.publication_live_until.is_none()
        && adapter.staged_unchanged.is_empty()
        && adapter.staged_absent.is_empty()
        && adapter.witnesses.is_empty()
        && adapter.answers.is_empty()
        && adapter.turn.attempt.is_none()
        && adapter.unique_claims.is_none()
        && !adapter.closed_ancestors
        && adapter.binding_retirement.is_none()
        && adapter.binding_adoption.as_ref().is_none_or(|adoption| {
            adoption.frontiers.is_empty()
                && adoption.births.is_empty()
                && adoption.probes.is_empty()
                && adoption.unavailable_births.is_empty()
        })
        && adapter.hold_family.is_none()
}

fn same_value_bits(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::F32(a), Value::F32(b)) => a.to_bits() == b.to_bits(),
        (Value::F64(a), Value::F64(b)) => a.to_bits() == b.to_bits(),
        (Value::Struct(a), Value::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((ka, va), (kb, vb))| ka == kb && same_value_bits(va, vb))
        }
        (Value::Set(a), Value::Set(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(va, vb)| same_value_bits(va, vb))
        }
        (
            Value::Map { entries: a, sorted: sa },
            Value::Map { entries: b, sorted: sb },
        ) => {
            sa == sb
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((ka, va), (kb, vb))| same_value_bits(ka, kb) && same_value_bits(va, vb))
        }
        // Fall back to canonical_request() for list values to avoid float-encoding subtleties in Arrow buffers.
        (Value::List(_) | Value::FixedSizeList(_), _) | (_, Value::List(_) | Value::FixedSizeList(_)) => false,
        _ => left == right,
    }
}

fn same_guard(left: &Guard, right: &Guard) -> bool {
    match (left, right) {
        (Guard::Unchanged(a), Guard::Unchanged(b)) => a == b,
        (
            Guard::Version { table: t1, id: i1, valid_at: v1, expect: e1 },
            Guard::Version { table: t2, id: i2, valid_at: v2, expect: e2 },
        ) => t1 == t2 && i1 == i2 && v1 == v2 && e1 == e2,
        _ => false,
    }
}

fn same_row(left: &Row, right: &Row) -> bool {
    left.id == right.id
        && left.valid == right.valid
        && left.cells.len() == right.cells.len()
        && left.cells.iter().zip(right.cells.iter()).all(|((ka, ca), (kb, cb))| {
            ka == kb && match (ca, cb) {
                (Cell::Value(a), Cell::Value(b)) => same_value_bits(a, b),
                (Cell::TxTime, Cell::TxTime) | (Cell::TxBasis, Cell::TxBasis) => true,
                _ => false,
            }
        })
}

fn same_rebindable_request(left: &GuardedWrite, right: &GuardedWrite) -> bool {
    if left.key != right.key
        || left.require != right.require
        || left.window != right.window
        || left.anchor != right.anchor
        || left.request_digest != right.request_digest
        || left.write_admission != right.write_admission
        || left.client_admission_digest() != right.client_admission_digest()
        || !left.otherwise.is_empty() || !right.otherwise.is_empty()
        || !left.then.catalog.is_empty() || !right.then.catalog.is_empty()
        || left.guards.len() != right.guards.len()
        || left.requires.len() != right.requires.len()
        || !left.guards.iter().zip(&right.guards).all(|(a, b)| same_guard(a, b))
        || !left.requires.iter().zip(&right.requires).all(|(a, b)| same_guard(a, b))
    {
        return false;
    }
    match (&left.adapter, &right.adapter) {
        (Some(a), Some(b)) => {
            left.then.rows.is_empty()
                && right.then.rows.is_empty()
                && is_plain_adapter_submission(a)
                && is_plain_adapter_submission(b)
                && a.principal == b.principal
                && a.visibility == b.visibility
                && a.submit == b.submit
        }
        (None, None) => match (left.then.rows.as_slice(), right.then.rows.as_slice()) {
            (
                [RowEffect::Put { table: t1, rows: r1, if_absent: false }],
                [RowEffect::Put { table: t2, rows: r2, if_absent: false }],
            ) => t1 == t2 && r1.len() == r2.len() && r1.iter().zip(r2).all(|(a, b)| same_row(a, b)),
            (
                [RowEffect::Delete { table: t1, ids: i1, valid: v1 }],
                [RowEffect::Delete { table: t2, ids: i2, valid: v2 }],
            ) => t1 == t2 && v1 == v2 && i1 == i2,
            _ => false,
        },
        _ => false,
    }
}

impl PreparedAppend {
    pub fn into_rebindable(
        self, request: &GuardedWrite, head: &HeadState, reads: &ReadSet,
    ) -> Result<Option<RebindableAppend>> {
        if request.adapter.is_some() {
            return self.into_rebindable_adapter(request, head, reads);
        }
        let write = self.write();
        let TransactionRecord::Tx(tx) = self.record();
        let Some(table) = tx.order_independent_row(request) else { return Ok(None) };
        let definition = head.meta.table(table);
        if self.sections != MetadataSections::default() || !write.can_rebind_order(table)
            || write.registers_tables(head.snapshot().table_catalog()) || head.meta.placed()
            || !head.snapshot().placement(table).is_home()
            || definition.is_some_and(|def| def.dropped || def.ttl_micros.is_some() || def.visibility.is_some()
                || !def.indexes.is_empty() || !def.side_indexes.is_empty() || !def.staged_side_indexes.is_empty()
                || !def.constraints.is_empty() || !def.grouped_constraints.is_empty())
        {
            return Ok(None);
        }
        let Some(batch) = write.tables()[table].batch() else { return Ok(None) };
        if batch.is_empty() || batch.len() != tx.effects.len() { return Ok(None); }
        if !batch.put_types().is_empty() {
            let existing = head.snapshot().column_types_for(table, batch.put_types().keys().cloned());
            if batch.put_types().iter().any(|(name, ty)| existing.get(name).is_none_or(|old| old != ty && old.join(ty) != *old)) {
                return Ok(None);
            }
        }
        let Some(canonical_len) = tx.requested_bytes() else { return Ok(None) };
        let mut bytes = canonical_len.saturating_add(tx.receipt.key.as_bytes().len());
        for effect in &tx.effects {
            if let Effect::Put { cells, .. } = effect {
                bytes = bytes.saturating_add(Value::document_retained_bytes(cells)?.saturating_mul(2));
            }
        }
        let Some(payload) = batch.arrow_reservation().budget().try_reserve(bytes) else { return Ok(None) };
        let register = head.meta.census_fold().aggregate().register();
        let mut rows = Vec::with_capacity(batch.len());
        for row in 0..batch.len() {
            let event = batch.view().read_event(row)?;
            let Some(measured) = measure_census_event(table, definition, register, event, None)? else {
                return Ok(None);
            };
            rows.push(measured);
        }
        let footprint = rtdb_fold_persisted::persisted::ReadFootprint::of(self.position(), write)?;
        let table_id = rtdb_fold_persisted::census::table_id(head.snapshot().lineage_keys(), table);
        Ok(Some(RebindableAppend {
            prepared: self,
            footprint,
            tables: vec![table.clone()],
            kind: RebindableKind::Plain {
                table: table.clone(),
                table_id,
                rows,
            },
            snapshot_cut: head.cut(),
            original_request: Box::new(request.clone()),
            canonical_len,
            _payload: payload,
        }))
    }

    fn into_rebindable_adapter(
        self, request: &GuardedWrite, head: &HeadState, reads: &ReadSet,
    ) -> Result<Option<RebindableAppend>> {
        use rtdb_typed::{
            judge::BatchOutcome,
            model::{IndexKind, TableName, ValidTime as TypedValidTime},
            seek::Index as TypedIndex,
            submit::{Condition, DeleteValidTime, Guard as TypedGuard, HistoryWindow, Mutation, Term, Write as TypedWrite},
        };

        let write = self.write();
        let TransactionRecord::Tx(tx) = self.record();
        let Some(adapter) = &request.adapter else { return Ok(None) };
        let submit = &adapter.submit;
        let receipt = &tx.receipt;

        let mut other_sections = self.sections.clone();
        other_sections.row_addresses = None;
        if head.meta.placed()
            || !is_plain_adapter_submission(adapter)
            || request.anchor != Place::Home
            || request.window != Window::default()
            || !request.require.is_empty()
            || !request.guards.is_empty()
            || !request.requires.is_empty()
            || !request.then.is_empty()
            || !request.otherwise.is_empty()
            || !matches!(receipt.outcome, Outcome::Then)
            || receipt.replayed
            || receipt.erasure.is_some()
            || !matches!(receipt.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. }))
            || receipt.reservation_guard.is_some()
            || receipt.extension.is_some()
            || !receipt.cancelled_deadlines.is_empty()
            || !tx.metadata.is_empty()
            || !tx.dated_units.is_empty()
            || tx.reaction_retirements.is_some()
            || tx.receipt_namespace.is_some()
            || tx.kept_owner.is_some()
            || other_sections != MetadataSections::default()
            || write.registers_tables(head.snapshot().table_catalog())
            || write.renews_tables()
            || !write.index_changes().is_empty()
            || !write.automatic_expiries().is_empty()
        {
            return Ok(None);
        }

        let before_bound = match submit.within {
            None => None,
            Some(HistoryWindow::Before(before)) => Some(before),
            Some(HistoryWindow::NotBefore(_) | HistoryWindow::Between { .. }) => return Ok(None),
        };
        if submit.fence_lineage.is_some()
            || submit.erases()
            || submit.has_reaction_edits()
            || submit.has_issued_fence_writes()
            || submit.has_fence_writes()
            || submit.sets_global()
            || submit.names_sweep().is_some()
            || submit.names_bound_reclaim().is_some()
            || submit.names_bound_seed().is_some()
            || submit.names_index_expiry().is_some()
        {
            return Ok(None);
        }

        // Validate every guard, condition, and mutation across both arms: no wall-clock/position-dependent logic.
        let mut referenced_tables: BTreeSet<TableName> = BTreeSet::new();
        let mut unchanged_bases: Vec<u64> = Vec::new();
        let check_guard = |guard: &TypedGuard, tables: &mut BTreeSet<TableName>, bases: &mut Vec<u64>| -> bool {
            match guard {
                TypedGuard::Absent { predicate } if !predicate.has_membership() => {
                    tables.insert(predicate.table.clone());
                    true
                }
                TypedGuard::Unchanged { predicate, since } if !predicate.has_membership() => {
                    tables.insert(predicate.table.clone());
                    bases.push(*since);
                    true
                }
                _ => false,
            }
        };
        for guard in &submit.guards {
            if !check_guard(guard, &mut referenced_tables, &mut unchanged_bases) { return Ok(None); }
        }
        if let Some(alt) = &submit.alternative {
            match &alt.condition {
                Condition::Guards(group) => {
                    for guard in group.guards() {
                        if !check_guard(guard, &mut referenced_tables, &mut unchanged_bases) { return Ok(None); }
                    }
                }
                Condition::Adds(group) => {
                    for add in group.adds() {
                        if add.expires.is_some() || !add.bound_debits.is_empty()
                            || rtdb_typed::bound::is_bound_table(&add.table)
                        {
                            return Ok(None);
                        }
                        referenced_tables.insert(add.table.clone());
                    }
                }
                Condition::RequireUnique(_)
                | Condition::RequireUniqueAll(_)
                | Condition::AdmittedBoundFit(_)
                | Condition::ScopedUnique(_) => return Ok(None),
            }
        }
        for op in submit.all_ops() {
            match op {
                Mutation::Put { table, row } => {
                    if rtdb_typed::bound::is_bound_table(table)
                        || row.valid_from.is_some()
                        || row.valid_to.is_some()
                        || row.expires.is_some()
                        || !row.bound_debits.is_empty()
                        || row.columns.values().any(|term| !matches!(term, Term::Value(_)))
                    {
                        return Ok(None);
                    }
                    referenced_tables.insert(table.clone());
                }
                Mutation::Delete { table, units, .. } => {
                    if rtdb_typed::bound::is_bound_table(table) || !units.is_empty() { return Ok(None); }
                    referenced_tables.insert(table.clone());
                }
                Mutation::Add(add) => {
                    if rtdb_typed::bound::is_bound_table(&add.table)
                        || add.expires.is_some()
                        || !add.bound_debits.is_empty()
                        || !add.bindings.is_empty()
                    {
                        return Ok(None);
                    }
                    referenced_tables.insert(add.table.clone());
                }
                Mutation::Observe(guard) => {
                    if !check_guard(guard, &mut referenced_tables, &mut unchanged_bases) { return Ok(None); }
                }
                _ => return Ok(None),
            }
        }
        if referenced_tables.is_empty() { return Ok(None); }

        // Decode SubmitFrame once for both semantic verification and fast order patching.
        let Some(frame_bytes) = tx.adapter_frame.as_deref() else { return Ok(None) };
        let frame = crate::adapter::SubmitFrame::decode(frame_bytes)?;
        let BatchOutcome::Writes {
            writes: frame_writes, bindings, row_deadlines, cancelled, erasures, fit_denials, ..
        } = frame.outcome()
        else {
            return Ok(None);
        };
        if frame_writes.is_empty()
            || !bindings.is_empty()
            || !row_deadlines.is_empty()
            || !cancelled.is_empty()
            || !erasures.is_empty()
            || !fit_denials.is_empty()
        {
            return Ok(None);
        }
        for fw in frame_writes {
            match fw {
                TypedWrite::Put { table, row } => {
                    if row.valid != TypedValidTime::ALWAYS || row.expires.is_some()
                        || !referenced_tables.contains(table)
                    {
                        return Ok(None);
                    }
                }
                TypedWrite::Delete { table, valid: DeleteValidTime::All, .. } => {
                    if !referenced_tables.contains(table) { return Ok(None); }
                }
                _ => return Ok(None),
            }
        }
        let Ok(proto_frame) = crate::family::proto::SubmitFrame::decode(frame_bytes) else {
            return Ok(None);
        };
        let split_frame = SplitSubmitFrame::from_proto(proto_frame);

        // Read typed definitions from the prefetched ReadSet and verify every referenced table is non-temporal,
        // non-expiring, unplaced, has no staged/text/vector/spatial/_written indexes, and no SQL constraints.
        let view_reads = Reads::new(reads, head, &rtdb_format::log_record::AlignedRecordFacts);
        let view = View { head, cut: head.cut(), reads: &view_reads };
        let Ok(definitions) = super::adapter_resolve::definitions_arc(&view) else { return Ok(None) };
        let old_pos = receipt.basis.position();
        let old_time = receipt.system_time;
        let old_tx_id = write.tx_key().tx_id;
        let mut allowed_sections: BTreeSet<rtdb_index::section::SectionKey> = BTreeSet::new();
        let mut sliced_sections: BTreeSet<rtdb_index::section::SectionKey> = BTreeSet::new();
        let mut data_table_refs: BTreeSet<TableRef> = BTreeSet::new();
        let mut index_table_refs: BTreeSet<TableRef> = BTreeSet::new();
        let mut changes_table_refs: BTreeSet<TableRef> = BTreeSet::new();
        for name in &referenced_tables {
            let Some(defined) = definitions.get(name) else { return Ok(None) };
            let def = &defined.def;
            if def.valid_time() || def.expires || def.place_by.is_some() || !defined.staged.is_empty() || def.reads_written() {
                return Ok(None);
            }
            for index in &def.indexes {
                match &index.kind {
                    IndexKind::Ordered { .. } => {}
                    IndexKind::Total { bound: None, .. } => {}
                    _ => return Ok(None),
                }
            }
            let table_ref = name.table_ref();
            if head.meta.table(&table_ref).is_some_and(|meta_def| {
                meta_def.dropped
                    || meta_def.ttl_micros.is_some()
                    || !meta_def.indexes.is_empty()
                    || !meta_def.side_indexes.is_empty()
                    || !meta_def.staged_side_indexes.is_empty()
                    || !meta_def.constraints.is_empty()
                    || !meta_def.grouped_constraints.is_empty()
            }) {
                return Ok(None);
            }
            let generation = head.meta.table(&table_ref).map_or(0, |meta_def| meta_def.generation);
            allowed_sections.insert(rtdb_index::occupancy::key(table_ref.clone()));
            for target in rtdb_typed::index_projection::index_targets(defined, generation, old_time.0) {
                if rtdb_index::derive::carries_valid_slices(&target.projection) {
                    sliced_sections.insert(target.key.clone());
                }
                allowed_sections.insert(target.key);
            }
            data_table_refs.insert(table_ref);
            index_table_refs.insert(TypedIndex::Places.of(name));
            index_table_refs.insert(TypedIndex::Units.of(name));
            changes_table_refs.insert(TypedIndex::Changes.of(name));
        }

        // Verify derived IndexDelta contains only known sections and consistent (old_pos, old_time) stamps.
        for (section_key, entries) in write.index() {
            if !allowed_sections.contains(section_key) { return Ok(None); }
            let sliced = sliced_sections.contains(section_key);
            for entry in entries {
                if entry.at != old_pos || entry.time != old_time.0 { return Ok(None); }
                if entry.version.version == old_pos {
                    if entry.version.system_from != old_time.0 { return Ok(None); }
                    if sliced {
                        let Some(ver_start) = entry.key.len().checked_sub(rtdb_index::projection::VersionId::ENCODED + 16)
                            else { return Ok(None) };
                        let mut ver_bytes = Vec::with_capacity(rtdb_index::projection::VersionId::ENCODED);
                        entry.version.encode(&mut ver_bytes);
                        if &entry.key[ver_start..ver_start + rtdb_index::projection::VersionId::ENCODED] != ver_bytes.as_slice() {
                            return Ok(None);
                        }
                    }
                }
            }
        }

        // Classify every non-receipt table in write.tables(), validate placement/types/headers, and capture census events.
        let receipts = receipts_table();
        let Some(ledger) = write.tables().get(&receipts) else { return Ok(None) };
        let Some(ledger_batch) = ledger.batch() else { return Ok(None) };
        if !ledger.placement().is_home() || !ledger.declared_columns().is_empty()
            || ledger_batch.len() != 1 || ledger_batch.view().has_origin_column()
        {
            return Ok(None);
        }
        let lineage_keys = head.snapshot().lineage_keys().clone();
        // The frame, staged events and log effects must cover the same change postings.
        // Leave repeated addresses to normal resolution instead of merging their ordinals.
        let mut staged_changes = BTreeMap::new();
        for write in frame_writes {
            let (table, key) = match write {
                TypedWrite::Put { table, row } => (table, row.key()),
                TypedWrite::Delete { table, key, .. } => (table, key.clone()),
                _ => return Ok(None),
            };
            let Some((place, id)) = rtdb_value::place::split_key(&key) else { return Ok(None); };
            let posting = rtdb_typed::seek::changes_key(place, old_pos, id);
            let offset = posting.len() - id.len() - 8;
            if staged_changes.insert((TypedIndex::Changes.of(table), posting), (key, offset)).is_some() {
                return Ok(None);
            }
        }
        let mut effect_changes = staged_changes.clone();
        let take_change = |pending: &mut BTreeMap<(TableRef, Vec<u8>), (Vec<u8>, usize)>,
                           table: &TableRef, cells: &StructFields<Value>| {
            let Value::Binary(id) = cells.get("_id")? else { return None; };
            let (key, offset) = pending.remove(&(table.clone(), id.clone()))?;
            (cells.get(rtdb_typed::seek::ROW_CELL) == Some(&Value::Binary(key))).then_some(offset)
        };
        let mut table_metas = Vec::with_capacity(write.tables().len().saturating_sub(1));
        let mut total_non_receipt_rows = 0usize;
        let mut budget_source = None;
        for (table, table_write) in write.tables() {
            if *table == receipts { continue; }
            if !head.snapshot().placement(table).is_home()
                || !table_write.placement().is_home()
                || !table_write.declared_columns().is_empty()
            {
                return Ok(None);
            }
            let Some(batch) = table_write.batch() else { return Ok(None) };
            if batch.is_empty() || batch.view().has_origin_column() { return Ok(None); }
            if !batch.put_types().is_empty() {
                let existing = head.snapshot().column_types_for(table, batch.put_types().keys().cloned());
                if batch.put_types().iter().any(|(name, ty)| existing.get(name).is_none_or(|old| old != ty && old.join(ty) != *old)) {
                    return Ok(None);
                }
            }
            let headers = batch.headers();
            if headers.iter().any(|h| h.position.is_none_or(|p| p.transaction != old_tx_id)) {
                return Ok(None);
            }
            let mut events = Vec::with_capacity(batch.len());
            for row in 0..batch.len() {
                events.push(batch.view().read_event(row)?);
            }
            let rebind = if data_table_refs.contains(table) {
                if headers.iter().any(|h| (h.op != rtdb_value::time::EventOp::Put && h.op != rtdb_value::time::EventOp::Delete)
                    || h.valid_time != Interval::ALL)
                {
                    return Ok(None);
                }
                AdapterTableRebind::Data
            } else if index_table_refs.contains(table) {
                if headers.iter().any(|h| h.op != rtdb_value::time::EventOp::Put) { return Ok(None); }
                AdapterTableRebind::Index
            } else if changes_table_refs.contains(table) {
                if headers.iter().any(|h| h.op != rtdb_value::time::EventOp::Put) { return Ok(None); }
                let mut pos_offsets = Vec::with_capacity(events.len());
                for event in &events {
                    let rtdb_format::event::StoredOperation::Put(cells) = &event.operation else { return Ok(None) };
                    let Some(offset) = take_change(&mut staged_changes, table, cells) else { return Ok(None); };
                    pos_offsets.push(offset);
                }
                AdapterTableRebind::Changes { pos_offsets }
            } else {
                return Ok(None);
            };
            if budget_source.is_none() {
                budget_source = Some(Arc::clone(batch.arrow_reservation().budget()));
            }
            total_non_receipt_rows += batch.len();
            let register = head.meta.census_fold().aggregate().register();
            let definition = head.meta.table(table);
            let mut rows = Vec::with_capacity(events.len());
            match &rebind {
                AdapterTableRebind::Changes { pos_offsets } => {
                    for (event, &pos_offset) in events.into_iter().zip(pos_offsets) {
                        let Some(measured) = measure_census_event(table, definition, register, event, Some(pos_offset))? else {
                            return Ok(None);
                        };
                        rows.push(measured);
                    }
                }
                AdapterTableRebind::Data | AdapterTableRebind::Index => {
                    for event in events {
                        let Some(measured) = measure_census_event(table, definition, register, event, None)? else {
                            return Ok(None);
                        };
                        rows.push(measured);
                    }
                }
            }
            let table_id = rtdb_fold_persisted::census::table_id(&lineage_keys, table);
            table_metas.push(AdapterTableMeta {
                table: table.clone(),
                table_id,
                rebind,
                rows,
            });
        }
        let Some(budget) = budget_source else { return Ok(None) };

        // Classify tx.effects for fast order rebinding.
        let mut index_effect_indices = Vec::new();
        let mut changes_effect_offsets = Vec::new();
        for (idx, effect) in tx.effects.iter().enumerate() {
            match effect {
                Effect::Put { table, valid, cells } if data_table_refs.contains(table) => {
                    if *valid != Interval::ALL || !cells.contains_key(SystemColumn::WrittenBasis.name()) {
                        return Ok(None);
                    }
                }
                Effect::Delete { table, valid, .. } if data_table_refs.contains(table) => {
                    if *valid != Interval::ALL { return Ok(None); }
                }
                Effect::Put { table, cells, .. } if index_table_refs.contains(table) => {
                    if !cells.contains_key(SystemColumn::WrittenBasis.name()) { return Ok(None); }
                    index_effect_indices.push(idx);
                }
                Effect::Put { table, cells, .. } if changes_table_refs.contains(table) => {
                    if !cells.contains_key(SystemColumn::WrittenBasis.name()) { return Ok(None); }
                    let Some(offset) = take_change(&mut effect_changes, table, cells) else { return Ok(None); };
                    changes_effect_offsets.push((idx, offset));
                }
                _ => return Ok(None),
            }
        }

        if !staged_changes.is_empty() || !effect_changes.is_empty() { return Ok(None); }

        // Capture RowAddresses keyed rows if RowAddresses schema was admitted.
        let keyed_row_addresses = match &self.sections.row_addresses {
            Some(addresses) => {
                if addresses.local_slots().map(|slots| slots.len()) != Some(total_non_receipt_rows) {
                    return Ok(None);
                }
                Some(addresses.keyed_rows().map(|(_, row)| row.clone()).collect())
            }
            None => None,
        };

        let Some(canonical_len) = tx.requested_bytes() else { return Ok(None) };
        let mut bytes = canonical_len.saturating_add(tx.receipt.key.as_bytes().len()).saturating_add(frame_bytes.len().saturating_mul(2));
        for effect in &tx.effects {
            if let Effect::Put { cells, .. } = effect {
                bytes = bytes.saturating_add(Value::document_retained_bytes(cells)?.saturating_mul(2));
            }
        }
        let Some(payload) = budget.try_reserve(bytes) else { return Ok(None) };
        let footprint = rtdb_fold_persisted::persisted::ReadFootprint::of(self.position(), write)?;
        let data_tables = request.tables().into_iter().collect();
        Ok(Some(RebindableAppend {
            prepared: self,
            footprint,
            tables: data_tables,
            kind: RebindableKind::Adapter(Box::new(AdapterRebindable {
                split_frame,
                tables: table_metas,
                index_effect_indices,
                changes_effect_offsets,
                sliced_sections,
                keyed_row_addresses,
                unchanged_bases,
                before_bound,
                lineage_keys,
            })),
            snapshot_cut: head.cut(),
            original_request: Box::new(request.clone()),
            canonical_len,
            _payload: payload,
        }))
    }
}

impl RebindableAppend {
    pub fn write(&self) -> &StagedWrite { self.prepared.write() }

    pub fn footprint(&self) -> &rtdb_fold_persisted::persisted::ReadFootprint { &self.footprint }

    pub fn tables(&self) -> &[TableRef] { &self.tables }

    pub fn is_parallel_adapter_eligible(&self) -> bool {
        matches!(&self.kind, RebindableKind::Adapter(adapter) if adapter.unchanged_bases.is_empty())
    }

    pub fn catalog_matches(&self, meta: &DbHead) -> bool {
        meta.changed_catalog() == self.prepared.meta.changed_catalog()
            && meta.admitted_schemas() == self.prepared.meta.admitted_schemas()
            && meta.generation_floors() == self.prepared.meta.generation_floors()
            && meta.last_restore_marker() == self.prepared.meta.last_restore_marker()
            && meta.raised_floor() == self.prepared.meta.raised_floor()
            && meta.history_window() == self.prepared.meta.history_window()
            && meta.census_fold().aggregate().register() == self.prepared.meta.census_fold().aggregate().register()
    }

    pub fn matches_request(&self, request: &GuardedWrite) -> bool {
        same_rebindable_request(request, &self.original_request)
    }

    /// Exact admission bytes when `request` matches the pre-resolved request, avoiding a duplicate protobuf encode.
    pub fn admission_bytes(&self, request: &GuardedWrite) -> Option<u64> {
        self.matches_request(request).then(|| {
            let bytes = self.canonical_len.saturating_add(request.client_admission_payload_bytes());
            u64::try_from(bytes).unwrap_or(u64::MAX)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn rebind_order(
        self, request: &GuardedWrite, request_matched: bool, reads: &ReadSet, frame: Frame, now: Timestamp,
        predecessor: Cut, meta: &DbHead, tx_basis: Option<rtdb_value::position::TransactionKey>,
        claims: &dyn ClaimVerifier, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<(PreparedAppend, rtdb_fold_persisted::persisted::ReadFootprint)>> {
        use crate::system_time::TimeReq;
        use rtdb_format::event::StoredOperation;
        use rtdb_value::claim::ClaimRegion;

        if !self.catalog_matches(meta) { return Ok(None); }
        let Self {
            prepared, mut footprint, kind, snapshot_cut, original_request, ..
        } = self;
        match kind {
            RebindableKind::Plain { table, table_id, rows } => {
                let TransactionRecord::Tx(tx) = prepared.record();
                if frame.position.0 <= predecessor.basis.position() || meta.placed() || frame.witnessed_lower != Some(now)
                    || tx.receipt.basis.database_id() != predecessor.basis.database_id()
                    || request.adapter.is_some() || request.write_admission != tx.write_admission
                    || request.key != tx.receipt.key || request.anchor != tx.anchor()
                    || request.admit_key(now, meta).is_err()
                {
                    return Ok(None);
                }
                if !request_matched && !same_rebindable_request(request, &original_request) {
                    let canonical = request.canonical_request()?;
                    if tx.recorded_form(request) != tx.request || request.retry_fingerprint(&canonical) != tx.fingerprint {
                        return Ok(None);
                    }
                }
                let Some(time) = frame.time else { return Ok(None) };
                if !matches!(time.request, TimeReq::Observed(_)) { return Ok(None); }
                let Some(census_moment) = frame.census_moment else { return Ok(None) };
                let cut = Cut {
                    basis: Basis::new(predecessor.basis.database_id(), frame.position.0),
                    system_time: time.assigned().map_err(crate::system_time::time_refusal)?,
                };
                if cut.system_time < snapshot_cut.system_time { return Ok(None); }
                // A rebound erase keeps its stamp only at the new frame's witness ceiling; otherwise it is decided afresh.
                if tx.effects.iter().any(Effect::records_erasure)
                    && crate::time_window::erase_stamp(cut.system_time, frame.witnessed_upper).is_err()
                {
                    return Ok(None);
                }
                if request.guards.iter().any(|guard| matches!(guard, Guard::Unchanged(_))) {
                    if reads.across().is_some() { return Ok(None); }
                    for guard in &request.guards {
                        let Guard::Unchanged(token) = guard else { continue };
                        let Ok(claim) = claims.verify(token) else { return Ok(None) };
                        if claim.basis.database_id() != predecessor.basis.database_id() { return Ok(None); }
                        let Some(regions) = claim.footprint.regions() else { return Ok(None) };
                        for region in regions {
                            let ClaimRegion::Row { table, iid } = region else { return Ok(None) };
                            if meta.defined_at(table).is_some_and(|at| !at.order(claim.basis).is_some_and(|order| order.is_le())) { return Ok(None); }
                            if !reads.contains(&ReadKey::Point { table: table.clone(), iid: *iid }) {
                                return Ok(None);
                            }
                            let generation = meta.table(table).map_or(0, |definition| definition.generation);
                            for event in reads.point(table, *iid)? {
                                if matches!(event.operation, StoredOperation::Erase) { break; }
                                if generation > 0
                                    && let StoredOperation::Put(cells) = &event.operation
                                {
                                    let written = cells.get(SystemColumn::WrittenBasis.name())
                                        .and_then(|value| match value {
                                            Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
                                            _ => None,
                                        });
                                    if !written.is_some_and(|basis| basis.position() >= generation) {
                                        continue;
                                    }
                                }
                                if decide::crosses_valid_boundary(snapshot_cut.system_time, cut.system_time, event.valid_time) {
                                    return Ok(None);
                                }
                                if let StoredOperation::Put(cells) = &event.operation
                                    && decide::crosses_expiry(snapshot_cut.system_time, cut.system_time, cells)?
                                {
                                    return Ok(None);
                                }
                            }
                        }
                    }
                }
                let resolve_valid = |requested: Option<ValidTime>| -> Option<Interval> {
                    let resolved = match requested {
                        None => Interval::new(cut.system_time, Timestamp::MAX),
                        Some(valid) => valid.resolve(cut.system_time),
                    }.ok()?;
                    (!resolved.is_empty()).then_some(resolved)
                };
                let resolved_valids = match request.then.rows.as_slice() {
                    [RowEffect::Put { rows: req_rows, .. }] if req_rows.len() == rows.len() => {
                        let mut valids = Vec::with_capacity(req_rows.len());
                        for row in req_rows {
                            let Some(valid) = resolve_valid(row.valid) else { return Ok(None) };
                            valids.push(valid);
                        }
                        valids
                    }
                    [RowEffect::Delete { ids, valid, .. }] if ids.len() == rows.len() => {
                        let Some(resolved) = resolve_valid(*valid) else { return Ok(None) };
                        vec![resolved; ids.len()]
                    }
                    _ => return Ok(None),
                };
                let any_valid_changed = resolved_valids.iter().zip(&rows)
                    .any(|(resolved, row)| *resolved != row.valid_time);
                let updated_valids = any_valid_changed.then_some(resolved_valids.as_slice());
                let PreparedAppend { judged, sections, .. } = prepared;
                let moved = judged.rebind(|mut record, write| {
                    let TransactionRecord::Tx(tx) = &mut record;
                    tx.rebind_order(cut, now, census_moment, updated_valids);
                    let receipt_encoded = StoredReceipt::new(tx, None).encode()?;
                    let is_put = match tx.effects.first() {
                        Some(Effect::Put { .. }) => true,
                        Some(Effect::Delete { .. }) => false,
                        _ => return Ok(None),
                    };
                    let basis_bytes = cut.basis.to_bytes();
                    let basis_opt = is_put.then_some(basis_bytes.as_slice());
                    let key = db_writer::tx_key(cut)?;
                    let write = Arc::unwrap_or_clone(write).rebind_order(
                        &table, key, tx_basis, updated_valids, &receipt_encoded, basis_opt, memory,
                    )?;
                    Ok::<_, Anomaly>(write.map(|write| (record, Arc::new(write), ())))
                })?;
                let Some((judged, ())) = moved else { return Ok(None) };
                let TransactionRecord::Tx(tx) = judged.record();
                let next_meta = meta.advance_at(cut, census_moment)?;
                let structural = crate::record_effect::structural_change(
                    &[],
                    &tx.effects,
                    &|table| next_meta.index().definition(table, cut.basis).and_then(|definition| definition.domain.as_ref()),
                );
                let mut next_meta = next_meta.with_structural_change(structural);
                let census = next_meta.census_fold_mut();
                for (ordinal, (row, valid_time)) in rows.into_iter().zip(resolved_valids).enumerate() {
                    let row_id = (table_id, row.iid);
                    match row.kind {
                        MeasuredCensusKind::Put { bucket, counter_slots, counter, size } => {
                            census.apply_measured_put(
                                row_id, bucket, &counter_slots, counter, size,
                                cut.system_time, valid_time, cut.basis.position(), ordinal as u64,
                            )?;
                        }
                        MeasuredCensusKind::Delete => {
                            census.apply_measured_delete(row_id, cut.system_time, valid_time)?;
                        }
                        MeasuredCensusKind::ChangesPut { .. } => return Ok(None),
                    }
                }
                footprint.rebind_position(cut.basis.position());
                Ok(Some((PreparedAppend { judged, meta: Arc::new(next_meta), sections }, footprint)))
            }
            RebindableKind::Adapter(adapter_state) => {
                let Some(payload) = Self::rebind_adapter_body(
                    prepared, footprint, *adapter_state, snapshot_cut, original_request,
                    request, request_matched, Some(reads), frame, now, predecessor, Some(meta), tx_basis, memory,
                )? else {
                    return Ok(None);
                };
                payload.finish_meta(meta).map(Some)
            }
        }
    }

    /// Runs the CPU-intensive, order-independent part of adapter order rebinding (frame re-encoding,
    /// receipt encoding, Arrow `RecordBatch` rebinding, `$changes` IID re-hashing, and census op
    /// pre-computation) without requiring `&DbHead` or `&GuardedWrite`, so a wave of disjoint
    /// pre-resolved writes whose request identity and key admission were already verified can
    /// rebind concurrently on Tokio's worker pool before sequentially folding census and `DbHead`.
    #[allow(clippy::too_many_arguments)]
    pub fn rebind_adapter_parallel(
        self,
        frame: Frame,
        now: Timestamp,
        predecessor: Cut,
        tx_basis: Option<rtdb_value::position::TransactionKey>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<ReboundAdapterPayload>> {
        let Self {
            prepared, footprint, kind, snapshot_cut, original_request, ..
        } = self;
        let RebindableKind::Adapter(adapter_state) = kind else {
            return Ok(None);
        };
        if !adapter_state.unchanged_bases.is_empty() {
            return Ok(None);
        }
        let req_clone = original_request;
        Self::rebind_adapter_body(
            prepared, footprint, *adapter_state, snapshot_cut, req_clone.clone(),
            &req_clone, true, None, frame, now, predecessor, None, tx_basis, memory,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn rebind_adapter_body(
        prepared: PreparedAppend,
        mut footprint: rtdb_fold_persisted::persisted::ReadFootprint,
        adapter_state: AdapterRebindable,
        snapshot_cut: Cut,
        original_request: Box<GuardedWrite>,
        request: &GuardedWrite,
        request_matched: bool,
        reads: Option<&ReadSet>,
        frame: Frame,
        now: Timestamp,
        predecessor: Cut,
        meta_for_checks: Option<&DbHead>,
        tx_basis: Option<rtdb_value::position::TransactionKey>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<ReboundAdapterPayload>> {
        let AdapterRebindable {
            split_frame,
            tables,
            index_effect_indices,
            changes_effect_offsets,
            sliced_sections,
            keyed_row_addresses,
            unchanged_bases,
            before_bound,
            lineage_keys,
        } = adapter_state;
        let TransactionRecord::Tx(tx) = prepared.record();
        let check_meta = meta_for_checks.unwrap_or(&prepared.meta);
        if check_meta.placed()
            || frame.witnessed_lower != Some(now)
            || tx.receipt.basis.database_id() != predecessor.basis.database_id()
            || request.adapter.is_none()
            || request.write_admission != tx.write_admission
            || request.key != tx.receipt.key
            || request.anchor != tx.anchor()
            || request.admit_key(now, check_meta).is_err()
            || (!request_matched && !same_rebindable_request(request, &original_request))
        {
            return Ok(None);
        }
        let Some(time) = frame.time else { return Ok(None) };
        let Some(census_moment) = frame.census_moment else { return Ok(None) };
        let Some(order) = time.rebound(
            predecessor, frame.position, now, snapshot_cut.system_time, before_bound,
        ).map_err(crate::system_time::time_refusal)? else { return Ok(None) };
        let cut = Cut {
            basis: Basis::new(predecessor.basis.database_id(), order.position.0),
            system_time: order.time,
        };
        // A rebound erase keeps its stamp only at the new frame's witness ceiling; otherwise it is decided afresh.
        if tx.effects.iter().any(Effect::records_erasure)
            && crate::time_window::erase_stamp(cut.system_time, frame.witnessed_upper).is_err()
        {
            return Ok(None);
        }
        // Check every Guard::Unchanged basis is still within the readable history window at the new predecessor.
        if !unchanged_bases.is_empty() {
            let Some(reads) = reads else { return Ok(None) };
            let window = i64::try_from(check_meta.readable_window().as_micros()).unwrap_or(i64::MAX);
            for &since in &unchanged_bases {
                if since > predecessor.basis.position() { return Ok(None); }
                let after = if since == 0 {
                    Timestamp::MIN
                } else if since == predecessor.basis.position() {
                    predecessor.system_time
                } else if since == snapshot_cut.basis.position() {
                    snapshot_cut.system_time
                } else {
                    let Some(batch_time) = reads.batch_time(since)? else { return Ok(None) };
                    batch_time
                };
                if rtdb_typed::judge::judge_step::retired_basis(since, after.0, predecessor.system_time.0, window) {
                    return Ok(None);
                }
            }
        }
        let from_commit = Interval::new(cut.system_time, Timestamp::MAX)?;
        let encoded_frame = split_frame.encode_rebound(order);

        let old_cut = tx.receipt.timed_cut();
        let basis_bytes = cut.basis.to_bytes();
        let key = db_writer::tx_key(cut)?;

        let mut data_tables = Vec::new();
        let mut index_tables = Vec::new();
        let mut changes_tables = Vec::new();
        for table_meta in &tables {
            match &table_meta.rebind {
                AdapterTableRebind::Data => data_tables.push(table_meta.table.clone()),
                AdapterTableRebind::Index => index_tables.push(table_meta.table.clone()),
                AdapterTableRebind::Changes { pos_offsets } => {
                    changes_tables.push((&table_meta.table, pos_offsets.as_slice()));
                }
            }
        }
        let PreparedAppend { judged, meta, mut sections } = prepared;
        let moved = judged.rebind(|mut record, write| {
            let TransactionRecord::Tx(tx) = &mut record;
            // Update tx (receipt, adapter_frame, effects, admitted_at, census_moment) first so StoredReceipt encodes the new receipt.
            tx.rebind_adapter_order(
                cut, now, census_moment, encoded_frame, from_commit,
                &changes_effect_offsets, &index_effect_indices,
            );
            let receipt_encoded = StoredReceipt::new(tx, None).encode()?;
            let Some(write) = Arc::unwrap_or_clone(write).rebind_adapter_order(
                &data_tables,
                &index_tables,
                &changes_tables,
                key,
                tx_basis,
                old_cut.basis.position(),
                old_cut.system_time,
                &receipt_encoded,
                &basis_bytes,
                &lineage_keys,
                &sliced_sections,
                memory,
            )? else {
                return Ok(None);
            };

            // Rebuild RowAddresses if admitted, using the rebound headers from write.tables().
            let rebound_addresses = if let Some(keyed_rows) = keyed_row_addresses {
                let mut row_slots = Vec::new();
                for table_meta in &tables {
                    if let Some(batch) = write.tables().get(&table_meta.table).and_then(|t| t.batch()) {
                        for header in batch.headers() {
                            row_slots.push(rtdb_fold_persisted::sections::RowSlot {
                                table: table_meta.table.clone(),
                                writer_receipt: rtdb_format::event::writer_change_key(&table_meta.table, *header),
                            });
                        }
                    }
                }
                row_slots.sort_unstable_by_key(|slot| slot.writer_receipt);
                let addresses = rtdb_fold_persisted::sections::RowAddresses::from_local_slots(
                    cut.basis.database_id(), cut.basis.version(), row_slots,
                )?.with_keyed_rows(keyed_rows)?;
                sections.row_addresses = Some(addresses.clone());
                tx.appended = Some(sections.clone());
                Some(addresses)
            } else {
                None
            };
            Ok::<_, Anomaly>(Some((record, Arc::new(write), rebound_addresses)))
        })?;
        let Some((judged, rebound_addresses)) = moved else { return Ok(None) };

        // Pre-compute every census operation and rebound `$changes` footprint rows using the
        // immutable census register (verified identical to live `meta` by `catalog_matches`).
        let register = meta.census_fold().aggregate().register();
        let new_pos_bytes = cut.basis.position().to_be_bytes();
        let mut census_ops = Vec::new();
        for table_meta in tables {
            let include_census = rtdb_fold_persisted::census::includes(&table_meta.table);
            match table_meta.rebind {
                AdapterTableRebind::Data => {
                    if !include_census { continue; }
                    for row in table_meta.rows {
                        let row_id = (table_meta.table_id, row.iid);
                        match row.kind {
                            MeasuredCensusKind::Put { bucket, counter_slots, counter, size } => {
                                census_ops.push(ReboundCensusOp::Put {
                                    row_id, bucket, counter_slots, counter, size,
                                    valid_time: row.valid_time, ordinal: row.ordinal,
                                });
                            }
                            MeasuredCensusKind::Delete => {
                                census_ops.push(ReboundCensusOp::Delete {
                                    row_id, valid_time: row.valid_time,
                                });
                            }
                            MeasuredCensusKind::ChangesPut { .. } => return Ok(None),
                        }
                    }
                }
                AdapterTableRebind::Index => {
                    if !include_census { continue; }
                    for row in table_meta.rows {
                        let row_id = (table_meta.table_id, row.iid);
                        match row.kind {
                            MeasuredCensusKind::Put { bucket, counter_slots, counter, size } => {
                                census_ops.push(ReboundCensusOp::Put {
                                    row_id, bucket, counter_slots, counter, size,
                                    valid_time: from_commit, ordinal: row.ordinal,
                                });
                            }
                            MeasuredCensusKind::Delete => {
                                census_ops.push(ReboundCensusOp::Delete {
                                    row_id, valid_time: from_commit,
                                });
                            }
                            MeasuredCensusKind::ChangesPut { .. } => return Ok(None),
                        }
                    }
                }
                AdapterTableRebind::Changes { .. } => {
                    let table_iids = lineage_keys.table(&table_meta.table);
                    let mut new_rows = BTreeMap::new();
                    for row in table_meta.rows {
                        let MeasuredCensusKind::ChangesPut { mut key, pos_offset, counter_value, size } = row.kind else {
                            return Ok(None);
                        };
                        key[pos_offset..pos_offset + 8].copy_from_slice(&new_pos_bytes);
                        let iid = table_iids.of(&EntityId::Binary(key.clone()));
                        if include_census {
                            let bucket = register.bucket(&table_meta.table, &key);
                            let (counter_slots, counter) = if register.counters().is_empty() {
                                (Vec::new(), 0)
                            } else {
                                let slots: Vec<u8> = register.counters().iter().enumerate()
                                    .filter(|(_, c)| c.table == table_meta.table && c.key == key)
                                    .map(|(idx, _)| idx as u8)
                                    .collect();
                                let val = if slots.is_empty() { 0 } else { counter_value.unwrap_or(0) };
                                (slots, val)
                            };
                            census_ops.push(ReboundCensusOp::Put {
                                row_id: (table_meta.table_id, iid), bucket, counter_slots, counter, size,
                                valid_time: from_commit, ordinal: row.ordinal,
                            });
                        }
                        new_rows.entry(iid).or_insert_with(|| Some(key));
                    }
                    footprint.rebind_table_rows(&table_meta.table, new_rows);
                }
            }
        }
        footprint.rebind_position(cut.basis.position());
        Ok(Some(ReboundAdapterPayload {
            judged,
            sections,
            footprint,
            rebound_addresses,
            census_ops,
        }))
    }
}

enum ReboundCensusOp {
    Put {
        row_id: (rtdb_value::id::Iid, rtdb_value::id::Iid),
        bucket: usize,
        counter_slots: Vec<u8>,
        counter: i64,
        size: rtdb_fold_persisted::census::RowSize,
        valid_time: Interval,
        ordinal: u64,
    },
    Delete {
        row_id: (rtdb_value::id::Iid, rtdb_value::id::Iid),
        valid_time: Interval,
    },
}

/// The pure, order-rebound payload produced by [`RebindableAppend::rebind_adapter_parallel`], ready
/// to be folded sequentially onto the live [`DbHead`] in exact commit order.
pub struct ReboundAdapterPayload {
    judged: Judged<TransactionRecord, Arc<StagedWrite>>,
    sections: super::MetadataSections,
    footprint: rtdb_fold_persisted::persisted::ReadFootprint,
    rebound_addresses: Option<rtdb_fold_persisted::sections::RowAddresses>,
    census_ops: Vec<ReboundCensusOp>,
}

impl ReboundAdapterPayload {
    pub fn retained_batch_bytes(&self) -> u64 { self.judged.rows().retained_batch_bytes() }

    pub fn finish_meta(
        self,
        meta: &DbHead,
    ) -> Result<(PreparedAppend, rtdb_fold_persisted::persisted::ReadFootprint)> {
        let TransactionRecord::Tx(tx) = self.judged.record();
        let cut = tx.receipt.timed_cut();
        let next_meta = meta.advance_at(cut, tx.census_moment)?;
        let structural = crate::record_effect::structural_change(
            &[],
            &tx.effects,
            &|table| next_meta.index().definition(table, cut.basis).and_then(|definition| definition.domain.as_ref()),
        );
        let mut next_meta = next_meta.with_structural_change(structural);
        let census = next_meta.census_fold_mut();
        for op in self.census_ops {
            match op {
                ReboundCensusOp::Put { row_id, bucket, counter_slots, counter, size, valid_time, ordinal } => {
                    census.apply_measured_put(
                        row_id, bucket, &counter_slots, counter, size,
                        cut.system_time, valid_time, cut.basis.position(), ordinal,
                    )?;
                }
                ReboundCensusOp::Delete { row_id, valid_time } => {
                    census.apply_measured_delete(row_id, cut.system_time, valid_time)?;
                }
            }
        }
        if let Some(addresses) = self.rebound_addresses {
            next_meta.record_row_addresses(addresses)?;
        }
        Ok((PreparedAppend { judged: self.judged, meta: Arc::new(next_meta), sections: self.sections }, self.footprint))
    }
}

impl PreparedAppend {
    pub fn position(&self) -> u64 { self.cut().basis.position() }
    pub fn record(&self) -> &TransactionRecord { self.judged.record() }
    /// The rows staged from the record.
    pub fn write(&self) -> &StagedWrite { self.judged.rows() }
    /// The entry the record appends: its metadata sections as its staged write built them, then its batch.
    pub fn entry(&self) -> Result<rtdb_history::Entry> { self.record().entry(&self.sections) }
    pub fn into_record(self) -> TransactionRecord { self.judged.into_parts().0 }
    pub(crate) fn into_parts(self) -> (Judged<TransactionRecord, Arc<StagedWrite>>, MetadataSections) { (self.judged, self.sections) }
    pub(crate) fn can_defer_entry(&self) -> bool {
        let TransactionRecord::Tx(tx) = self.record();
        let mut other = self.sections.clone();
        other.row_addresses = None;
        tx.metadata.is_empty()
            && tx.receipt.erasure.is_none()
            && tx.reaction_retirements.is_none()
            && other == MetadataSections::default()
            && tx.check_owner_sections().is_ok()
    }
    pub fn meta(&self) -> &Arc<DbHead> { &self.meta }
    pub fn update_meta(&mut self, update: impl FnOnce(&Arc<DbHead>) -> Result<Arc<DbHead>>) -> Result<()> {
        self.meta = update(&self.meta)?;
        Ok(())
    }
    /// The cut the record publishes at.
    pub fn cut(&self) -> Cut {
        let TransactionRecord::Tx(tx) = self.record();
        tx.receipt.timed_cut()
    }
}

/// What [`TransactState::apply_staged`] hands the writer: the reply, and the rows to absorb.
pub struct Applied {
    pub receipt: Option<Receipt>,
    pub effects: Vec<Effect>,
    pub staged: Option<Arc<StagedWrite>>,
}

/// The receipt route at the database's authenticated predecessor.
pub struct ReceiptRoute {
    pub anchor_owner: u32,
    pub coordinator: Option<u32>,
}

pub trait ReceiptReplay: Send + Sync {
    fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts;
    fn route(&self, head: &HeadState, receipt: &Receipt, anchor: Place) -> Result<ReceiptRoute>;
    /// Whether this receipt carries a copied decision that must recheck the binding predecessor.
    fn rechecks_binding_predecessor(&self, receipt: &Receipt) -> Result<bool>;
    fn owner(&self, head: &HeadState, cell: rtdb_value::cell::Cell) -> u32;
    fn block_holder(&self, head: &HeadState, holder: u32) -> u32;
}

pub struct AlignedReceiptReplay;

impl ReceiptReplay for AlignedReceiptReplay {
    fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { &rtdb_format::log_record::AlignedRecordFacts }

    fn route(&self, head: &HeadState, receipt: &Receipt, _: Place) -> Result<ReceiptRoute> {
        if head.meta.placed() || receipt.extension.is_some() {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        Ok(ReceiptRoute { anchor_owner: HOME_OWNER, coordinator: None })
    }

    fn rechecks_binding_predecessor(&self, receipt: &Receipt) -> Result<bool> {
        if receipt.extension.is_some() {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        Ok(false)
    }

    fn owner(&self, _: &HeadState, _: rtdb_value::cell::Cell) -> u32 { HOME_OWNER }
    fn block_holder(&self, _: &HeadState, _: u32) -> u32 { HOME_OWNER }
}

/// State folded from a single stream. A caller resolves at its fresh committed prefix.
#[derive(Clone)]
pub struct TransactState {
    head: Held<HeadState>,
    receipt_replay: &'static dyn ReceiptReplay,
    memory: Arc<MemoryBudget>,
    /// The notice the latest erase folded here owes, which its writer writes before acknowledging.
    owed_notice: Option<Arc<OwedNotice>>,
    /// How long an adapter receipt answers a retry, before the readable history window caps it.
    adapter_receipt_retention: std::time::Duration,
    /// `domainStorage.legalErasureBound`: the bound this state's decisions stamp an erase's legal deadline with. Replay and a
    /// follower never consult it: a record carries the deadline it stamped.
    legal_erasure_bound: std::time::Duration,
    /// The reads the next record applied derives its index entries from, prefetched at this head ahead of its
    /// synchronous apply ([`Self::index_reads`]).
    index_reads: Option<ReadSet>,
}

/// A decision's view of the state it decides at: the (speculative) head and the reads fetched for it.
pub(crate) struct View<'a> {
    pub(crate) head: &'a HeadState,
    pub(crate) cut: Cut,
    pub(crate) reads: &'a Reads<'a>,
}

impl View<'_> {
    pub(crate) fn meta(&self) -> &DbHead { &self.head.meta }

    pub(crate) fn receipt(&self, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Result<Option<super::receipts::Retained<StoredReceipt>>> {
        self.receipt_at(Place::Home, namespace, key)
    }

    /// The stored receipt under `(namespace, key)` at `anchor`, its body or its redacted occupancy.
    pub(crate) fn receipt_at(&self, anchor: Place, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Result<Option<super::receipts::Retained<StoredReceipt>>> {
        super::receipts::find_receipt_at(self.reads, anchor, key, namespace)
    }

    /// The cut of an applied basis, including the control records after the last batch.
    pub(crate) fn exact(&self, basis: Basis) -> Result<Cut> {
        exact(self.reads, self.cut, basis)
    }
}

pub(crate) fn exact(reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    let observed = reads.head();
    let applied = head.frontier(observed.applied_version());
    if basis.database_id() != head.basis.database_id() || basis.version() > applied {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::UNKNOWN_BASIS, "The basis is not an applied cut of this history"));
    }
    if basis == head.basis { return Ok(head); }
    if basis.version() > head.basis.version() {
        let version_floor = rtdb_value::coord::Version(observed.meta.raised_floor().map_or(0, |floor| floor.position));
        let history = rtdb_history::basis::History::new(Basis::new(head.basis.database_id(), applied.0),
            version_floor, Some(observed.catalog().fold().read_floor()));
        let latest = observed.meta.restore_links().find(|restore| restore.marker <= basis.version());
        let opened = history.open_basis(rtdb_history::basis::BasisSelector::Exact(basis.version()), observed.meta.restore_links(),
            |_| Ok((rtdb_fold_persisted::persisted::trailing_data_time(head, latest), ())))?;
        return Ok(Cut { basis: opened.cut(), system_time: opened.recorded_time().unwrap_or(Timestamp::MIN) });
    }
    let position = basis.position();
    let system_time = match reads.batch_time(position)? {
        Some(recorded) => recorded,
        None if position == 0 => Timestamp::MIN,
        None => {
            return Err(Anomaly::from_code(
                rtdb_fold_persisted::errors::UNKNOWN_BASIS,
                "No retained batch time establishes the requested cut",
            ));
        }
    };
    Ok(Cut { basis, system_time })
}

/// The cut a claim's basis names (SHARD-v1 §13 A4). A session claim's basis is home's head, which need be no version of
/// the deciding shard's own stream and may lie above its head. A basis of this database that an in-place restore undid
/// is refused first ([`DbHead::check_not_undone`]): every shard records home's restores, so it is refused on every
/// shard as on home. Where the decision at `v` read every other shard complete through `v − 1` ([`Reads::across`]), a
/// basis of this database at or below `v − 1` is an applied cut of the database, and its time is the newest batch at or
/// below it on every shard, each read complete through it (V1, V5): the cut freshness is checked against. A basis at or
/// above `v` is refused. Without reads across shards, at N = 1 and on a shard writer without peers, the basis is
/// [`exact`]'s, as before. Home's global records fold on every shard stamped at home's versions, so the metadata a claim
/// compares with the basis is home's on every shard (V6).
pub(crate) fn claim_cut(meta: &DbHead, reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    if basis.database_id() == head.basis.database_id() {
        meta.check_not_undone(basis.position())?;
    }
    let Some(below) = reads.across().filter(|_| basis.database_id() == head.basis.database_id()) else {
        return exact(reads, head, basis);
    };
    let unknown = |message: &'static str| Anomaly::from_code(rtdb_fold_persisted::errors::UNKNOWN_BASIS, message);
    if basis.position() > below {
        return Err(unknown("The basis is not below the decision's version"));
    }
    match reads.cut_time(basis.position())? {
        Some(system_time) => Ok(Cut { basis, system_time }),
        None if basis.position() == 0 => Ok(Cut { basis, system_time: Timestamp::MIN }),
        None => Err(unknown("No shard's retained batch time establishes the requested cut")),
    }
}

/// Reads of rows by the rules every guard and constraint uses: before a decision, at [`View`];
/// during one, at [`Candidate`] with its own writes on top.
pub(crate) trait Rows {
    fn meta(&self) -> &DbHead;
    fn reads(&self) -> &Reads<'_>;
    fn head(&self) -> Cut;
    /// Every version of one entity, newest first, in the table's current generation.
    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>>;
    /// Every entity of a table, for whole-table predicates.
    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>>;
    /// Entities in `range` visible at `at`, counted beyond `range.n` only as far as needed.
    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64>;

    fn row(&self, table: &TableRef, id: &EntityId, at: Timestamp) -> Result<Option<Version>>;

    fn count_at_most(&self, range: &CountRange, default_at: Timestamp) -> Result<bool> {
        let index = checked_count_index(self.meta(), range)?;
        let at = range.valid_at.unwrap_or(default_at);
        Ok(self.count(range, index, at)? <= range.n)
    }
}

/// Drops the versions a table drop superseded: they predate the table's current generation.
pub(crate) fn current_generation(meta: &DbHead, table: &TableRef, history: Vec<Version>) -> Vec<Version> {
    let generation = meta.table(table).map_or(0, |definition| definition.generation);
    if generation == 0 { return history; }
    history.into_iter()
        .filter(|version| version.in_generation(generation))
        .collect()
}

impl Rows for View<'_> {
    fn meta(&self) -> &DbHead { &self.head.meta }
    fn reads(&self) -> &Reads<'_> { self.reads }
    fn head(&self) -> Cut { self.cut }

    fn row(&self, table: &TableRef, id: &EntityId, at: Timestamp) -> Result<Option<Version>> {
        let generation = self.meta().table(table).map_or(0, |definition| definition.generation);
        Ok(Version::visible_event(self.reads.events(table, id)?, generation, at))
    }

    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> {
        Ok(current_generation(self.meta(), table, self.reads.history(table, id)?))
    }

    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        Ok(self.reads.table(table)?.into_iter()
            .map(|(id, history)| (id, current_generation(self.meta(), table, history))).collect())
    }

    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64> {
        self.reads.count(db_writer::count_key(range, index, at))
    }
}

impl TransactState {
    pub fn new(head: HeadState, memory: Arc<MemoryBudget>) -> Self {
        Self {
            head: Held::opened(head), memory, owed_notice: None,
            receipt_replay: &AlignedReceiptReplay,
            adapter_receipt_retention: super::ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            index_reads: None,
        }
    }

    pub fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { self.receipt_replay.record_facts() }

    pub(crate) fn set_receipt_replay(&mut self, replay: &'static dyn ReceiptReplay) {
        self.receipt_replay = replay;
    }


    /// The reads applying `record` derives its index entries from (wave 46 I1, `dev/architecture/index.md`): the
    /// definition registry for typed declarations and writes, and the history of each row written to an indexed table.
    /// A follower and a replay prefetch them at the head and hand them over before the record applies.
    pub fn index_reads(&self, record: &TransactionRecord) -> BTreeSet<ReadKey> {
        let TransactionRecord::Tx(tx) = record;
        let snapshot = self.head.snapshot();
        let mut keys = BTreeSet::new();
        let mut typed_writes = tx.metadata.defines().iter().any(|(table, _)| db_writer::typed_data_table(table));
        let mut sql_vector_rows = false;
        let mut placements = BTreeMap::new();
        for effect in &tx.effects {
            if let Effect::Place { table, placement } = effect {
                placements.insert(table, placement);
                typed_writes |= db_writer::typed_data_table(table);
            }
            let Some(table) = effect.written_table() else { continue };
            let typed = db_writer::typed_data_table(table);
            let sql = self.index_definition(tx, table);
            let sql_indexes = || sql.into_iter().flat_map(|definition| definition.maintained_sql_indexes(tx.receipt.system_time.0));
            let sql_ordered = sql.is_some_and(|definition| !definition.indexes.is_empty());
            if !typed && !sql_ordered
                && !sql_indexes().any(|declaration| rtdb_fold_persisted::index::sql::maintained_kind(&declaration.kind))
            {
                continue;
            }
            let class = placements.get(table).copied().unwrap_or_else(|| snapshot.placement(table));
            let row_iid = |id: &EntityId, cells: Option<&StructFields<Value>>| {
                rtdb_fold_persisted::live::row_iid(snapshot.lineage_keys(), table, class, id, cells).ok()
            };
            let iid = match effect {
                Effect::Put { cells, .. } => cells.get("_id").and_then(|id| id.owned_entity_id().ok())
                    .and_then(|id| row_iid(&id, Some(cells))),
                Effect::Delete { id, .. } | Effect::Erase { id, .. } => row_iid(id, None),
                Effect::EraseIid { iid, .. } | Effect::DeletePlaced { iid, .. } => Some(*iid),
                // Only legacy SQL checkpoint invalidation can need the erased version to locate its place.
                Effect::EraseVersions { iid, .. } if class.column().is_some_and(|column| column != "_id")
                    && tx.text_erase().is_none_or(|evidence| {
                        evidence.has_sources() && self.head.meta.has_unbacked_text_checkpoints(table)
                    })
                    && sql_indexes().any(|declaration| declaration.kind == rtdb_fold_persisted::index::sql::SEARCH_KIND) => Some(*iid),
                Effect::EraseVersions { .. } | Effect::Place { .. } | Effect::CountGroup { .. } | Effect::CensusIndex { .. }
                | Effect::FamilyErase { .. } | Effect::FoldExpired { .. }
                | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => None,
            };
            if let Some(iid) = iid {
                keys.insert(ReadKey::Point { table: table.clone(), iid });
                typed_writes |= typed;
                sql_vector_rows |= sql_indexes().any(|declaration| declaration.kind == rtdb_format::vector_index_spec::VECTOR_KIND);
            }
        }
        let erase_statistics = tx.effects.iter().any(|effect| needs_legacy_typed_erase(tx, effect));
        if typed_writes || erase_statistics {
            keys.insert(whole_table(&crate::typed::cells::definitions()));
        }
        if typed_writes || erase_statistics || sql_vector_rows {
            router_reads(snapshot, &mut keys);
        }
        keys
    }

    /// Prefetches at this state's head the reads applying `record` derives its index entries from
    /// ([`Self::index_reads`]) through `buffers` and hands them over ([`Self::with_index_reads`]).
    pub async fn prefetch_index_reads(&mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, record: &TransactionRecord) -> Result<()> {
        let TransactionRecord::Tx(tx) = record;
        let keys = self.index_reads(record);
        if keys.is_empty() {
            return Ok(());
        }
        let mut admission = read_admission(INDEX_READ_BYTES)?;
        let mut reads = prefetch(self.head(), buffers, &keys, self.head.cut(), &mut admission).await?;
        let mut bootstrap = self.sql_epoch_bootstrap_reads(tx, &keys, &reads)?;
        if keys.contains(&whole_table(&crate::typed::cells::definitions())) {
            bootstrap.extend(self.epoch_bootstrap_reads(tx, &reads)?);
        }
        if !bootstrap.is_empty() {
            reads = prefetch(self.head(), buffers, &bootstrap, reads, &mut admission).await?;
        }
        self.with_index_reads(reads);
        Ok(())
    }

    fn index_definition<'a>(&'a self, tx: &'a ResolvedTransact, table: &TableRef) -> Option<&'a BranchTable> {
        tx.metadata.defines().iter().find(|(name, _)| name == table).map(|(_, definition)| definition)
            .or_else(|| self.head.meta.table(table))
            .filter(|definition| !definition.dropped)
    }

    fn sql_epoch_bootstrap_reads(
        &self, tx: &ResolvedTransact, keys: &BTreeSet<ReadKey>, reads: &ReadSet,
    ) -> Result<BTreeSet<ReadKey>> {
        use rtdb_fold_persisted::index::sql::{SEARCH_KIND, put_place};
        use rtdb_format::event::StoredOperation;

        let snapshot = self.head.snapshot();
        let time = tx.receipt.system_time.0;
        let needs = |table: &TableRef, definition: &BranchTable, place: &[u8]| {
            crate::index_settlement::needs_epoch_rows(&self.head.meta, definition, table, place, time, tx.text_erase(), tx.text_writes())
        };
        let text = |table: &TableRef| self.index_definition(tx, table).filter(|definition| {
            snapshot.contains_table(table) && definition.maintained_sql_indexes(time).any(|declaration| declaration.kind == SEARCH_KIND)
        });
        let mut bootstrap = BTreeSet::new();
        for key in keys {
            let ReadKey::Point { table, iid } = key else { continue; };
            let Some(definition) = text(table) else { continue; };
            let class = snapshot.placement(table);
            if class.is_home() {
                if needs(table, definition, b"")? { bootstrap.insert(whole_table(table)); }
                continue;
            }
            for event in reads.point(table, *iid)? {
                let StoredOperation::Put(cells) = &event.operation else { continue; };
                let place = put_place(table, class, cells)?;
                if needs(table, definition, &place)? {
                    bootstrap.insert(whole_table(table));
                    break;
                }
            }
        }
        for effect in &tx.effects {
            let Effect::Put { table, cells, .. } = effect else { continue; };
            let Some(definition) = text(table) else { continue; };
            let class = snapshot.placement(table);
            if !class.is_home() && !bootstrap.contains(&whole_table(table))
                && needs(table, definition, &put_place(table, class, cells)?)?
            {
                bootstrap.insert(whole_table(table));
            }
        }
        Ok(bootstrap)
    }

    fn epoch_bootstrap_reads(&self, tx: &ResolvedTransact, reads: &ReadSet) -> Result<BTreeSet<ReadKey>> {
        use crate::typed::{cells, derive};
        use rtdb_typed::{index_projection::index_targets, model::TableName};
        use rtdb_index::projection::Kind;
        use rtdb_value::place::split_key;

        let registry = cells::definitions();
        let mut definitions = derive::registry_definitions(
            reads.range(&registry, &[], &[])?.iter().filter_map(|(_, events)| events.first()),
        )?;
        for effect in &tx.effects {
            if let Effect::Put { table, cells, .. } = effect
                && table == &registry
            {
                let defined = crate::typed::cells::decode_definition(cells)?;
                definitions.insert(defined.def.table.clone(), defined);
            }
        }
        let mut keys = BTreeSet::new();
        let text_erase = tx.text_erase();
        for effect in &tx.effects {
            let (table, place) = if let Some(erased) = crate::text_erase::erased_epoch_place(effect).filter(|_| needs_legacy_typed_erase(tx, effect)) {
                erased
            } else {
                let Some((table, EntityId::Binary(id))) = effect.row_key() else { continue };
                let Some((place, _)) = split_key(&id) else { continue; };
                (table, place.to_vec())
            };
            let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
            let Some(defined) = definitions.get(&name) else { continue };
            if defined.def.valid_time() || !self.head.snapshot().contains_table(table) { continue; }
            let definition = tx.metadata.defines().iter().find(|(name, _)| name == table).map(|(_, def)| def)
                .or_else(|| self.head.meta.table(table));
            let generation = definition.map_or(0, |definition| definition.generation);
            let visibility = rtdb_value::labels::Visibility::builtin(table)
                .or_else(|| definition.and_then(|definition| definition.visibility.as_ref()))
                .map(|visibility| visibility.column.as_str());
            if index_targets(defined, generation, tx.receipt.system_time.0).any(|target| {
                matches!(target.projection.kind, Kind::Text { .. })
                    && !text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place))
                    && (needs_legacy_typed_erase(tx, effect)
                        || (!tx.text_writes().is_some_and(|updates| updates.covers(&target.key, &place))
                            && !text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, &place))
                            && self.head.meta.current_text_checkpoint(&target.key, &place, visibility).is_none()))
            }) {
                let (lo, hi) = derive::epoch_place_range(&place);
                keys.insert(ReadKey::Range { table: table.clone(), lo, hi });
            }
        }
        Ok(keys)
    }

    /// Applies a committed `record` another writer decided (a follower's, a replay's, an adopted tail's, a cross-shard
    /// share's) after prefetching its index reads at the head it applies to ([`Self::prefetch_index_reads`]): every
    /// path that applies a decided write rather than staging its own goes through here, so a typed write to a table
    /// with an ordered index derives its entries and never refuses `rtdb/read-set-miss`.
    pub async fn apply_prefetched(
        &mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, position: u64, record: TransactionRecord,
    ) -> Result<Option<Receipt>> {
        self.apply_prefetched_staged(buffers, position, record).await.map(|applied| applied.receipt)
    }

    /// [`Self::apply_prefetched`], answering the write it staged with the receipt: an owner that folds a share it did not
    /// append under its own reservation takes the write's automatic-expiry delta from it (SHARD-v2 R69).
    pub async fn apply_prefetched_staged(
        &mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, position: u64, record: TransactionRecord,
    ) -> Result<Applied> {
        self.prefetch_index_reads(buffers, &record).await?;
        self.apply_staged(position, record)
    }

    /// Hands over the reads ([`Self::index_reads`]) the record applied next derives its index entries from, read at
    /// this state's head. A record writing a typed table with none read there refuses `rtdb/read-set-miss`: no entry is
    /// derived from a guess.
    pub fn with_index_reads(&mut self, reads: ReadSet) { self.index_reads = Some(reads); }

    /// This state, keeping adapter receipts for `retention` instead of [`super::ADAPTER_RECEIPT_RETENTION`].
    pub fn with_adapter_receipt_retention(mut self, retention: std::time::Duration) -> Self {
        self.adapter_receipt_retention = retention;
        self
    }

    pub fn adapter_receipt_retention(&self) -> std::time::Duration { self.adapter_receipt_retention }

    /// This state, whose decisions stamp an erase's legal deadline with `bound` (`domainStorage.legalErasureBound`) instead of
    /// the default [`rtdb_history::erasure_time::LEGAL_ERASURE_BOUND`]. The deadline a decision stamps is the receipt's and the
    /// ledger entry's from then on, whatever bound a later state holds.
    pub fn with_legal_erasure_bound(mut self, bound: std::time::Duration) -> Self {
        self.legal_erasure_bound = bound;
        self
    }

    pub fn legal_erasure_bound(&self) -> std::time::Duration { self.legal_erasure_bound }

    pub fn head(&self) -> &HeadState { self.head.get() }

    /// Take one state at the journal's observed version. Capture changes
    /// only the read basis of that state's own head.
    pub fn captured(committed: &crate::replay::Committed) -> Result<Self> {
        let mut state = committed.transactions.clone();
        let captured = committed.capture_basis(state.head().clone())?;
        state.replace_head(captured)?;
        Ok(state)
    }

    /// Carry forward the writer's erasure policy. A replacement with
    /// no successor catalog of its own follows the prior writer's catalog.
    pub fn succeeding_writer(mut self, previous: &Self) -> Self {
        self.head = self.head.succeeding(&previous.head, |head, held| head.keeping_successors_of(held).keeping_witness_of(held));
        self.legal_erasure_bound = previous.legal_erasure_bound;
        self
    }

    /// Folds what a control frame carries, which no transaction does, into the head's metadata through `fold`: its
    /// keeper witness ([`DbHead::witnessed`]), a control section ([`DbHead::fold_control`]) or a SHARD-v1 record
    /// The cut is unchanged.
    /// A `HistoryFloorRaised` moves the head catalog's read floor in the same fold
    /// ([`rtdb_fold_persisted::catalog::BoundedCatalog::with_floor_raised`]), so a read below the raised floor is refused
    /// from the record on, on the writer and on every replica that applies it (spec/history.allium `RaiseFloor`).
    pub fn fold_control(&mut self, fold: impl FnOnce(&DbHead) -> Result<DbHead>) -> Result<()> {
        let meta = Arc::new(fold(self.head.meta.as_ref())?);
        let raised = meta.raised_floor().filter(|raised| raised.time > self.head.catalog().fold().read_floor());
        let mut head = self.head().clone().with_meta(meta);
        if let Some(raised) = raised {
            let catalog = Arc::new(head.catalog().with_floor_raised(raised.time));
            head = head.with_catalog(catalog);
        }
        self.replace_head(head)
    }

    /// Folds a restore to this head's own end that carries a custody dependency. Its record at `record` decides nothing,
    /// yet the head's cut moves to it, so that the dependency holds from that version on (spec/history.allium
    /// `ControlEntryFoldsAtTheHead`). `fold` must move the cut there and nowhere else.
    pub fn fold_stamped_restore(
        &mut self, record: rtdb_value::coord::Version, fold: impl FnOnce(&DbHead) -> Result<DbHead>,
    ) -> Result<()> {
        let head = self.head().clone().with_meta(Arc::new(fold(self.head.meta.as_ref())?));
        self.head = self.head.restored_to_its_end(record, head, head_cut, HeadState::keeping_witness_of).ok_or_else(invalid_record)?;
        Ok(())
    }

    /// Another image of the prefix this state applied, in its head's place.
    fn replace_head(&mut self, next: HeadState) -> Result<()> {
        self.head = self.head.replaced(next, head_cut, HeadState::keeping_witness_of).ok_or_else(invalid_record)?;
        Ok(())
    }

    /// The last applied cut.
    pub fn cut(&self) -> Cut { head_cut(&self.head) }

    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    /// Adopts the writer's head once it has absorbed or flushed what this state applied. The
    /// head must be at exactly the applied cut: only its representation may change.
    pub fn rebase(&mut self, head: HeadState) -> Result<()> {
        let applied_version = self.head.applied_version();
        let head = head.keeping_successors_of(&self.head);
        self.replace_head(if head.applied_version() < applied_version {
            head.with_applied_version(applied_version)
        } else {
            head
        })
    }

    /// The keys a first resolve round of `request` reads. Rounds that depend on earlier reads
    /// (derives, closure folds) ask for the rest through [`Resolved::NeedReads`]. A scoped
    /// request passes its authority: its receipt lives in the admitted namespace.
    pub fn read_keys(&self, request: &GuardedWrite, authority: Option<WriteAuthority<'_>>) -> BTreeSet<ReadKey> {
        read_keys(&self.head.meta, self.head.snapshot(), request, authority)
    }

    /// A test door: resolves `request` with the caller's `now` taken as a point keeper witness, whose upper bound is the
    /// ceiling an erase decided here is stamped at. No production path may hand the decision a ceiling it did not
    /// witness, so the door exists only under `cfg(test)`; the writer decides through its keeper-witnessed pipeline.
    #[cfg(test)]
    pub(crate) fn resolve(
        &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier,
    ) -> Result<Resolved> {
        self.resolve_with(request, reads, position, now, features, claims, None)
    }

    /// The scoped test door: as [`Self::resolve`], with claims and receipt coordinates bound to the admitted scope.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn resolve_scoped(
        &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, authority: WriteAuthority<'_>,
    ) -> Result<Resolved> {
        self.resolve_with(request, reads, position, now, features, claims, Some(authority))
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn resolve_with(
        &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, authority: Option<WriteAuthority<'_>>,
    ) -> Result<Resolved> {
        let visibility = authority.and_then(|authority| authority.labels).map(|labels| rtdb_value::labels::ReaderScope::scoped(labels.clone()).for_decision());
        // `now` is the caller's keeper sample taken as a point witness: its upper bound is the ceiling an erase decided
        // here is stamped at.
        let input = Input { request, position, time: None, census_moment: None, witnessed_lower: None, witnessed_upper: Some(now), now, features, claims, authority, visibility: visibility.as_ref(), typed_places: crate::typed::placer::declared_place, counter_epoch: None, legal_erasure_bound: self.legal_erasure_bound, answer_replays: None, committed_fence_head: Some(&self.head().meta), firing: None };
        resolve(&self.head, &self.memory, self.adapter_receipt_retention, reads, input, self.record_facts())
    }

    pub fn apply(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        self.apply_staged(position, record).map(|applied| applied.receipt)
    }

    /// Folds one committed record. A published record's staged write is applied to this state's
    /// head and returned for the writer's live index.
    pub fn apply_staged(&mut self, position: u64, record: TransactionRecord) -> Result<Applied> {
        let (TransactionRecord::Tx(tx), write) = super::publication::publish(record, |TransactionRecord::Tx(tx)| {
            let records = self.check_record(position, tx)?;
            self.install_record(tx, records)
        })?;
        Ok(Applied {
            receipt: Some(tx.receipt),
            effects: tx.effects,
            staged: Some(write),
        })
    }

    /// The checks a record must pass at the committed position. A follower holds no read set,
    /// so a check that needs prior rows or receipts is the leader's, made when it resolved.
    fn check_record(&self, position: u64, tx: &ResolvedTransact) -> Result<Records> {
        self.check_staged_record(position, tx, self.cut(), self.head.meta.census_fold().moment_time())
    }

    fn check_staged_record(
        &self,
        position: u64,
        tx: &ResolvedTransact,
        head: Cut,
        census_moment_floor: Timestamp,
    ) -> Result<Records> {
        tx.check_custody_edep()?;
        tx.check_owner_sections()?;
        let receipt = &tx.receipt;
        let has_erase = tx.effects.iter().any(Effect::is_erase);
        // An erase's receipt states the deadline of the bound in force at its commit, which a follower holds no configuration to
        // recompute and never needs to: it checks that an erase states one, no other record does, and that it lies at or after
        // the commit.
        let records_erasure = tx.effects.iter().any(Effect::records_erasure);
        let erasure_stated = match receipt.erasure {
            Some(deadline) => records_erasure && deadline >= receipt.system_time,
            None => !records_erasure,
        };
        if let Some(updates) = tx.text_writes() {
            use rtdb_fold_persisted::sections::TextWriteUpdates;
            use rtdb_value::schema::Schema;

            if updates.cut() != receipt.timed_cut()
                || !self.head.meta.admitted_schemas().schemas()
                    .any(|(family, id)| family == TextWriteUpdates::NAME && id == TextWriteUpdates::ID)
            {
                return Err(invalid_record());
            }
        }
        if let Some(evidence) = tx.text_erase() {
            use rtdb_fold_persisted::sections::TextEraseCorrections;
            use rtdb_value::schema::Schema;

            let tables: BTreeSet<_> = tx.effects.iter().filter(|effect| effect.is_erase())
                .filter_map(Effect::written_table).collect();
            if !has_erase
                || evidence.cut() != receipt.timed_cut()
                || !self.head.meta.admitted_schemas().schemas()
                    .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID)
                || evidence.tables().any(|table| !tables.contains(table))
            {
                return Err(invalid_record());
            }
        }
        // The addresses a share or an adopted copy carries are the commit's own (SHARD-v2 R61): a record never applies the addresses of
        // another version or another database.
        if tx.row_addresses().is_some_and(|addresses| {
            addresses.version().0 != position || addresses.database() != receipt.basis.database_id()
        }) {
            return Err(invalid_record());
        }
        let order = crate::model::RecordOrder::check(
            head, position, receipt.timed_cut(), receipt.is_request_local(), census_moment_floor, tx.census_moment,
        ).ok_or_else(invalid_record)?;
        if (matches!(&receipt.outcome, Outcome::Refused { .. })
                && (!tx.metadata.is_empty() || (tx.adapter_frame.is_none() && !tx.effects.is_empty())))
            || !erasure_stated
        {
            return Err(invalid_record());
        }
        // A typed refusal can carry R95 reclamation. The frame check verifies its exact effects.
        let records = Records::of(&order);
        super::adapter_resolve::check_record(tx, &self.head, order, self.receipt_replay)?;
        Ok(records)
    }

    /// The writer's own decision, acknowledged: the same fold as [`Self::apply`] of its record,
    /// reusing the write the decision staged instead of staging it again.
    pub fn adopt_staged(&mut self, batch: &crate::replay::StagedBatch, meta: Arc<DbHead>, cut: Cut) -> Result<Receipt> {
        self.adopt(batch.transaction(), batch.write(), meta, cut)
    }

    /// [`Self::adopt_staged`] of a decision that no writer has queued.
    pub fn adopt_prepared(&mut self, prepared: &PreparedAppend) -> Result<Receipt> {
        let TransactionRecord::Tx(tx) = prepared.record();
        self.adopt(tx, prepared.write(), Arc::clone(prepared.meta()), prepared.cut())
    }

    fn adopt(&mut self, tx: &ResolvedTransact, write: &StagedWrite, meta: Arc<DbHead>, cut: Cut) -> Result<Receipt> {
        let position = cut.basis.position();
        let records = self.check_record(position, tx)?;
        if meta.head() != cut || !db_writer::matches_staged_cut(cut, tx.receipt.timed_cut(), write.tx_key())? {
            return Err(invalid_record());
        }
        let (taints, owed) = taints(&meta, tx, &tx.effects, write, position, self.head.snapshot().lineage_keys())?;
        let head = HeadState::new(self.head.snapshot().with_applied(write)?, Arc::clone(self.head.catalog()), meta)
            .with_applied_version(self.head.applied_version());
        self.install_head(records, head, taints, owed)?;
        Ok(tx.receipt.clone())
    }

    /// Folds a writer-authored group of acknowledged staged decisions in one durable live-index step. Only `rows` reaches
    /// the live tables.
    pub(crate) fn adopt_staged_group(
        &mut self,
        frames: &[crate::replay::StagedFrame<'_>],
        rows: &crate::replay::BoundRows<'_>,
        witness_lo: Option<Timestamp>,
    ) -> Result<Vec<Receipt>> {
        let Some(last) = frames.last() else { return Ok(Vec::new()); };
        let mut head_cut = self.cut();
        let mut census_moment_floor = self.head.meta.census_fold().moment_time();
        let mut receipts = Vec::with_capacity(frames.len());
        let mut all_taints = Vec::new();
        let mut final_owed: Option<OwedNotice> = None;
        let mut group: Option<Records> = None;

        for frame in frames {
            let tx = frame.batch.transaction();
            let cut = tx.receipt.timed_cut();
            let position = cut.basis.position();
            let records = self.check_staged_record(position, tx, head_cut, census_moment_floor)?;
            group = Some(match group {
                Some(earlier) => earlier.then(records).ok_or_else(invalid_record)?,
                None => records,
            });
            if db_writer::tx_key(cut)? != frame.batch.write().tx_key() {
                return Err(invalid_record());
            }
            let (frame_taints, owed) = taints(frame.meta, tx, &tx.effects, frame.batch.write(), position, self.head.snapshot().lineage_keys())?;
            if !frame_taints.is_empty() {
                all_taints.extend(frame_taints);
            }
            if let Some(owed) = owed {
                final_owed = Some(owed.following(final_owed.as_ref()));
            }
            receipts.push(tx.receipt.clone());
            head_cut = cut;
            census_moment_floor = frame.meta.census_fold().moment_time();
        }

        let last_meta = match witness_lo {
            Some(lo) if last.meta.witnessed_lo() < Some(lo) => Arc::new(last.meta.witnessed(lo)),
            _ => Arc::clone(last.meta),
        };
        let snapshot = self.head.snapshot().with_applied_group(rows.as_slice())?;
        let head = HeadState::new(snapshot, Arc::clone(self.head.catalog()), last_meta);
        self.install_head(group.ok_or_else(invalid_record)?, head, all_taints, final_owed)?;
        Ok(receipts)
    }

    fn install_record(&mut self, tx: &ResolvedTransact, records: Records) -> Result<Arc<StagedWrite>> {
        let receipt = &tx.receipt;
        let effects = &tx.effects;
        let cut = receipt.timed_cut();
        let head_at = self.head.cut();
        let reads = self.index_reads.take().filter(|reads| reads.cut() == head_at).unwrap_or_else(|| ReadSet::empty(head_at));
        if self.receipt_replay.rechecks_binding_predecessor(receipt)? {
            let reads = Reads::new(&reads, &self.head, self.record_facts());
            let view = View { head: &self.head, cut: head_at, reads: &reads };
            super::adapter_resolve::check_binding_copy(&view, effects, receipt.system_time)?;
        }
        let (judged, (meta, sections)) = Judged::stage(tx, |tx| {
            let Staged { write, meta, sections, .. } = stage_record(&self.head, tx, Route::Replay, &self.memory, &reads)?;
            Ok::<_, Anomaly>((tx, write, (meta, sections)))
        })?;
        let (_, write) = judged.into_parts();
        if tx.appended.as_ref().is_some_and(|appended| !appended.routed && *appended != sections) {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections differ from those staging its record builds"));
        }
        let (taints, owed) = taints(&meta, tx, effects, &write, cut.basis.position(), self.head.snapshot().lineage_keys())?;
        let head = HeadState::new(self.head.snapshot().with_applied(&write)?, Arc::clone(self.head.catalog()), meta)
            .with_applied_version(self.head.applied_version());
        self.install_head(records, head, taints, owed)?;
        Ok(write)
    }
}

impl TransactState {
    /// A rejected catalog step must leave the predecessor available for replay.
    fn install_head(
        &mut self, records: Records, head: HeadState, taints: Vec<(rtdb_value::coord::Version, CatalogEvent)>, owed: Option<OwedNotice>,
    ) -> Result<()> {
        let head = super::publication::apply_effects(head, taints, |candidate, (at, event)| {
            // A root cut while this erase was acknowledged folds its taint already: the cut's `RootPublish` follows it.
            if let CatalogEvent::Erase(taint) = &event
                && candidate.catalog().last_erase(taint.table()).is_some_and(|erase| erase >= at)
            {
                return Ok(candidate);
            }
            candidate.step(at, &event)
        })?;
        self.head = self.head.appended(records, head, head_cut, HeadState::keeping_witness_of).ok_or_else(invalid_record)?;
        if let Some(notice) = owed { self.owed_notice = Some(Arc::new(notice.following(self.owed_notice.as_deref()))); }
        Ok(())
    }

    /// The notice the latest erase folded here owes, until a later erase replaces it.
    pub fn owed_notice(&self) -> Option<&OwedNotice> { self.owed_notice.as_deref() }
}

#[test]
fn rejected_erase_after_a_catalog_step_keeps_the_predecessor_and_notice() -> Result<()> {
    use rtdb_value::coord::Version as Position;

    let store = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(4 << 20);
    let head = HeadState::empty(rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head.clone(), memory);
    let (moment, cut) = (Timestamp(30), Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(30) });
    let next = head.clone().with_meta(Arc::new(head.meta.advance_at(cut, moment)?));
    let records = || Records::of(&crate::model::RecordOrder::check(head.cut(), 3, cut, false, moment, moment).unwrap());
    let (events, notice) = Taint::erased(Position(3), Timestamp(30),
        vec![(TableRef::new("public", "docs"), rtdb_value::id::Iid([1; 16]), 0)]);
    let mut edits = vec![(Position(1), CatalogEvent::Advance)];
    edits.extend(events.into_iter().map(|event| (Position(2), event)));
    assert!(state.install_head(records(), next.clone(), edits, notice).is_err());
    assert!(Arc::ptr_eq(state.head().catalog(), head.catalog()));
    assert!(state.owed_notice().is_none());
    assert_eq!(state.cut(), head.cut());
    state.install_head(records(), next.clone(), vec![(Position(1), CatalogEvent::Advance)], None)?;
    assert_eq!(state.head().catalog().at(), Position(1));
    assert_eq!(state.cut(), cut);
    assert!(state.install_head(records(), next, Vec::new(), None).is_err(), "the records follow an earlier cut");
    Ok(())
}

/// The place of each row `effects` erase, by the digest a reaction on that place is matched with. A row that no typed
/// storage key names has no place and wakes no reaction.
fn erased_places(effects: &[Effect], keys: &rtdb_keys::lineage::LineageKeys) -> std::collections::BTreeSet<(TableRef, rtdb_value::id::Iid)> {
    use rtdb_value::id::EntityId;

    effects.iter().filter_map(|effect| match effect {
        Effect::Erase { table, id: EntityId::Binary(key) }
        | Effect::EraseIid { table, id: EntityId::Binary(key), .. }
        | Effect::EraseVersions { table, id: EntityId::Binary(key), .. } => Some((table, rtdb_value::place::split_key(key)?.0)),
        _ => None,
    }).map(|(table, place)| (table.clone(), keys.change_place(table, place))).collect()
}

#[test]
fn an_erase_owes_the_place_digest_of_each_row_it_names() {
    use rtdb_value::{id::EntityId, place::row_key};

    let keys = rtdb_keys::memory::lineage_keys();
    let table = TableRef::new("app", "jobs");
    let id = |place: &[u8], row: &[u8]| EntityId::Binary(row_key(place, row));
    let effects = [
        Effect::Erase { table: table.clone(), id: id(b"ada", b"1") },
        Effect::EraseVersions {
            table: table.clone(), id: id(b"bob", b"2"), iid: Default::default(), versions: Vec::new(), ends_visible: true,
            kept_counts: Default::default(),
        },
        Effect::Delete { table: table.clone(), id: id(b"eve", b"3"), valid: rtdb_value::time::Interval::ALL, units: Default::default() },
    ];
    let owed = [b"ada", b"bob"].map(|place| (table.clone(), keys.change_place(&table, place)));
    assert_eq!(erased_places(&effects, &keys), owed.into());
}

/// The catalog taints a record leaves at `position`, under which files admitted before it are rewritten through the
/// merge (DEC-E8), with the notice its erase owes: every table it erases rows of and, for a custody group it revokes, the
/// revocation, which taints each file whose custody index may hold the group's protected rows, whose clear columns the
/// revocation does not destroy. `after` is the fold metadata the record leaves and `write` the rows it stages, whose
/// erase events name the subjects with the ordinals the fold orders them by. The units an erase by unit closes, its
/// marker puts, are owed too, even by an erase that reached no version: the entry is how its fork family learns them.
/// The place of each erased row is owed by its digest under `keys`, for the reviews that find stored place names.
fn taints(
    after: &DbHead, tx: &ResolvedTransact, effects: &[Effect], write: &StagedWrite, position: u64,
    keys: &rtdb_keys::lineage::LineageKeys,
) -> Result<(Vec<(rtdb_value::coord::Version, CatalogEvent)>, Option<OwedNotice>)> {
    if !write.has_erases()
        && !effects.iter().any(|effect| matches!(
            effect,
            Effect::EraseVersions { .. } | Effect::FamilyErase { .. }
        ) || matches!(
            effect,
            Effect::Put { table, .. } if table.table == "erased_units" && table.schema == "xt"
        ))
    {
        return Ok((Vec::new(), None));
    }
    let at = rtdb_value::coord::Version(position);
    let erased = write.erases()?;
    let versions = effects.iter().flat_map(|effect| match effect {
        Effect::EraseVersions { table, iid, versions, .. } => versions.iter().map(|version| (table.clone(), *iid, *version)).collect(),
        _ => Vec::new(),
    }).collect();
    let t_e = after.head().system_time;
    let (mut taints, owed) = Taint::erased(at, t_e, erased);
    let (exact, owed) = OwedNotice::with_versions(owed, at, t_e, versions);
    taints.extend(exact);
    let units = crate::record_effect::closed_by(effects).into_iter().map(|digest| digest.0).collect();
    let owed = OwedNotice::with_units(owed, at, t_e, units);
    // A fork family member's resolution owes its own entry, naming the family erase it resolves and its units.
    let resolved = effects.iter().filter_map(|effect| match effect {
        Effect::FamilyErase { issuer, position, units } => Some(((*issuer, *position), units.clone())),
        _ => None,
    }).collect();
    let owed = OwedNotice::with_resolution(owed, at, t_e, resolved);
    let owed = owed.map(|notice| notice.with_kept_totals(effects.iter().flat_map(|effect| {
        let (table, counts) = match effect {
            Effect::EraseVersions { table, kept_counts, .. } => (Some(table), Some(kept_counts)),
            _ => (None, None),
        };
        table.into_iter().zip(counts).flat_map(|(table, counts)| {
            let generation = after.table(table).map_or(0, |definition| definition.generation);
            counts.iter().map(move |count| rtdb_index::kept_total::KeptTotalIdentity {
                database: after.head().basis.database_id(), table: table.clone(),
                index: count.index.clone(), generation, projection: count.projection,
            })
        })
    }).collect()));
    let owed = owed.map(|notice| -> Result<_> {
        let ids = match &tx.receipt.adapter {
            Some(rtdb_typed::submit::Evidence::Applied { erasures, .. }) => erasures.as_slice(),
            _ => &[],
        };
        let ordinals = super::erasure_ids::ordinals(at, ids).ok_or_else(invalid_record)?;
        // Every adoption path checked the arm and its erase ordinals before staging this notice.
        // The post-commit head would also include closes from unrelated earlier decisions.
        let purged = tx.metadata.generation_floors().map(|arm| arm.purged()).unwrap_or_default();
        Ok(notice.with_erase_ordinals(ordinals).with_purged_generations(purged).with_custody_edep(tx.custody_edep())
            .with_places(erased_places(effects, keys)))
    }).transpose()?;
    Ok((taints.into_iter().map(|event| (at, event)).collect(), owed))
}

/// Everything one resolve takes besides the state it reads.
#[derive(Clone, Copy)]
pub(crate) struct Input<'a> {
    pub(crate) request: &'a GuardedWrite,
    pub(crate) position: u64,
    /// The time the grant of `position` assigned, which the decision takes as its own; `None` where no grant assigned
    /// one, and the decision assigns its time after the head's.
    pub(crate) time: Option<super::frame::GrantedTime>,
    /// The keeper-witnessed commit time recorded for the batch.
    pub(crate) census_moment: Option<Timestamp>,
    pub(crate) witnessed_lower: Option<Timestamp>,
    /// The upper bound of the keeper witness the grant was taken under: an erase is stamped at it
    /// ([`crate::time_window::erase_stamp`]).
    pub(crate) witnessed_upper: Option<Timestamp>,
    pub(crate) now: Timestamp,
    pub(crate) features: &'a [&'a str],
    pub(crate) claims: &'a dyn ClaimVerifier,
    pub(crate) authority: Option<WriteAuthority<'a>>,
    pub(crate) visibility: Option<&'a rtdb_value::labels::DecisionVisibility>,
    pub(crate) answer_replays: Option<&'a super::answer_replay::AnswerReplays>,
    pub(crate) committed_fence_head: Option<&'a DbHead>,
    pub(crate) counter_epoch: Option<rtdb_value::coord::WriterEpoch>,
    /// Locates a typed row's place name under its table (SHARD-v2 R33).
    pub(crate) typed_places: crate::typed::placer::TypedPlaces,
    /// The bound an erase's receipt stamps its legal deadline with ([`TransactState::legal_erasure_bound`]).
    pub(crate) legal_erasure_bound: std::time::Duration,
    /// The firing gate's definite verdict on a typed Submit, which replaces its judgment.
    pub(crate) firing: Option<&'a super::FiringRefusal>,
}

/// Resolves `input.request` at `head`, through `set`. A decision that missed a read reports every
/// key it missed instead of its outcome, whatever that outcome would have been.
pub(super) fn resolve(
    head: &HeadState, memory: &Arc<MemoryBudget>, adapter_receipt_retention: std::time::Duration, set: &ReadSet,
    input: Input<'_>, facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<Resolved> {
    prepare(head, memory, set, input.request.adapter_submit().map(|(_, submit)| submit), facts, |view| {
        let mut decision = super::decide::decide_request(view, input, adapter_receipt_retention)?;
        record_admission(&mut decision, input.request)?;
        Ok(decision)
    })
}

/// Commits the request's admission evidence with each application event a decision appends, and releases it with that
/// decision's receipt. A refused or event-free decision commits none. Every recorded typed decision, a refusal included,
/// takes the binding its commitment is signed with.
pub(crate) fn record_admission(decision: &mut super::decide::Decision, request: &GuardedWrite) -> Result<()> {
    let super::decide::Decision::Append { tx, .. } = decision else { return Ok(()) };
    if tx.carries_application_events() {
        tx.write_admission = request.write_admission.clone();
        tx.receipt.admission = request.write_admission.clone();
    }
    tx.receipt.decision = request.adapter.as_ref().and_then(|adapter| adapter.decision);
    tx.check_owner_sections()
}

pub(crate) fn prepare(
    head: &HeadState, memory: &Arc<MemoryBudget>, set: &ReadSet,
    submit: Option<&rtdb_typed::submit::Submit>, facts: &dyn rtdb_format::log_record::RecordFacts,
    decide: impl FnOnce(&View<'_>) -> Result<super::decide::Decision>,
) -> Result<Resolved> {
    let reads = Reads::new(set, head, facts);
    let view = View { head, cut: head_cut(head), reads: &reads };
    let result = decide(&view);
    let misses = reads.misses();
    if !misses.is_empty() || matches!(&result, Err(error) if db_writer::needs_reads(error)) {
        return Ok(Resolved::NeedReads(misses));
    }
    match result? {
        super::decide::Decision::Answer(receipt) => Ok(Resolved::Answered(receipt)),
        super::decide::Decision::NotYet { retry_after } => Ok(Resolved::NotYet { retry_after }),
        super::decide::Decision::Append { mut tx, typed_puts, typed, author } => {
            let cut = tx.receipt.timed_cut();
            if tx.adapter_frame.is_none() {
                let cancelled = super::adapter_resolve::cancelled_deadlines(&view, &tx.row_removals());
                let misses = reads.misses();
                if !misses.is_empty() {
                    return Ok(Resolved::NeedReads(misses));
                }
                tx.receipt.cancelled_deadlines = cancelled?;
            }
            // The receipt depends on every row it writes and every row its decision read: an erase covering any of them
            // redacts its body (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
            tx.bind_receipt_units(set)?;
            let mut keys = set.reaction_keys().cloned().unwrap_or_default();
            if let Some(submit) = submit.filter(|submit| submit.has_reaction_edits())
                && let Some(branch) = typed.and_then(|typed| typed.selected)
            {
                let ops = submit.selected_ops(branch).ok_or_else(invalid_record)?;
                keys.extend(ops.iter().filter_map(|op| match op {
                    rtdb_typed::submit::Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Enroll(interest)) => Some(interest),
                    _ => None,
                }));
            }
            let receipt_keys = if !head.meta.placed() && !keys.is_empty()
                && tx.effects.iter().filter_map(Effect::written_table).any(db_writer::typed_data_table)
            {
                let definitions = super::adapter_resolve::definitions(&view);
                let misses = reads.misses();
                if !misses.is_empty() {
                    return Ok(Resolved::NeedReads(misses));
                }
                let mut definitions = definitions?;
                let registry = crate::typed::cells::definitions();
                for effect in &tx.effects {
                    if let Effect::Put { table, cells, .. } = effect && *table == registry {
                        let defined = crate::typed::cells::decode_definition(cells)?;
                        definitions.insert(defined.def.table.clone(), defined);
                    }
                }
                Some(ReceiptKeys::bind(&keys, definitions)?)
            } else {
                None
            };
            let route = Route::Author {
                typed_puts: &typed_puts, publication_intent: typed.and_then(|typed| typed.publication_intent),
                receipt_keys: receipt_keys.as_ref(), author,
            };
            let judged = Judged::stage(tx, |mut tx| {
                let Staged { write, meta, sections, ended_labels } = stage_record(head, &tx, route, memory, &reads)?;
                tx.ended_labels = ended_labels;
                if sections.text_writes.is_some() || sections.text_erase.is_some() || sections.row_addresses.is_some() {
                    tx.appended = Some(sections.clone());
                }
                Ok::<_, Anomaly>((TransactionRecord::Tx(tx), write, (meta, sections)))
            });
            // The write's index entries derive from the histories of the rows it writes: one the decision did not read is
            // prefetched, and the request decides again.
            let misses = reads.misses();
            if !misses.is_empty() {
                return Ok(Resolved::NeedReads(misses));
            }
            let (judged, (meta, sections)) = judged?;
            Ok(Resolved::Decided(PreparedAppend { judged, meta, sections }))
        }
    }
}

/// How a record reaches its staging. [`stage_record`] takes everything else from the record, its predecessor and the
/// histories read there, so the two routes can differ only by what is named here.
///
/// An author's typed row is the document its put's cells encode, and its publication intent is the one its canonical request
/// retains. A replay derives both from the record. The receipt keys, the text evidence and the row addresses reach the owner
/// sections and the index, and no row of a table: an author builds them and a replay takes the ones the entry carries.
enum Route<'a> {
    Author {
        typed_puts: &'a BTreeMap<usize, rtdb_typed::model::Row>, publication_intent: Option<[u8; 32]>,
        receipt_keys: Option<&'a ReceiptKeys>, author: super::decide::author::Author,
    },
    Replay,
}

/// The rows, metadata and owner sections `tx` writes over `base`. A decision and the replay of its record both stage here.
fn stage_record(
    base: &HeadState, tx: &ResolvedTransact, route: Route<'_>, memory: &Arc<MemoryBudget>, histories: &dyn RowHistories,
) -> Result<Staged> {
    let appended = tx.appended.as_ref();
    let floor = || base.catalog().fold().read_floor();
    let (stored, typed_puts, text_erase, text_writes, row_addresses, ended_labels, floor) = match route {
        Route::Author { typed_puts, publication_intent, receipt_keys, author } => {
            author.stages(&tx.effects)?;
            (
                StoredReceipt::new(tx, publication_intent), Some(typed_puts), None, RecordTextWrites::Author,
                RecordRowAddresses::Author(receipt_keys), RecordEndedLabels::Author, floor(),
            )
        }
        // A record read from an entry stages under the history floor its definitions were decided over, and must build
        // the metadata sections that entry carries: the same definitions and hold address.
        Route::Replay => (
            StoredReceipt::of(tx)?, None, tx.text_erase(), RecordTextWrites::Carried(tx.text_writes()),
            RecordRowAddresses::Replay(appended.and_then(|sections| sections.row_addresses.as_ref())),
            RecordEndedLabels::Carried(&tx.ended_labels),
            appended.and_then(super::MetadataSections::floor).unwrap_or_else(floor),
        ),
    };
    let row = stored.row(tx.receipt_units())?;
    let record = RecordBody {
        metadata: &tx.metadata, effects: &tx.effects, write_admission: tx.write_admission.as_ref(), typed_puts,
        text_erase, text_writes, row_addresses, ended_labels, kept_owner: tx.kept_owner(), erase_by: tx.receipt.erasure,
        settles: &tx.receipt,
    };
    stage(
        base, tx.receipt.timed_cut(), tx.census_moment, record, row, floor, memory, tx.submit_frame()?, histories,
    )
}

fn needs_legacy_typed_erase(tx: &ResolvedTransact, effect: &Effect) -> bool {
    crate::text_erase::erased_epoch_place(effect).is_some_and(|(table, place)| {
        tx.text_erase().is_none_or(|evidence| evidence.has_sources() && !evidence.covers_place(table, &place))
    })
}

pub fn read_keys_for_write(
    meta: &DbHead,
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot,
    request: &GuardedWrite,
    authority: Option<WriteAuthority<'_>>,
) -> BTreeSet<ReadKey> {
    read_keys(meta, snapshot, request, authority)
}

/// The least valid time a decision of `request` at `cut` over `meta` may inspect, bounding which historical runs
/// prefetch may skip.
pub fn read_valid_from(meta: &DbHead, request: &GuardedWrite, cut: Cut) -> Timestamp {
    super::candidate::read_valid_from(meta, request, cut)
}

fn router_reads(snapshot: &rtdb_fold_persisted::snapshot::Snapshot, keys: &mut BTreeSet<ReadKey>) {
    let routers = crate::typed::routers::router_generations_table();
    if snapshot.contains_table(&routers) {
        keys.insert(whole_table(&routers));
        keys.insert(whole_table(&crate::typed::routers::router_models_table()));
    }
}

/// The keys every decision of `request` reads before it can say anything: its receipt, the rows
/// its guards and writes name, and the tables its whole-table predicates scan.
/// A written row of a placed table is read at the place its locality value gives it (SHARD-v1 §7); one whose locality
/// value the request does not name is left to the decision, which refuses it or asks for the read it keyed.
pub(super) fn read_keys(
    meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, request: &GuardedWrite, authority: Option<WriteAuthority<'_>>,
) -> BTreeSet<ReadKey> {
    let lineage_keys = snapshot.lineage_keys();
    let point = |table: &TableRef, id: &EntityId| point(lineage_keys, table, id);
    let rows = |table: &TableRef| rtdb_value::id::RowIids::new(lineage_keys.table(table), snapshot.placement(table).clone());
    let written = |table: &TableRef, id: &EntityId, locality: Option<&EntityId>| {
        rows(table).of(id, locality).map(|iid| ReadKey::Point { table: table.clone(), iid })
    };
    let mut keys = BTreeSet::new();
    let namespace = authority.map(|authority| authority.receipt_namespace);
    keys.insert(ReceiptRow::read_key_at(request.anchor, namespace, &request.key));
    for guard in request.requires.iter().chain(&request.guards) {
        match guard {
            Guard::Version { table, id, .. } => { keys.insert(point(table, id)); }
            Guard::CountAtMost { range, .. } => {
                if let (Some(at), Some(index)) = (range.valid_at, count_index(meta, range)) {
                    keys.insert(db_writer::count_key(range, index, at));
                }
            }
            Guard::Unchanged(_) => {}
        }
    }
    if let Some(adapter) = &request.adapter {
        super::adapter_resolve::read_keys(lineage_keys, &|table| snapshot.placement(table).clone(), adapter, meta, &mut keys);
        router_reads(snapshot, &mut keys);
        for table in adapter.submit.tables() {
            constrained(meta, &table.table_ref(), &mut keys);
        }
    }
    for branch in [&request.then, &request.otherwise] {
        for effect in &branch.catalog {
            match effect {
                CatalogEffect::Declare {
                    table,
                    change: Declaration::Schema(_)
                        | Declaration::Index(_)
                        | Declaration::SideIndex(_)
                        | Declaration::DropIndex(_)
                        | Declaration::Visibility(_)
                        | Declaration::Place(_),
                } => {
                    keys.insert(whole_table(table));
                }
                CatalogEffect::Declare { .. } => {}
            }
        }
        for effect in &branch.rows {
            match effect {
                RowEffect::Put { table, rows: put, .. } => {
                    let column = rows(table).locality_column().map(str::to_owned);
                    keys.extend(put.iter().filter_map(|row| {
                        let locality = column.as_deref().and_then(|column| match row.cells.get(column) {
                            Some(Cell::Value(value)) => value.owned_entity_id().ok(),
                            _ => None,
                        });
                        written(table, &row.id, locality.as_ref())
                    }));
                    for row in put {
                        if let Some(Cell::Value(units)) = row.cells.get(rtdb_typed::model::UNITS) {
                            keys.extend(unit_markers(lineage_keys, Some(units)));
                        }
                    }
                    constrained(meta, table, &mut keys);
                }
                RowEffect::Delete { table, ids, .. } | RowEffect::Erase { table, ids, .. } => {
                    keys.extend(ids.iter().filter_map(|id| written(table, id, None)));
                    constrained(meta, table, &mut keys);
                }
                RowEffect::ErasePlaced { table, rows: erased, .. } | RowEffect::DeletePlaced { table, rows: erased, .. } => {
                    keys.extend(erased.iter().filter_map(|row| written(table, &row.id, Some(&row.locality))));
                    constrained(meta, table, &mut keys);
                }
            }
        }
    }
    keys
}

/// The marker reads of the units a put's `_units` cell names, which the erased-unit rule reads
/// ([`rtdb_typed::erase::check_units`]).
fn unit_markers<'k>(lineage_keys: &'k rtdb_keys::lineage::LineageKeys, units: Option<&Value>) -> impl Iterator<Item = ReadKey> + 'k {
    crate::erased_units::row_units(units).into_iter()
        .map(move |unit| point(lineage_keys, &crate::erased_units::marker_table(), &crate::erased_units::marker_id(&unit)))
}

/// A range constraint is a count; a grouped one is the fold's own count, read from the metadata.
fn constrained(meta: &DbHead, table: &TableRef, keys: &mut BTreeSet<ReadKey>) {
    let Some(definition) = meta.table(table) else { return; };
    for range in definition.constraints.values() {
        if let (Some(at), Some(index)) = (range.valid_at, count_index(meta, range)) {
            keys.insert(db_writer::count_key(range, index, at));
        }
    }
}

pub(super) fn checked_count_index<'m>(meta: &'m DbHead, range: &CountRange) -> Result<&'m IndexDefinition> {
    let (table, index) = meta.table(&range.table).and_then(|table| Some((table, table.indexes.get(&range.index)?)))
        .ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "Count guard names an unknown index"))?;
    range.check(index, &table.schema)?;
    Ok(index)
}

fn count_index<'m>(meta: &'m DbHead, range: &CountRange) -> Option<&'m IndexDefinition> {
    meta.table(&range.table)?.indexes.get(&range.index)
}
