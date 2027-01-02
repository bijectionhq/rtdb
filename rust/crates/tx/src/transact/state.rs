//! `TransactState`: decisions over a [`HeadState`] and a prefetched [`ReadSet`]
//! (`dev/doc/bounded-writer-cutover.md` §2.7).

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{Admission, CatalogEvent, Erase, ErasedRows, OwedErase, OwedNotice, Taint};
use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_core::temporal::time_map::receipts_table_ref;
use rtdb_fold_persisted::{census::{CountedChange, RowSize}, live::{IndexBatch, StagedWrite}};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::coord::TimedCut as Cut;
use rtdb_storage_encoding::id::{Iid, Locality, PlacementClass, locality};
use rtdb_storage_encoding::index_key::split_ordered_component_cow;
use rtdb_storage_encoding::{ordered::StructFields, value::Value};

use crate::{record_effect::Effect, typed::derive::RowHistories};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rebind_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state_w47_step;
use state_w41_step::{keeps_grant, stands_on};

use super::checked::{Appendable, Checked, unrecordable};
use super::cut_step::{CutSource, claim_source, recorded_time};
use super::entry::SharedSections;
use super::held::{Held, Records};
use super::judged::Judged;
use super::one_step::{GroupChange, RecordChange};
use super::state_step;
use crate::index_derive::EpochRows;
use crate::text_place_step::{self, Asked, rows_to_read};
use super::db_writer::{
    DbHead, HeadState, ReceiptRow, Reads, RecordBody, RecordEndedLabels, RecordRowAddresses, RecordTextWrites, Staged,
    Version, head_cut, history_read, row_read, shown_read, stage, whole_table,
};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch, replay_admission};
use super::*;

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

struct PreparedAppendInner {
    judged: Judged<TransactionRecord, Arc<StagedWrite>>,
    /// The metadata once the record publishes.
    meta: Arc<DbHead>,
    /// The owner sections of the record's metadata, as its staged write built them.
    sections: SharedSections,
    looked_up: super::receipts::LookedUp,
    /// The strict check of the record, over the head it follows.
    _appendable: Appendable,
}

/// One decision ready to append: its record with the rows staged from it, which no caller can take apart and rejoin.
pub struct PreparedAppend(Box<PreparedAppendInner>);

/// A resolver-certified batch (ordinary single-table put/delete or standard typed adapter submit) and its ledger entry.
/// No decision or catalog lookup is needed to apply the captured census events to a later compatible head.
pub struct RebindableAppend {
    prepared: PreparedAppend,
    footprint: rtdb_fold_persisted::persisted::ReadFootprint,
    /// Data tables whose L0 backlog weighs on admission (`WriteView::admit_prepared`).
    tables: Vec<TableRef>,
    kind: RebindableKind,
    snapshot_cut: Cut,
    original_request: Arc<GuardedWrite>,
    canonical_len: usize,
    _payload: Arc<rtdb_budget::memory::MemoryReservation>,
}

struct MeasuredCensusRow {
    iid: rtdb_storage_encoding::id::Iid,
    ordinal: u64,
    valid_time: Interval,
    change: MeasuredCensusChange,
}

enum MeasuredCensusChange {
    Counted(CountedChange),
    /// The put of a row whose key holds the position of the decision at `pos_offset`.
    OfPosition { key: Vec<u8>, size: RowSize, pos_offset: usize },
}

/// Measure the same physical cells as the live census fold.
fn measure_rebind_rows(
    table: &TableRef, definition: Option<&BranchTable>, batch: &IndexBatch, offsets: Option<&[usize]>,
) -> Result<Option<Vec<MeasuredCensusRow>>> {
    use rtdb_fold_persisted::census::{measure_compact_batch_put, measure_event_batch_put};
    use rebind_step::CensusAction;

    let mut rows = Vec::with_capacity(batch.len());
    for (row, header) in batch.headers().iter().enumerate() {
        let Some(pos) = header.position else { return Ok(None) };
        let change = match rebind_step::census_action(header.op) {
            None => return Ok(None),
            Some(CensusAction::CountDelete) => MeasuredCensusChange::Counted(CountedChange::Delete),
            Some(CensusAction::MeasurePut) => {
                let size = if batch.is_compact() {
                    measure_compact_batch_put(batch, row, table, definition)?
                } else {
                    measure_event_batch_put(batch.view(), batch.put_field_types(), row, table, definition)?
                };
                if let Some(offsets) = offsets {
                    let Some(&pos_offset) = offsets.get(row) else { return Ok(None) };
                    let Some(key) = batch.put_binary_cell(row, "_id")? else { return Ok(None) };
                    MeasuredCensusChange::OfPosition { key: key.to_vec(), size, pos_offset }
                } else {
                    MeasuredCensusChange::Counted(CountedChange::Put(size))
                }
            }
        };
        rows.push(MeasuredCensusRow { iid: header.iid, ordinal: pos.ordinal, valid_time: header.valid_time, change });
    }
    Ok(Some(rows))
}

enum RebindableKind {
    Plain {
        table: TableRef,
        table_id: rtdb_storage_encoding::id::Iid,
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
    table_id: rtdb_storage_encoding::id::Iid,
    rebind: AdapterTableRebind,
    rows: Vec<MeasuredCensusRow>,
}

struct SplitSubmitFrame {
    /// Pre-encoded field 1 (`database_id`), immutable across order rebinding.
    field1: Vec<u8>,
    /// Pre-encoded fields 7..=20 (principal, retry_key, fingerprint, outcome, metadata_digest), immutable across order rebinding.
    middle: Vec<u8>,
}

impl SplitSubmitFrame {
    fn from_proto(mut frame: rtdb_tx_contract::proto::SubmitFrame) -> Self {
        use prost::Message as _;
        let head = rtdb_tx_contract::proto::SubmitFrame {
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
        let mut order_head = rtdb_tx_contract::proto::SubmitFrame::default();
        let mut order_tail = rtdb_tx_contract::proto::SubmitFrame::default();
        fields.write_head(&mut order_head);
        fields.write_tail(&mut order_tail);
        let mut frame = Vec::with_capacity(self.field1.len() + order_head.encoded_len() + self.middle.len() + order_tail.encoded_len());
        frame.extend_from_slice(&self.field1);
        order_head.encode_raw(&mut frame);
        frame.extend_from_slice(&self.middle);
        order_tail.encode_raw(&mut frame);
        frame
    }
}

#[test]
fn rebound_order_surrounds_the_original_fields_in_canonical_wire_order() {
    use prost::Message as _;
    use rtdb_storage_encoding::coord::Version;
    let mut frame = rtdb_tx_contract::proto::SubmitFrame {
        database_id: Some(vec![1; 32]), predecessor_position: Some(0), position: Some(1),
        principal: Some(vec![2; 32]), fingerprint: Some(vec![3; 32]), retry_key: Some(vec![4; 16]),
        system_time_hint: Some(90), metadata_digest: Some(vec![5; 32]),
        ..Default::default()
    };
    let split = SplitSubmitFrame::from_proto(frame.clone());
    for pos in [1, 128, 16_384] {
        let head = Cut { basis: Basis::new([1; 16], pos - 1), system_time: Timestamp(10) };
        let grant = GrantedTime {
            predecessor: head.predecessor_time(), request: crate::system_time::TimeReq::Observed(20), lead: None,
        };
        let order = grant.rebound(head, Version(pos), Timestamp(19), Timestamp(10), None).unwrap().unwrap();
        order.fields().write_head(&mut frame);
        order.fields().write_tail(&mut frame);
        assert_eq!(split.encode_rebound(order), frame.encode_to_vec());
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

use rebind_eligibility::{
    adapter_submit_before_bound, batch_column_types_unchanged, check_adapter_rebind_envelope,
    collect_adapter_referenced_tables, plain_rebind_payload_bytes,
    plain_table_def_rebindable, rebindable_adapter_frame, same_rebindable_request,
};

type ReferencedTables<'a> = BTreeSet<&'a rtdb_schema::model::TableName>;

mod rebind_eligibility {
    use super::*;

    fn adapter_publication_plain(adapter: &AdapterSubmission) -> bool {
        rebind_step::plain_publication(
            adapter.publication_manifest.is_none(),
            adapter.publication_intent.is_none(),
            adapter.publication_settlement.is_none(),
            adapter.publication_live_until.is_none(),
        )
    }

    fn adapter_staged_and_witnesses_plain(adapter: &AdapterSubmission) -> bool {
        rebind_step::plain_evidence(
            adapter.staged_unchanged.is_empty(),
            adapter.staged_absent.is_empty(),
            adapter.witnesses.is_empty(),
            adapter.answers.is_empty(),
        )
    }

    fn is_plain_adapter_submission(adapter: &AdapterSubmission) -> bool {
        let plain = state_step::plain_adapter_options(
            adapter.span.is_none(),
            adapter.expected_incarnation.is_none() && adapter.counter_actor.is_none(), adapter.work.is_none(), adapter_publication_plain(adapter),
        );
        let guards = state_step::plain_adapter_guards(
            adapter_staged_and_witnesses_plain(adapter),
            rebind_step::plain_turn(adapter.turn.attempt.is_none(), adapter.closed_ancestors),
        );
        plain && guards
    }

    fn same_guard(left: &Guard, right: &Guard) -> bool {
        match (left, right) {
            (Guard::Unchanged(a), Guard::Unchanged(b)) => a == b,
            (
                Guard::Version { table: t1, id: i1, valid_at: v1, expect: e1 },
                Guard::Version { table: t2, id: i2, valid_at: v2, expect: e2 },
            ) => rebind_step::same_version_guard(t1 == t2, i1 == i2, v1 == v2, e1 == e2),
            _ => false,
        }
    }

    fn same_cell(left: &Cell, right: &Cell) -> bool {
        match (left, right) {
            (Cell::Value(a), Cell::Value(b)) => a.is_same(b),
            (Cell::TxTime, Cell::TxTime) | (Cell::TxBasis, Cell::TxBasis) => true,
            (Cell::Value(_), Cell::TxTime | Cell::TxBasis) | (Cell::TxTime | Cell::TxBasis, Cell::Value(_))
            | (Cell::TxTime, Cell::TxBasis) | (Cell::TxBasis, Cell::TxTime) => false,
        }
    }

    fn same_row(left: &Row, right: &Row) -> bool {
        rebind_step::same_row_shape(left.id == right.id, left.valid == right.valid, left.cells.len() == right.cells.len())
            && left.cells.iter().zip(right.cells.iter()).all(|((ka, ca), (kb, cb))| ka == kb && same_cell(ca, cb))
    }

    fn same_guard_slices(left: &[Guard], right: &[Guard]) -> bool {
        left.len() == right.len() && left.iter().zip(right).all(|(a, b)| same_guard(a, b))
    }

    fn same_rebindable_adapter_body(left: &GuardedWrite, right: &GuardedWrite, a: &AdapterSubmission, b: &AdapterSubmission) -> bool {
        rebind_step::plain_pair(left.then.rows.is_empty(), right.then.rows.is_empty(), is_plain_adapter_submission(a), is_plain_adapter_submission(b))
            && rebind_step::adapter_identity(
                a.principal == b.principal, a.visibility == b.visibility,
                std::ptr::eq(&a.submit, &b.submit) || a.submit == b.submit,
            )
    }

    fn same_put_rows(same_table: bool, left: &[Row], right: &[Row]) -> bool {
        rebind_step::put_shape(same_table, left.len() == right.len())
            && left.iter().zip(right).all(|(a, b)| same_row(a, b))
    }

    fn same_rebindable_plain_body(left: &[RowEffect], right: &[RowEffect]) -> bool {
        match (left, right) {
            (
                [RowEffect::Put { table: t1, rows: r1, if_absent: false }],
                [RowEffect::Put { table: t2, rows: r2, if_absent: false }],
            ) => same_put_rows(t1 == t2, r1, r2),
            (
                [RowEffect::Delete { table: t1, ids: i1, valid: v1 }],
                [RowEffect::Delete { table: t2, ids: i2, valid: v2 }],
            ) => rebind_step::same_delete(t1 == t2, v1 == v2, i1 == i2),
            _ => false,
        }
    }

    pub(super) fn same_rebindable_request(left: &GuardedWrite, right: &GuardedWrite) -> bool {
        if !same_request_envelope(left, right) { return false; }
        match (&left.adapter, &right.adapter) {
            (Some(a), Some(b)) => same_rebindable_adapter_body(left, right, a, b),
            (None, None) => same_rebindable_plain_body(left.then.rows.as_slice(), right.then.rows.as_slice()),
            (None, Some(_)) | (Some(_), None) => false,
        }
    }

    fn same_request_envelope(left: &GuardedWrite, right: &GuardedWrite) -> bool {
        let header_ok = state_step::rebindable_header_matches(
            left.key == right.key, left.require == right.require, left.window == right.window,
            left.anchor == right.anchor, left.request_digest == right.request_digest,
        );
        let arms_ok = state_step::rebindable_arms_shape_matches(
            left.otherwise.is_empty() && right.otherwise.is_empty(),
            left.then.catalog.is_empty() && right.then.catalog.is_empty(),
            same_guard_slices(&left.guards, &right.guards),
            same_guard_slices(&left.requires, &right.requires),
        );
        header_ok && arms_ok
    }

    pub(super) fn plain_table_def_rebindable(definition: Option<&BranchTable>) -> bool {
        definition.is_none_or(|def| {
            def.visibility.is_none()
                && rebind_step::plain_definition(
                    !def.dropped,
                    def.ttl_micros.is_none(),
                    def.indexes.is_empty(),
                    def.side_indexes.is_empty(),
                    def.primary_key.is_empty(),
                    def.constraints.is_empty(),
                    def.grouped_constraints.is_empty(),
                )
        })
    }

    pub(super) fn batch_column_types_unchanged(head: &HeadState, table: &TableRef, batch: &IndexBatch) -> bool {
        if batch.put_types().is_empty() { return true; }
        let existing = head.snapshot().column_types_for(table, batch.put_types().keys().cloned());
        !batch.put_types().iter().any(|(name, ty)| existing.get(name).is_none_or(|old| old != ty && old.join(ty) != *old))
    }

    pub(super) fn plain_rebind_payload_bytes(tx: &ResolvedTransact, canonical_len: usize) -> Result<usize> {
        let mut bytes = canonical_len.saturating_add(tx.receipt.key.as_bytes().len());
        for effect in &tx.effects {
            if let Effect::Put { cells, .. } = effect {
                bytes = bytes.saturating_add(Value::document_retained_bytes(cells)?.saturating_mul(2));
            }
        }
        Ok(bytes)
    }

    fn adapter_request_plain(request: &GuardedWrite) -> bool {
        rebind_step::plain_request(
            request.require.is_empty(),
            request.guards.is_empty(),
            request.requires.is_empty(),
            request.then.is_empty(),
            request.otherwise.is_empty(),
        )
    }

    fn adapter_tx_plain(tx: &ResolvedTransact) -> bool {
        rebind_step::plain_transaction(
            tx.metadata.is_empty(),
            tx.dated_units.is_empty(),
            tx.receipt_namespace.is_none(),
        )
    }

    fn adapter_write_plain(write: &StagedWrite, head: &HeadState) -> bool {
        rebind_step::plain_write(
            !write.registers_tables(head.snapshot().table_catalog()),
            !write.renews_tables(),
            write.index_changes().is_empty(),
            write.automatic_expiries().is_empty(),
        )
    }

    pub(super) fn check_adapter_rebind_envelope(
        prepared: &PreparedAppend, request: &GuardedWrite, head: &HeadState, adapter: &AdapterSubmission,
    ) -> bool {
        let write = prepared.write();
        let TransactionRecord::Tx(tx) = prepared.record();
        let receipt = &tx.receipt;
        let head_ok = state_step::adapter_head_rebind_eligible(
            head.meta.placed(), is_plain_adapter_submission(adapter), request.anchor == Place::Home,
            request.window == Window::default(), adapter_request_plain(request),
        );
        let receipt_ok = state_step::adapter_receipt_rebind_eligible(
            matches!(receipt.outcome, Outcome::Then), receipt.replayed, receipt.erasure.is_none(),
            matches!(receipt.adapter, Some(rtdb_submit::submit::Evidence::Applied { .. })),
            receipt.reservation_guard.is_none(),
        );
        let tx_ok = state_step::adapter_tx_write_rebind_eligible(
            adapter_tx_plain(tx), prepared.0.sections.only_addresses(), adapter_write_plain(write, head),
        );
        rebind_step::adapter_envelope(head_ok, receipt_ok, tx_ok)
    }

    pub(super) fn adapter_submit_before_bound(submit: &rtdb_submit::submit::Submit) -> Option<Option<Timestamp>> {
        use rtdb_submit::submit::HistoryWindow;
        let before = match submit.within {
            None => None,
            Some(HistoryWindow::Before(before)) => Some(before),
            Some(HistoryWindow::NotBefore(_) | HistoryWindow::Between { .. }) => return None,
        };
        let no_sweeps = adapter_submit_no_sweeps(submit);
        let ok = state_step::adapter_submit_rebind_eligible(
            !submit.erases(), !submit.sets_global(), no_sweeps,
        );
        ok.then_some(before)
    }

    fn adapter_submit_no_sweeps(submit: &rtdb_submit::submit::Submit) -> bool {
        rebind_step::no_maintenance(
            submit.names_sweep().is_none(),
            submit.names_bound_reclaim().is_none(),
            submit.names_bound_seed().is_none(),
            submit.names_index_activation().is_none(),
        )
    }

    fn check_rebindable_typed_guard<'a>(
        guard: &'a rtdb_submit::submit::Guard, tables: &mut ReferencedTables<'a>, bases: &mut Vec<u64>,
    ) -> bool {
        use rtdb_submit::submit::Guard as TypedGuard;
        match guard {
            TypedGuard::Absent { predicate } if !predicate.has_membership() => { tables.insert(&predicate.table); true }
            TypedGuard::Unchanged { predicate, since } if !predicate.has_membership() => {
                tables.insert(&predicate.table);
                if bases.last() != Some(since) { bases.push(*since); }
                true
            }
            _ => false,
        }
    }

    fn rebindable_put_row_plain(table: &rtdb_schema::model::TableName, row: &rtdb_submit::submit::PutRow) -> bool {
        use rtdb_submit::submit::Term;
        rebind_step::plain_put(
            rtdb_bounds::bound::is_bound_table(table), row.valid_from.is_none(), row.valid_to.is_none(), row.expires.is_none(),
        )
            && row.columns.values().all(|term| matches!(term, Term::Value(_)))
    }

    fn rebindable_delete_plain(table: &rtdb_schema::model::TableName, units: &BTreeSet<Vec<u8>>) -> bool {
        rebind_step::plain_delete(rtdb_bounds::bound::is_bound_table(table), units.is_empty())
    }

    fn check_rebindable_mutation<'a>(
        op: &'a rtdb_submit::submit::Mutation, tables: &mut ReferencedTables<'a>,
    ) -> bool {
        let Some((table, eligible)) = mutation_target(op) else { return false };
        if !eligible { return false; }
        tables.insert(table);
        true
    }

    fn mutation_target(op: &rtdb_submit::submit::Mutation) -> Option<(&rtdb_schema::model::TableName, bool)> {
        use rtdb_submit::submit::Mutation;
        match op {
            Mutation::Put { table, row } => Some((table, rebindable_put_row_plain(table, row))),
            Mutation::Delete { table, units, .. } => Some((table, rebindable_delete_plain(table, units))),
            Mutation::AtomicAdd(add) => Some((&add.table, !rtdb_bounds::bound::is_bound_table(&add.table))),
            Mutation::InstantSeries(_) | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::ActivateIndexStage(_)
            | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_)
            | Mutation::SeedBound(_) | Mutation::Retract { .. } | Mutation::RequireUnique(_) | Mutation::DefineWithCoverage { .. }
            | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => None,
        }
    }

    pub(super) fn collect_adapter_referenced_tables(
        submit: &rtdb_submit::submit::Submit,
    ) -> Option<(ReferencedTables<'_>, Vec<u64>)> {
        let mut tables = BTreeSet::new();
        let mut bases = Vec::new();
        if !submit.guards.iter().all(|g| check_rebindable_typed_guard(g, &mut tables, &mut bases)) { return None; }
        let mutations = submit.all_ops().all(|op| check_rebindable_mutation(op, &mut tables));
        rebind_step::referenced_tables(mutations, tables.is_empty()).then_some((tables, bases))
    }

    fn adapter_frame_write_rebindable(
        fw: &rtdb_submit::submit::Write, referenced_tables: &ReferencedTables<'_>,
    ) -> bool {
        use rtdb_schema::model::ValidTime as TypedValidTime;
        use rtdb_submit::submit::{DeleteValidTime, Write as TypedWrite};
        match fw {
            TypedWrite::Put { table, row } => rebind_step::frame_put(
                row.valid == TypedValidTime::ALWAYS, row.expires.is_none(), referenced_tables.contains(table),
            ),
            TypedWrite::Delete { table, valid: DeleteValidTime::All, .. } => referenced_tables.contains(table),
            _ => false,
        }
    }

    fn adapter_frame_outcome_writes(frame: &crate::adapter::SubmitFrame) -> Option<&[rtdb_submit::submit::Write]> {
        use rtdb_submit::submit::BatchOutcome;
        let BatchOutcome::Writes { writes, erasures, .. } = frame.outcome() else {
            return None;
        };
        let clean = rebind_step::clean_outcome(
            !writes.is_empty(), erasures.is_empty(),
        );
        clean.then_some(writes.as_slice())
    }

    pub(super) fn rebindable_adapter_frame<'a>(
        tx: &'a ResolvedTransact, referenced_tables: &ReferencedTables<'_>,
    ) -> Result<Option<(SplitSubmitFrame, &'a [rtdb_submit::submit::Write], usize)>> {
        let (Some(frame), Some(frame_bytes)) = (tx.submit_frame()?, tx.adapter_frame.as_deref()) else { return Ok(None) };
        let Some(writes) = adapter_frame_outcome_writes(frame) else { return Ok(None) };
        if !writes.iter().all(|fw| adapter_frame_write_rebindable(fw, referenced_tables)) { return Ok(None); }
        let Ok(proto_frame) = rtdb_tx_contract::proto::SubmitFrame::decode(frame_bytes) else { return Ok(None) };
        Ok(Some((SplitSubmitFrame::from_proto(proto_frame), writes, frame_bytes.len())))
    }

    #[test]
    fn rebind_planning_borrows_guard_and_mutation_names_and_keeps_each_change_of_basis() {
        use rtdb_read::filter::{Predicate, ValidSelect};
        use rtdb_schema::model::{PrimaryKey, TableName};
        use rtdb_submit::submit::{Guard, Mutation, Submit};
        let guards = [1, 1, 2, 1].map(|since| Guard::Unchanged {
            since,
            predicate: Predicate {
                table: TableName::new("app", "grants").unwrap(), partition_in: [vec![1]].into(),
                partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter: None,
            },
        });
        let mut submit = Submit {
            blinding: None, database_id: [1; 32], retry_key: RetryIdentity::perpetual([7; 16]).unwrap(),
            guards: guards.into(), within: None,
            ops: vec![Mutation::Delete {
                table: TableName::new("app", "records").unwrap(),
                key: PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: BTreeSet::new(),
            }],
        };
        let (tables, bases) = collect_adapter_referenced_tables(&submit).unwrap();
        assert_eq!(bases, [1, 2, 1]);
        assert_eq!(tables.len(), 2);
        let [Mutation::Delete { table, .. }] = submit.ops.as_slice() else { unreachable!() };
        assert!(std::ptr::eq(*tables.get(table).unwrap(), table));
        assert!(submit.guards.iter().any(|g| matches!(g, Guard::Unchanged { predicate, .. }
            if std::ptr::eq(*tables.get(&predicate.table).unwrap(), &predicate.table))));
        drop(tables);
        submit.guards.push(Guard::Witnessed { sealed: Vec::new() });
        assert!(collect_adapter_referenced_tables(&submit).is_none());
    }

    #[test]
    fn rebind_uses_the_writes_owned_by_the_open_frame() {
        use rtdb_storage_encoding::coord::{LogCut, LogId, Version};
        use rtdb_submit::submit::{BatchOutcome, DeleteValidTime, Head, Write};
        let writes = vec![Write::Delete {
            table: rtdb_schema::model::TableName::new("app", "records").unwrap(),
            key: rtdb_storage_encoding::row_key::row_key(b"place", b"id"), units: BTreeSet::new(), valid: DeleteValidTime::All,
        }];
        let original = writes.as_ptr();
        let frame = crate::adapter::SubmitFrame::ordered(
            Head { cut: LogCut { log: LogId::from_bytes([1; 32]), through: Version(1) }, time: Some(Timestamp(10)) },
            Version(2), Timestamp(20), Timestamp(20), [2; 32], RetryIdentity::perpetual([7; 16]).unwrap(), [3; 32], Vec::new(),
            BatchOutcome::Writes { writes, adds: Vec::new(), erasures: Vec::new(), rows_owed: 0 },
        );
        assert_eq!(adapter_frame_outcome_writes(&frame).unwrap().as_ptr(), original);
    }
}

struct AdapterTableSets {
    allowed_sections: BTreeSet<rtdb_index::section::SectionKey>,
    sliced_sections: BTreeSet<rtdb_index::section::SectionKey>,
    data: BTreeSet<TableRef>,
    index: BTreeSet<TableRef>,
    changes: BTreeSet<TableRef>,
}

fn adapter_meta_def_plain(head: &HeadState, table_ref: &TableRef) -> bool {
    head.meta.table(table_ref).is_none_or(|meta_def| {
        rebind_step::plain_definition(
            !meta_def.dropped,
            meta_def.ttl_micros.is_none(),
            meta_def.indexes.is_empty(),
            meta_def.side_indexes.is_empty(),
            meta_def.primary_key.is_empty(),
            meta_def.constraints.is_empty(),
            meta_def.grouped_constraints.is_empty(),
        )
    })
}

fn adapter_indexes_rebindable(indexes: &[rtdb_schema::model::IndexDef]) -> bool {
    use rtdb_schema::model::IndexKind;
    indexes.iter().all(|index| matches!(&index.kind, IndexKind::Ordered { .. } | IndexKind::Total { bound: None, .. }))
}

fn add_adapter_table_to_sets(
    name: &rtdb_schema::model::TableName, defined: &rtdb_schema::model::Defined, head: &HeadState,
    old_time: Timestamp, sets: &mut AdapterTableSets,
) -> bool {
    use rtdb_typed_index::seek::Index as TypedIndex;
    let (def, table_ref) = (&defined.def, name.table_ref());
    let eligible = state_step::adapter_table_def_rebind_eligible(
        def.valid_time(), def.expires, def.partition_by.is_some(), defined.staged.is_empty(),
    );
    if !rebind_step::table_rebindable(eligible, adapter_indexes_rebindable(&def.indexes), adapter_meta_def_plain(head, &table_ref)) {
        return false;
    }
    let generation = head.meta.table(&table_ref).map_or(0, |meta_def| meta_def.generation);
    add_adapter_sections(sets, &table_ref, defined, generation, old_time);
    sets.data.insert(table_ref);
    sets.index.insert(TypedIndex::Places.of(name));
    sets.index.insert(TypedIndex::Units.of(name));
    sets.changes.insert(TypedIndex::Changes.of(name));
    true
}

fn add_adapter_sections(
    sets: &mut AdapterTableSets, table_ref: &TableRef, defined: &rtdb_schema::model::Defined, generation: u64, old_time: Timestamp,
) {
    sets.allowed_sections.insert(rtdb_index::occupancy::key(table_ref.clone()));
    for target in rtdb_typed_index::index_projection::index_targets(defined, generation, old_time.0) {
        if rtdb_index::derive::carries_valid_slices(&target.projection) { sets.sliced_sections.insert(target.key.clone()); }
        sets.allowed_sections.insert(target.key);
    }
}

fn collect_adapter_table_sets(
    referenced_tables: &ReferencedTables<'_>, head: &HeadState, reads: &ReadSet, old_time: Timestamp,
) -> Option<AdapterTableSets> {
    let view_reads = Reads::new(reads, head);
    let view = View { head, cut: head.cut(), reads: &view_reads };
    let Ok(definitions) = super::adapter_resolve::definitions_arc(&view) else { return None };
    let mut sets = AdapterTableSets {
        allowed_sections: BTreeSet::new(), sliced_sections: BTreeSet::new(),
        data: BTreeSet::new(), index: BTreeSet::new(), changes: BTreeSet::new(),
    };
    for &name in referenced_tables {
        let defined = definitions.get(name)?;
        if !add_adapter_table_to_sets(name, defined, head, old_time, &mut sets) { return None; }
    }
    Some(sets)
}

fn adapter_index_delta_valid(
    write: &StagedWrite, sets: &AdapterTableSets, old_pos: u64, old_time: Timestamp,
) -> bool {
    let old = rtdb_index::moved_entry::Stamp { position: old_pos, time: old_time.0 };
    write.index().iter().all(|(section_key, entries)| {
        sets.allowed_sections.contains(section_key)
            && entries.iter().all(|entry| entry.carries(old, sets.sliced_sections.contains(section_key)))
    })
}

/// The frame, staged rows and effects must name the same change postings, once each.
struct RebindPostings<'a> {
    position: [u8; 8],
    rows: Vec<ExpectedChange<'a>>,
}

struct ExpectedChange<'a> {
    table: &'a rtdb_schema::model::TableName,
    place: std::borrow::Cow<'a, [u8]>,
    id: &'a [u8],
    progress: ChangeProgress,
}

use rebind_step::{ChangeProgress, PostingCopy};

impl ExpectedChange<'_> {
    fn address(&self) -> (&str, &str, &[u8], &[u8]) {
        (&self.table.schema, &self.table.name, &self.place, self.id)
    }
}

impl<'a> RebindPostings<'a> {
    fn of(writes: &'a [rtdb_submit::submit::Write], old_pos: u64) -> Option<Self> {
        use rtdb_submit::submit::Write;
        let mut rows = Vec::with_capacity(writes.len());
        for write in writes {
            let (table, place, id) = match write {
                Write::Put { table, row } => (table, std::borrow::Cow::Borrowed(row.key.prefix.as_slice()), row.key.suffix.as_slice()),
                Write::Delete { table, key, .. } => {
                    let (place, id) = split_ordered_component_cow(key)?;
                    (table, place, id)
                }
                Write::InstantSeries(_) | Write::Define { .. } | Write::Drop(_) | Write::EndExpiries { .. }
                | Write::FoldExpired { .. } | Write::Erase { .. } | Write::SetGlobal { .. } => return None,
            };
            rows.push(ExpectedChange { table, place, id, progress: ChangeProgress::Expected });
        }
        rows.sort_unstable_by(|a, b| a.address().cmp(&b.address()));
        if rows.windows(2).any(|pair| matches!(pair, [a, b] if a.address() == b.address())) { return None; }
        Some(Self { position: old_pos.to_be_bytes(), rows })
    }

    /// The posting inserts the old position between the ordered place and the opaque row id.
    fn posting(&mut self, table: &TableRef, posting: &[u8], key: &[u8]) -> Option<(&mut ChangeProgress, usize)> {
        let (name, suffix) = table.table.rsplit_once('$')?;
        if suffix != rtdb_typed_index::seek::Index::Changes.suffix() { return None; }
        let (place, id) = split_ordered_component_cow(key)?;
        let offset = key.len().checked_sub(id.len())?;
        if posting.strip_prefix(key.get(..offset)?)?.strip_prefix(self.position.as_slice())? != id { return None; }
        let address = (table.schema.as_str(), name, place.as_ref(), id);
        let index = self.rows.binary_search_by(|row| row.address().cmp(&address)).ok()?;
        Some((&mut self.rows.get_mut(index)?.progress, offset))
    }

    fn staged(&mut self, table: &TableRef, posting: &[u8], key: &[u8]) -> Option<usize> {
        let (progress, offset) = self.posting(table, posting, key)?;
        *progress = rebind_step::advance_posting(*progress, PostingCopy::Row)?;
        Some(offset)
    }

    fn recorded(&mut self, table: &TableRef, cells: &StructFields<Value>) -> Option<usize> {
        let Value::Binary(posting) = cells.get("_id")? else { return None };
        let Value::Binary(key) = cells.get(rtdb_typed_index::seek::ROW_CELL)? else { return None };
        let (progress, offset) = self.posting(table, posting, key)?;
        *progress = rebind_step::advance_posting(*progress, PostingCopy::Effect)?;
        Some(offset)
    }

    fn consumed(&self) -> bool {
        rebind_step::changes_consumed(
            self.rows.iter().all(|row| !matches!(row.progress, ChangeProgress::Expected)),
            self.rows.iter().all(|row| matches!(row.progress, ChangeProgress::Recorded)),
        )
    }
}

#[test]
fn change_postings_require_one_staged_row_and_one_effect_at_the_original_position() {
    use rtdb_schema::model::{PrimaryKey, Row, TableName, ValidTime};
    use rtdb_storage_encoding::row_key::row_key;
    use rtdb_submit::submit::{DeleteValidTime, Write};
    use rtdb_typed_index::seek::{Index, ROW_CELL, changes_key};
    let name = TableName::new("app", "records").unwrap();
    let changes = Index::Changes.of(&name);
    let id = b"\0id";
    let put = Write::Put {
        table: name.clone(),
        row: Row {
            key: PrimaryKey { prefix: b"a".to_vec(), suffix: id.to_vec() },
            units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None, columns: BTreeMap::new(),
        },
    };
    let delete = |place: &[u8]| Write::Delete {
        table: name.clone(), key: row_key(place, id), valid: DeleteValidTime::All, units: BTreeSet::new(),
    };
    let cells = |place: &[u8], at: u64| StructFields::from([
        ("_id".into(), Value::Binary(changes_key(place, at, id))),
        (ROW_CELL.into(), Value::Binary(row_key(place, id))),
    ]);
    assert!(RebindPostings::of(&[put.clone(), delete(b"a")], 7).is_none());
    let writes = [delete(b"a\0"), put];
    let mut pending = RebindPostings::of(&writes, 7).unwrap();
    let (a, escaped) = (cells(b"a", 7), cells(b"a\0", 7));
    assert_eq!(pending.recorded(&changes, &a), None);
    let (key, posting) = (row_key(b"a", id), changes_key(b"a", 7, id));
    let (other, second) = (row_key(b"a\0", id), changes_key(b"a\0", 7, id));
    assert_eq!(pending.staged(&changes, &changes_key(b"a", 8, id), &key), None);
    assert_eq!(pending.staged(&Index::Units.of(&name), &posting, &key), None);
    assert_eq!(pending.staged(&TableRef::new("other", "records$changes"), &posting, &key), None);
    assert_eq!(pending.staged(&changes, &second, &key), None);
    assert_eq!(pending.staged(&changes, &posting, &key), Some(row_key(b"a", &[]).len()));
    assert_eq!(pending.staged(&changes, &posting, &key), None);
    assert_eq!(pending.staged(&changes, &second, &other), Some(row_key(b"a\0", &[]).len()));
    assert!(!pending.consumed());
    assert_eq!(pending.recorded(&changes, &escaped), Some(row_key(b"a\0", &[]).len()));
    assert_eq!(pending.recorded(&changes, &escaped), None);
    assert!(!pending.consumed());
    assert_eq!(pending.recorded(&changes, &a), Some(row_key(b"a", &[]).len()));
    assert!(pending.consumed());
}

fn collect_changes_pos_offsets(
    table: &TableRef, batch: &IndexBatch, staged_changes: &mut RebindPostings<'_>,
) -> Result<Option<Vec<usize>>> {
    use rtdb_storage_encoding::logical::ScalarType;
    use rtdb_typed_index::seek::ROW_CELL;
    for name in ["_id", ROW_CELL] {
        let Some(ty) = batch.put_types().get(name) else { return Ok(None) };
        let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if !matches!(ty, LogicalType::Scalar(ScalarType::Binary)) { return Ok(None); }
    }
    let mut pos_offsets = Vec::with_capacity(batch.len());
    for row in 0..batch.len() {
        let Some(posting) = batch.put_binary_cell(row, "_id")? else { return Ok(None) };
        let Some(key) = batch.put_binary_cell(row, ROW_CELL)? else { return Ok(None) };
        let Some(offset) = staged_changes.staged(table, posting, key) else { return Ok(None) };
        pos_offsets.push(offset);
    }
    Ok(Some(pos_offsets))
}

#[test]
fn rebind_census_matches_stored_documents_without_expanding_compact_postings() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_storage_encoding::row_key::row_key;
    use rtdb_submit::submit::{DeleteValidTime, Write};
    use rtdb_typed_index::seek::{Index, ROW_CELL, changes_key};

    let budget = MemoryBudget::new(16 << 20);
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &rtdb_unit_store::memory::writer(),
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
    );
    let mut snapshot = head.snapshot().clone();
    let name = rtdb_schema::model::TableName::new("app", "records").unwrap();
    let table = Index::Changes.of(&name);
    let (place, id) = (b"a\0b", b"k");
    let writes = [Write::Delete {
        table: name, key: row_key(place, id), valid: DeleteValidTime::All, units: BTreeSet::new(),
    }];
    for (pos, time) in [(1, 10), (2, 20)] {
        let cut = Cut { basis: Basis::new([1; 16], pos), system_time: Timestamp(time) };
        let mut tx = TransactionBuffer::new(snapshot.clone(), db_writer::tx_key(cut)?, Arc::clone(&budget))?;
        let fields = StructFields::from([
            (ROW_CELL.into(), Value::Binary(row_key(place, id))),
            ("_id".into(), Value::Binary(changes_key(place, pos, id))),
            (SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec())),
        ]);
        let (expected, size) = rtdb_fold_persisted::census::measure(&table, None, fields.clone())?;
        tx.put_byte_key_ref(&table, fields, Interval::ALL)?;
        let write = tx.stage()?;
        let batch = write.tables().get(&table).unwrap().batch().unwrap();
        assert_eq!(batch.is_compact(), pos == 2);
        let mut pending = RebindPostings::of(&writes, pos).unwrap();
        let offsets = collect_changes_pos_offsets(&table, batch, &mut pending)?.unwrap();
        let measured = measure_rebind_rows(&table, None, batch, Some(&offsets))?.unwrap();
        let [row] = measured.as_slice() else { panic!("one change") };
        let MeasuredCensusChange::OfPosition { key, size: actual, pos_offset } = &row.change else { panic!("change posting") };
        assert_eq!((*actual, key, *pos_offset), (size, &expected, row_key(place, &[]).len()));
        assert_eq!(row.iid, snapshot.lineage_keys().binary_iid(&table, key));
        assert_eq!(row.ordinal, 0);
        let counted = measure_rebind_rows(&table, None, batch, None)?.unwrap();
        assert!(matches!(counted.as_slice(), [MeasuredCensusRow {
            change: MeasuredCensusChange::Counted(CountedChange::Put(plain)), ..
        }] if *plain == size));
        assert_eq!(batch.resident_view().is_none(), batch.is_compact());
        snapshot = snapshot.with_applied_group(&[&write])?;
    }
    Ok(())
}

fn headers_all_puts(headers: &[rtdb_storage_encoding::time::EventHeader]) -> bool {
    headers.iter().all(|h| h.op == rtdb_storage_encoding::time::EventOp::Put)
}

fn headers_all_data_all_time(headers: &[rtdb_storage_encoding::time::EventHeader]) -> bool {
    headers.iter().all(|h| rebind_step::data_header(
        h.op == rtdb_storage_encoding::time::EventOp::Put, h.op == rtdb_storage_encoding::time::EventOp::Delete, h.valid_time == Interval::ALL,
    ))
}

fn adapter_table_role(sets: &AdapterTableSets, table: &TableRef) -> rebind_step::TableRole {
    rebind_step::table_role(sets.data.contains(table), sets.index.contains(table), sets.changes.contains(table))
}

fn classify_adapter_table_rebind(
    table: &TableRef, sets: &AdapterTableSets, batch: &IndexBatch, staged_changes: &mut RebindPostings<'_>,
) -> Result<Option<AdapterTableRebind>> {
    use rebind_step::TableRole;
    let headers = batch.headers();
    Ok(match adapter_table_role(sets, table) {
        TableRole::Data => rebind_step::eligible_value(headers_all_data_all_time(headers), AdapterTableRebind::Data),
        TableRole::Index => rebind_step::eligible_value(headers_all_puts(headers), AdapterTableRebind::Index),
        TableRole::Changes => {
            if !headers_all_puts(headers) { return Ok(None); }
            collect_changes_pos_offsets(table, batch, staged_changes)?.map(|pos_offsets| AdapterTableRebind::Changes { pos_offsets })
        }
        TableRole::Unknown => None,
    })
}

fn adapter_table_home_batch<'w>(
    table: &TableRef, table_write: &'w rtdb_fold_persisted::live::TableWrite, head: &HeadState,
) -> Option<&'w IndexBatch> {
    let home = rebind_step::home_batch(
        head.snapshot().placement(table).is_home(), table_write.placement().is_home(), table_write.declared_columns().is_empty(),
    );
    home.then(|| table_write.batch()).flatten().map(Arc::as_ref)
}

fn adapter_table_write_batch<'w>(
    table: &TableRef, table_write: &'w rtdb_fold_persisted::live::TableWrite, head: &HeadState,
    old_tx_id: rtdb_storage_encoding::position::TxId,
) -> Option<&'w IndexBatch> {
    let batch = adapter_table_home_batch(table, table_write, head)?;
    if !rebind_step::local_batch(batch.is_empty(), batch.has_origin_column()) { return None; }
    let tx_ok = batch_column_types_unchanged(head, table, batch)
        && batch.headers().iter().all(|h| h.position.is_some_and(|p| p.transaction == old_tx_id));
    rebind_step::eligible_value(tx_ok, batch)
}

fn build_one_adapter_table_meta(
    table: &TableRef, table_write: &rtdb_fold_persisted::live::TableWrite, head: &HeadState,
    sets: &AdapterTableSets, old_tx_id: rtdb_storage_encoding::position::TxId,
    lineage_keys: &rtdb_keys::lineage::LineageKeys,
    staged_changes: &mut RebindPostings<'_>,
) -> Result<Option<(AdapterTableMeta, usize, Arc<MemoryBudget>)>> {
    let Some(batch) = adapter_table_write_batch(table, table_write, head, old_tx_id) else { return Ok(None) };
    let Some(rebind) = classify_adapter_table_rebind(table, sets, batch, staged_changes)? else { return Ok(None) };
    let offsets = match &rebind {
        AdapterTableRebind::Changes { pos_offsets } => Some(pos_offsets.as_slice()),
        AdapterTableRebind::Data | AdapterTableRebind::Index => None,
    };
    let Some(rows) = measure_rebind_rows(table, head.meta.table(table), batch, offsets)? else { return Ok(None) };
    let table_id = rtdb_fold_persisted::census::table_id(lineage_keys, table);
    let budget = Arc::clone(batch.arrow_reservation().budget());
    Ok(Some((AdapterTableMeta { table: table.clone(), table_id, rebind, rows }, batch.len(), budget)))
}

fn adapter_ledger_valid(write: &StagedWrite, receipts: &TableRef) -> bool {
    let Some(ledger) = write.tables().get(receipts) else { return false };
    let Some(batch) = ledger.batch() else { return false };
    state_step::adapter_ledger_batch_valid(
        ledger.placement().is_home(), ledger.declared_columns().is_empty(), batch.len(), batch.has_origin_column(),
    )
}

fn build_adapter_table_metas(
    write: &StagedWrite, head: &HeadState, sets: &AdapterTableSets,
    lineage_keys: &rtdb_keys::lineage::LineageKeys,
    staged_changes: &mut RebindPostings<'_>,
) -> Result<Option<(Vec<AdapterTableMeta>, usize, Arc<MemoryBudget>)>> {
    let receipts = receipts_table_ref();
    let old_tx_id = write.tx_key().tx_id;
    let mut metas = Vec::with_capacity(write.tables().len().saturating_sub(1));
    let (mut total_rows, mut budget_source) = (0usize, None);
    for (table, table_write) in write.tables().iter().filter(|(t, _)| *t != receipts) {
        let Some((meta, len, budget)) = build_one_adapter_table_meta(table, table_write, head, sets, old_tx_id, lineage_keys, staged_changes)? else {
            return Ok(None);
        };
        budget_source.get_or_insert(budget);
        total_rows += len;
        metas.push(meta);
    }
    Ok(budget_source.map(|budget| (metas, total_rows, budget)))
}

fn classify_one_adapter_put(
    idx: usize, table: &TableRef, valid: Interval, cells: &StructFields<Value>, sets: &AdapterTableSets,
    effect_changes: &mut RebindPostings<'_>,
    index_indices: &mut Vec<usize>, changes_offsets: &mut Vec<(usize, usize)>,
) -> bool {
    use rebind_step::TableRole;
    let role = rebind_step::written_role(cells.contains_key(SystemColumn::WrittenBasis.name()), adapter_table_role(sets, table));
    match role {
        TableRole::Data => valid == Interval::ALL,
        TableRole::Index => { index_indices.push(idx); true }
        TableRole::Changes => effect_changes.recorded(table, cells)
            .is_some_and(|off| { changes_offsets.push((idx, off)); true }),
        TableRole::Unknown => false,
    }
}

fn classify_one_adapter_effect(
    idx: usize, effect: &Effect, sets: &AdapterTableSets,
    effect_changes: &mut RebindPostings<'_>,
    index_indices: &mut Vec<usize>, changes_offsets: &mut Vec<(usize, usize)>,
) -> bool {
    match effect {
        Effect::Put { table, valid, cells } => classify_one_adapter_put(idx, table, *valid, cells, sets, effect_changes, index_indices, changes_offsets),
        Effect::Delete { table, valid, .. } => rebind_step::data_delete(sets.data.contains(table), *valid == Interval::ALL),
        _ => false,
    }
}

fn classify_adapter_tx_effects(
    tx: &ResolvedTransact, sets: &AdapterTableSets,
    effect_changes: &mut RebindPostings<'_>,
) -> Option<(Vec<usize>, Vec<(usize, usize)>)> {
    let (mut index_indices, mut changes_offsets) = (Vec::new(), Vec::with_capacity(effect_changes.rows.len()));
    for (idx, effect) in tx.effects.iter().enumerate() {
        if !classify_one_adapter_effect(idx, effect, sets, effect_changes, &mut index_indices, &mut changes_offsets) { return None; }
    }
    Some((index_indices, changes_offsets))
}

fn capture_adapter_row_addresses(
    sections: &super::MetadataSections, total_non_receipt_rows: usize,
) -> Option<Option<Vec<rtdb_fold_persisted::sections::KeyedRowAddress>>> {
    match &sections.row_addresses {
        Some(addresses) => {
            let slots = addresses.local_slots();
            let slots_len = match slots { Some(s) => s.len(), None => 0 };
            if !state_step::adapter_row_addresses_valid(slots.is_some(), slots_len, total_non_receipt_rows) { return None; }
            Some(Some(addresses.keyed_rows().map(|(_, row)| row.clone()).collect()))
        }
        None => Some(None),
    }
}

mod rebinding {
    use super::*;

    impl PreparedAppend {
        fn plain_rebind_batch<'s, 'h>(
            &'s self, request: &'s GuardedWrite, head: &'h HeadState,
        ) -> Option<(&'s TableRef, Option<&'h BranchTable>, &'s IndexBatch, usize)> {
            let (write, TransactionRecord::Tx(tx)) = (self.write(), self.record());
            let table = tx.order_independent_row(request)?;
            let definition = head.meta.table(table);
            let eligible = state_step::plain_table_rebind_eligible(
                self.0.sections.is_empty(), write.can_rebind_order(table),
                write.registers_tables(head.snapshot().table_catalog()), head.meta.placed(),
                head.snapshot().placement(table).is_home(), plain_table_def_rebindable(definition),
            );
            let batch = eligible.then(|| write.tables().get(table)?.batch()).flatten()?.as_ref();
            let valid = state_step::plain_batch_len_valid(batch.len(), tx.effects.len()) && batch_column_types_unchanged(head, table, batch);
            valid.then(|| tx.requested_bytes()).flatten().map(|len| (table, definition, batch, len))
        }

        pub fn into_rebindable(
            self, request: &Arc<GuardedWrite>, head: &HeadState, reads: &ReadSet,
        ) -> Result<Option<RebindableAppend>> {
            match &request.adapter {
                Some(_) => self.into_rebindable_adapter(request, head, reads),
                None => self.into_rebindable_plain(request, head),
            }
        }

        fn into_rebindable_plain(self, request: &Arc<GuardedWrite>, head: &HeadState) -> Result<Option<RebindableAppend>> {
            let Some((table, definition, batch, canonical_len)) = self.plain_rebind_batch(request, head) else { return Ok(None) };
            let TransactionRecord::Tx(tx) = self.record();
            let Some((payload, rows)) = Self::reserve_plain_rows(tx, canonical_len, table, definition, batch)? else {
                return Ok(None);
            };
            let table = table.clone();
            let footprint = rtdb_fold_persisted::persisted::ReadFootprint::of(self.position(), self.write())?;
            let table_id = rtdb_fold_persisted::census::table_id(head.snapshot().lineage_keys(), &table);
            Ok(Some(RebindableAppend {
                prepared: self, footprint, tables: vec![table.clone()],
                kind: RebindableKind::Plain { table, table_id, rows },
                snapshot_cut: head.cut(), original_request: Arc::clone(request), canonical_len, _payload: payload,
            }))
        }

        fn reserve_plain_rows(
            tx: &ResolvedTransact, canonical_len: usize, table: &TableRef, definition: Option<&BranchTable>,
            batch: &IndexBatch,
        ) -> Result<Option<(Arc<rtdb_budget::memory::MemoryReservation>, Vec<MeasuredCensusRow>)>> {
            let bytes = plain_rebind_payload_bytes(tx, canonical_len)?;
            let Some(payload) = batch.arrow_reservation().budget().try_reserve(bytes) else { return Ok(None) };
            Ok(measure_rebind_rows(table, definition, batch, None)?.map(|rows| (payload, rows)))
        }

        fn adapter_rebind_inputs<'f>(
            &self, head: &HeadState, reads: &ReadSet, referenced_tables: &ReferencedTables<'_>,
            old_pos: u64, old_time: Timestamp, frame_writes: &'f [rtdb_submit::submit::Write],
        ) -> Option<(AdapterTableSets, RebindPostings<'f>)> {
            let sets = collect_adapter_table_sets(referenced_tables, head, reads, old_time)?;
            if !adapter_index_delta_valid(self.write(), &sets, old_pos, old_time) { return None; }
            let changes = RebindPostings::of(frame_writes, old_pos)?;
            if !adapter_ledger_valid(self.write(), receipts_table_ref()) { return None; }
            Some((sets, changes))
        }

        fn adapter_rebind_request<'a>(
            &self, request: &'a GuardedWrite, head: &HeadState,
        ) -> Option<(Option<Timestamp>, ReferencedTables<'a>, Vec<u64>)> {
            let adapter = request.adapter.as_ref()?;
            if !check_adapter_rebind_envelope(self, request, head, adapter) { return None; }
            let before = adapter_submit_before_bound(&adapter.submit)?;
            let (tables, bases) = collect_adapter_referenced_tables(&adapter.submit)?;
            Some((before, tables, bases))
        }

        fn prepare_adapter_rebind_plan(
            &self, request: &GuardedWrite, head: &HeadState, reads: &ReadSet,
        ) -> Result<Option<(AdapterRebindable, usize, Arc<MemoryBudget>, usize)>> {
            let Some((before_bound, referenced_tables, unchanged_bases)) = self.adapter_rebind_request(request, head) else {
                return Ok(None);
            };
            let TransactionRecord::Tx(tx) = self.record();
            let Some((split_frame, writes, frame_len)) = rebindable_adapter_frame(tx, &referenced_tables)? else { return Ok(None) };
            self.assemble_adapter_rebind_plan(tx, head, reads, &referenced_tables, unchanged_bases, before_bound, split_frame, writes, frame_len)
        }

        #[allow(clippy::too_many_arguments)]
        fn assemble_adapter_rebind_plan(
            &self, tx: &ResolvedTransact, head: &HeadState, reads: &ReadSet,
            referenced_tables: &ReferencedTables<'_>, unchanged_bases: Vec<u64>,
            before_bound: Option<Timestamp>, split_frame: SplitSubmitFrame,
            frame_writes: &[rtdb_submit::submit::Write], frame_len: usize,
        ) -> Result<Option<(AdapterRebindable, usize, Arc<MemoryBudget>, usize)>> {
            let (old_pos, old_time) = (tx.receipt.basis.position(), tx.receipt.system_time);
            let Some((sets, mut staged_changes)) = self.adapter_rebind_inputs(head, reads, referenced_tables, old_pos, old_time, frame_writes) else {
                return Ok(None);
            };
            let lineage_keys = head.snapshot().lineage_keys().clone();
            let Some((tables, total_rows, budget)) = build_adapter_table_metas(self.write(), head, &sets, &lineage_keys, &mut staged_changes)? else { return Ok(None) };
            self.finish_adapter_rebind_plan(
                tx, sets, tables, total_rows, budget, staged_changes,
                unchanged_bases, before_bound, split_frame, frame_len, lineage_keys,
            )
        }

        #[allow(clippy::too_many_arguments)]
        fn finish_adapter_rebind_plan(
            &self, tx: &ResolvedTransact, sets: AdapterTableSets, tables: Vec<AdapterTableMeta>,
            total_rows: usize, budget: Arc<MemoryBudget>,
            mut changes: RebindPostings<'_>,
            unchanged_bases: Vec<u64>, before_bound: Option<Timestamp>, split_frame: SplitSubmitFrame,
            frame_len: usize, lineage_keys: rtdb_keys::lineage::LineageKeys,
        ) -> Result<Option<(AdapterRebindable, usize, Arc<MemoryBudget>, usize)>> {
            let Some((index_effect_indices, changes_effect_offsets)) = classify_adapter_tx_effects(tx, &sets, &mut changes) else { return Ok(None) };
            if !changes.consumed() { return Ok(None); }
            let Some((keyed_row_addresses, canonical_len)) = capture_adapter_row_addresses(&self.0.sections, total_rows)
                .zip(tx.requested_bytes()) else { return Ok(None) };
            let bytes = plain_rebind_payload_bytes(tx, canonical_len)?.saturating_add(frame_len.saturating_mul(2));
            let state = AdapterRebindable {
                split_frame, tables, index_effect_indices, changes_effect_offsets,
                sliced_sections: sets.sliced_sections, keyed_row_addresses, unchanged_bases, before_bound, lineage_keys,
            };
            Ok(Some((state, canonical_len, budget, bytes)))
        }

        fn into_rebindable_adapter(
            self, request: &Arc<GuardedWrite>, head: &HeadState, reads: &ReadSet,
        ) -> Result<Option<RebindableAppend>> {
            let Some((state, canonical_len, budget, bytes)) = self.prepare_adapter_rebind_plan(request, head, reads)? else { return Ok(None) };
            let Some(payload) = budget.try_reserve(bytes) else { return Ok(None) };
            let footprint = rtdb_fold_persisted::persisted::ReadFootprint::of(self.position(), self.write())?;
            Ok(Some(RebindableAppend {
                prepared: self, footprint, tables: request.tables().into_iter().collect(),
                kind: RebindableKind::Adapter(Box::new(state)),
                snapshot_cut: head.cut(), original_request: Arc::clone(request), canonical_len, _payload: payload,
            }))
        }
    }

    fn plain_rebind_request_matches(
        tx: &ResolvedTransact, request: &GuardedWrite, original_request: &GuardedWrite,
        request_matched: bool, now: Timestamp, meta: &DbHead,
    ) -> Result<bool> {
        let basic = rebind_step::plain_anchor(request.adapter.is_none(), request.key == tx.receipt.key, request.anchor == tx.anchor())
            && request.admit_key(now, meta).is_ok();
        if !basic { return Ok(false); }
        if request_matched || same_rebindable_request(request, original_request) { return Ok(true); }
        let canonical = request.canonical_request()?;
        Ok(rebind_step::retry_identity(tx.recorded_form(request) == tx.request, request.retry_fingerprint(&canonical) == tx.fingerprint))
    }

    fn verify_plain_rebind_guards(
        tx: &ResolvedTransact, request: &GuardedWrite, reads: &ReadSet, snapshot_cut: Cut,
        predecessor: Cut, cut: Cut, meta: &DbHead, claims: &dyn ClaimVerifier,
    ) -> Result<Option<()>> {
        // The decision held each claim at its own time, which may lie after the new one.
        let held_at = tx.receipt.system_time.0;
        let judged = crate::claim_step::Judged {
            position: snapshot_cut.basis.position(), time: snapshot_cut.system_time.0,
            live_at: held_at, valid_at: held_at, now: cut.system_time.0,
        };
        for token in request.guards.iter().filter_map(unchanged_claim) {
            if verify_one_plain_claim(token, &judged, reads, predecessor, meta, claims)?.is_none() { return Ok(None); }
        }
        Ok(Some(()))
    }

    fn unchanged_claim(guard: &Guard) -> Option<&Claim> {
        match guard {
            Guard::Unchanged(token) => Some(token),
            Guard::Version { .. } | Guard::CountAtMost { .. } => None,
        }
    }

    fn verify_one_plain_claim(
        token: &Claim, judged: &crate::claim_step::Judged, reads: &ReadSet,
        predecessor: Cut, meta: &DbHead, claims: &dyn ClaimVerifier,
    ) -> Result<Option<()>> {
        let Ok(claim) = claims.verify(token) else { return Ok(None) };
        if claim.basis.database_id() != predecessor.basis.database_id() { return Ok(None); }
        let Some(regions) = claim.footprint.regions() else { return Ok(None) };
        verify_plain_regions(regions, claim.basis, judged, reads, meta)
    }

    fn verify_plain_regions(
        regions: &BTreeSet<rtdb_domain::claim::footprint::ClaimRegion>, basis: Basis, judged: &crate::claim_step::Judged,
        reads: &ReadSet, meta: &DbHead,
    ) -> Result<Option<()>> {
        for region in regions {
            if verify_one_plain_region(region, basis, judged, reads, meta)?.is_none() { return Ok(None); }
        }
        Ok(Some(()))
    }

    fn verify_one_plain_region(
        region: &rtdb_domain::claim::footprint::ClaimRegion, claim_basis: Basis, judged: &crate::claim_step::Judged,
        reads: &ReadSet, meta: &DbHead,
    ) -> Result<Option<()>> {
        let rtdb_domain::claim::footprint::ClaimRegion::Row { table, iid, standing } = region else { return Ok(None) };
        let since = claim_basis.position();
        let current = definition_precedes_claim(meta, table, claim_basis);
        let present = reads.contains(&db_writer::claim_read(table, *iid, *standing, since));
        if !rebind_step::claim_readable(current, present) { return Ok(None); }
        let events = plain_region_events(reads, table, *iid, *standing, since)?;
        let history = current_generation(meta, table, db_writer::versions(events));
        Ok(rebind_step::eligible_value(decide::history_stands(judged, &history)?, ()))
    }

    fn definition_precedes_claim(meta: &DbHead, table: &TableRef, basis: Basis) -> bool {
        meta.defined_at(table).is_none_or(|at| at.order(basis).is_some_and(|order| order.is_le()))
    }

    fn plain_region_events<'a>(
        reads: &'a ReadSet, table: &TableRef, iid: rtdb_storage_encoding::id::Iid, standing: bool, since: u64,
    ) -> Result<&'a [rtdb_format::event::StoredEvent]> {
        if standing { reads.since(table, iid, since) } else { reads.point(table, iid) }
    }

    fn rebind_interval(valid: Option<ValidTime>, cut_time: Timestamp) -> Option<Interval> {
        candidate::effective_valid(valid, cut_time).ok()
    }

    fn resolve_plain_rebind_valids(request: &GuardedWrite, row_count: usize, cut_time: Timestamp) -> Option<Vec<Interval>> {
        match request.then.rows.as_slice() {
            [RowEffect::Put { rows, .. }] if rows.len() == row_count =>
                rows.iter().map(|row| rebind_interval(row.valid, cut_time)).collect(),
            [RowEffect::Delete { ids, valid, .. }] if ids.len() == row_count =>
                rebind_interval(*valid, cut_time).map(|resolved| vec![resolved; ids.len()]),
            _ => None,
        }
    }

    fn plain_effect_kind(effect: Option<&Effect>) -> Option<bool> {
        let effect = effect?;
        if let Effect::Put { .. } = effect { return Some(true); }
        if let Effect::Delete { .. } = effect { return Some(false); }
        None
    }

    fn rebind_plain_judged(
        judged: Judged<TransactionRecord, Arc<StagedWrite>>, table: &TableRef, cut: Cut, now: Timestamp,
        census_moment: Timestamp, updated_valids: Option<&[Interval]>,
        tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Judged<TransactionRecord, Arc<StagedWrite>>>> {
        let moved = judged.rebind(|mut record, write| {
            let TransactionRecord::Tx(tx) = &mut record;
            if tx.rebind_order(cut, now, census_moment, updated_valids).is_none() { return Ok(None); }
            let receipt_encoded = StoredReceipt::new(tx, None).encode()?;
            let Some(is_put) = plain_effect_kind(tx.effects.first()) else { return Ok(None) };
            let basis_bytes = cut.basis.to_bytes();
            let key = db_writer::tx_key(cut)?;
            let write = Arc::unwrap_or_clone(write).rebind_order(
                table, key, tx_basis, updated_valids, &receipt_encoded, is_put.then_some(basis_bytes.as_slice()), memory,
            )?;
            Ok::<_, Anomaly>(write.map(|write| (record, Arc::new(write), ())))
        })?;
        Ok(moved.map(|(judged, ())| judged))
    }

    fn build_plain_rebound_census(
        table_id: rtdb_storage_encoding::id::Iid, rows: Vec<MeasuredCensusRow>, resolved_valids: Vec<Interval>,
    ) -> Option<Vec<ReboundCensusOp>> {
        let mut ops = Vec::with_capacity(rows.len());
        for (ordinal, (row, valid_time)) in rows.into_iter().zip(resolved_valids).enumerate() {
            let MeasuredCensusChange::Counted(change) = row.change else { return None };
            ops.push(ReboundCensusOp { row_id: (table_id, row.iid), valid_time, ordinal: ordinal as u64, change });
        }
        Some(ops)
    }

    fn readable_window_micros(meta: &DbHead) -> i64 {
        match i64::try_from(meta.readable_window().as_micros()) { Ok(w) => w, Err(_) => i64::MAX }
    }

    fn check_adapter_rebind_unchanged(
        unchanged_bases: &[u64], reads: Option<&ReadSet>, check_meta: &DbHead, predecessor: Cut, snapshot_cut: Cut,
    ) -> Result<bool> {
        if unchanged_bases.is_empty() { return Ok(true); }
        let Some(reads) = reads else { return Ok(false) };
        let window = readable_window_micros(check_meta);
        for &since in unchanged_bases {
            if !unchanged_basis_live(since, reads, check_meta, predecessor, snapshot_cut, window)? { return Ok(false); }
        }
        Ok(true)
    }

    fn unchanged_basis_live(
        since: u64, reads: &ReadSet, check_meta: &DbHead, predecessor: Cut, snapshot_cut: Cut, window: i64,
    ) -> Result<bool> {
        if !state_step::unchanged_since_in_range(since, predecessor.basis.position()) { return Ok(false); }
        let Some(after) = resolve_unchanged_basis_time(since, reads, check_meta, predecessor, snapshot_cut)? else { return Ok(false) };
        Ok(!rtdb_query::judge::judge_step::retired_basis(since, after.0, predecessor.system_time.0, window))
    }

    fn resolve_unchanged_basis_time(
        since: u64, reads: &ReadSet, check_meta: &DbHead, predecessor: Cut, snapshot_cut: Cut,
    ) -> Result<Option<Timestamp>> {
        if since == 0 { return Ok(Some(Timestamp::MIN)); }
        if let Some(time) = [predecessor, snapshot_cut].into_iter().find(|cut| cut.basis.position() == since)
            .and_then(|cut| newest_batch_time(check_meta, cut))
        {
            return Ok(Some(rebind_step::known_batch_time(time, Timestamp::MIN)));
        }
        reads.batch_time(since)
    }

    fn partition_adapter_rebind_tables(
        tables: &[AdapterTableMeta],
    ) -> (Vec<TableRef>, Vec<TableRef>, Vec<(&TableRef, &[usize])>) {
        let (mut data, mut index, mut changes) = (Vec::new(), Vec::new(), Vec::new());
        for table_meta in tables {
            match &table_meta.rebind {
                AdapterTableRebind::Data => data.push(table_meta.table.clone()),
                AdapterTableRebind::Index => index.push(table_meta.table.clone()),
                AdapterTableRebind::Changes { pos_offsets } => changes.push((&table_meta.table, pos_offsets.as_slice())),
            }
        }
        (data, index, changes)
    }

    fn adapter_row_slots(tables: &[AdapterTableMeta], write: &StagedWrite) -> Vec<rtdb_fold_persisted::sections::RowSlot> {
        let mut row_slots = Vec::with_capacity(tables.iter().map(|table| table.rows.len()).sum());
        for table_meta in tables {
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
        row_slots
    }

    fn rebuild_adapter_row_addresses(
        keyed_row_addresses: Option<Vec<rtdb_fold_persisted::sections::KeyedRowAddress>>,
        tables: &[AdapterTableMeta], write: &StagedWrite, cut: Cut,
        sections: &mut SharedSections, tx: &mut ResolvedTransact,
    ) -> Result<Option<rtdb_fold_persisted::sections::RowAddresses>> {
        let Some(keyed_rows) = keyed_row_addresses else { return Ok(None) };
        let row_slots = adapter_row_slots(tables, write);
        let addresses = rtdb_fold_persisted::sections::RowAddresses::from_local_slots(
            cut.basis.database_id(), cut.basis.version(), row_slots,
        )?.with_keyed_rows(keyed_rows)?;
        sections.edits().ok_or_else(invalid_record)?.row_addresses = Some(addresses.clone());
        tx.appended = Some(sections.clone());
        Ok(Some(addresses))
    }

    fn rebind_adapter_changes_rows(
        table_meta: AdapterTableMeta, lineage_keys: &rtdb_keys::lineage::LineageKeys,
        new_pos_bytes: [u8; 8], from_commit: Interval,
        include_census: bool, census_ops: &mut Vec<ReboundCensusOp>,
        footprint: &mut rtdb_fold_persisted::persisted::ReadFootprint,
    ) -> Option<()> {
        let mut new_rows = Vec::with_capacity(table_meta.rows.len());
        for row in table_meta.rows {
            let MeasuredCensusChange::OfPosition { mut key, size, pos_offset } = row.change else { return None };
            let position = key.get_mut(pos_offset..).and_then(|tail| tail.first_chunk_mut::<8>())?;
            *position = new_pos_bytes;
            let iid = lineage_keys.binary_iid(&table_meta.table, &key);
            if include_census {
                census_ops.push(ReboundCensusOp {
                    row_id: (table_meta.table_id, iid), valid_time: from_commit, ordinal: row.ordinal,
                    change: CountedChange::Put(size),
                });
            }
            new_rows.push((iid, key));
        }
        footprint.rebind_table_rows(&table_meta.table, new_rows);
        Some(())
    }

    fn append_adapter_counted_census(
        table_id: rtdb_storage_encoding::id::Iid, rows: Vec<MeasuredCensusRow>, from: Option<Interval>,
        census_ops: &mut Vec<ReboundCensusOp>,
    ) -> Option<()> {
        for row in rows {
            let MeasuredCensusChange::Counted(change) = row.change else { return None };
            let valid_time = match from { Some(f) => f, None => row.valid_time };
            census_ops.push(ReboundCensusOp { row_id: (table_id, row.iid), valid_time, ordinal: row.ordinal, change });
        }
        Some(())
    }

    fn append_adapter_census(
        table: AdapterTableMeta, lineage_keys: &rtdb_keys::lineage::LineageKeys, position: [u8; 8], from_commit: Interval,
        ops: &mut Vec<ReboundCensusOp>, footprint: &mut rtdb_fold_persisted::persisted::ReadFootprint,
    ) -> Option<()> {
        let included = rtdb_fold_persisted::census::includes(&table.table);
        let index = match table.rebind {
            AdapterTableRebind::Data => false,
            AdapterTableRebind::Index => true,
            AdapterTableRebind::Changes { .. } => return rebind_adapter_changes_rows(table, lineage_keys, position, from_commit, included, ops, footprint),
        };
        let Some(from) = state_w47_step::counted_interval(included, index, from_commit) else { return Some(()) };
        append_adapter_counted_census(table.table_id, table.rows, from, ops)
    }

    fn build_adapter_rebound_census(
        tables: Vec<AdapterTableMeta>, lineage_keys: &rtdb_keys::lineage::LineageKeys,
        cut: Cut, from_commit: Interval, footprint: &mut rtdb_fold_persisted::persisted::ReadFootprint,
    ) -> Option<Vec<ReboundCensusOp>> {
        let new_pos_bytes = cut.basis.position().to_be_bytes();
        let mut census_ops = Vec::with_capacity(tables.iter().map(|table| table.rows.len()).sum());
        for table_meta in tables {
            append_adapter_census(table_meta, lineage_keys, new_pos_bytes, from_commit, &mut census_ops, footprint)?;
        }
        Some(census_ops)
    }

    impl RebindableAppend {
        pub fn write(&self) -> &StagedWrite { self.prepared.write() }

        pub fn footprint(&self) -> &rtdb_fold_persisted::persisted::ReadFootprint { &self.footprint }

        pub fn tables(&self) -> &[TableRef] { &self.tables }

        pub fn is_parallel_adapter_eligible(&self) -> bool {
            match &self.kind {
                RebindableKind::Adapter(adapter) => state_step::parallel_adapter_rebind_eligible(true, adapter.unchanged_bases.is_empty()),
                RebindableKind::Plain { .. } => state_step::parallel_adapter_rebind_eligible(false, true),
            }
        }

        pub fn catalog_matches(&self, meta: &DbHead) -> bool {
            let prepared_meta = self.prepared.meta();
            meta.changed_catalog() == prepared_meta.changed_catalog()
                && meta.admitted_schemas() == prepared_meta.admitted_schemas()
                && meta.last_restore_marker() == prepared_meta.last_restore_marker()
                && meta.raised_floor() == prepared_meta.raised_floor()
                && meta.history_window() == prepared_meta.history_window()
        }

        pub fn matches_request(&self, request: &GuardedWrite) -> bool {
            same_rebindable_request(request, &self.original_request)
        }

        /// Exact admission bytes when `request` matches the pre-resolved request, avoiding a duplicate protobuf encode.
        pub fn admission_bytes(&self, request: &GuardedWrite) -> Option<u64> {
            self.matches_request(request).then(|| {
                let bytes = self.canonical_len;
                u64::try_from(bytes).unwrap_or(u64::MAX)
            })
        }

        fn observed_grant(grant: &GrantedTime) -> bool {
            matches!(grant.request, crate::system_time::TimeReq::Observed(_))
        }

        fn resolve_plain_rebind_cut(frame: &Frame, now: Timestamp, predecessor: Cut) -> Result<Option<(Cut, Timestamp)>> {
            let Some(grant) = frame.time.filter(Self::observed_grant) else { return Ok(None) };
            let assigned = match GrantedTime::at_head(predecessor, now, Some(grant)) {
                Err(Ungranted::Uncovered) => return Ok(None),
                assigned => assigned?,
            };
            let Some(census_moment) = frame.census_moment else { return Ok(None) };
            Ok(Some((Cut { basis: Basis::new(predecessor.basis.database_id(), frame.position.0), system_time: assigned.time() }, census_moment)))
        }

        #[allow(clippy::too_many_arguments)]
        fn verify_plain_rebind_cut(
            tx: &ResolvedTransact, request: &GuardedWrite, reads: &ReadSet, snapshot_cut: Cut,
            predecessor: Cut, cut: Cut, witnessed_upper: Option<Timestamp>, meta: &DbHead, claims: &dyn ClaimVerifier,
        ) -> Result<bool> {
            let stamp_ok = crate::time_window::erase_stamp(cut.system_time, witnessed_upper).is_ok();
            let cut_ok = state_step::rebind_cut_not_before_snapshot(cut.system_time.0, snapshot_cut.system_time.0)
                && state_step::rebind_erasure_stamp_ok(tx.effects.iter().any(Effect::records_erasure), stamp_ok);
            Ok(cut_ok && verify_plain_rebind_guards(tx, request, reads, snapshot_cut, predecessor, cut, meta, claims)?.is_some())
        }

        fn changed_intervals<'a>(valids: &'a [Interval], rows: &[MeasuredCensusRow]) -> Option<&'a [Interval]> {
            let changed = valids.iter().zip(rows).any(|(resolved, row)| *resolved != row.valid_time);
            rebind_step::eligible_value(changed, valids)
        }

        #[allow(clippy::too_many_arguments)]
        fn finish_plain_rebind(
            prepared: PreparedAppend, mut footprint: rtdb_fold_persisted::persisted::ReadFootprint,
            table: TableRef, table_id: rtdb_storage_encoding::id::Iid, rows: Vec<MeasuredCensusRow>,
            request: &GuardedWrite, cut: Cut, now: Timestamp, census_moment: Timestamp,
            meta: &DbHead, tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>, memory: &Arc<MemoryBudget>,
        ) -> Result<Option<MovedAppend>> {
            let Some(resolved_valids) = resolve_plain_rebind_valids(request, rows.len(), cut.system_time) else { return Ok(None) };
            let updated = Self::changed_intervals(&resolved_valids, &rows);
            let PreparedAppendInner { judged, sections, looked_up, .. } = *prepared.0;
            let Some(judged) = rebind_plain_judged(judged, &table, cut, now, census_moment, updated, tx_basis, memory)? else { return Ok(None) };
            let Some(census_ops) = build_plain_rebound_census(table_id, rows, resolved_valids) else { return Ok(None) };
            footprint.rebind_position(cut.basis.position());
            ReboundAppend { judged, sections, looked_up, footprint, rebound_addresses: None, census_ops }.finish_meta(meta).map(Some)
        }

        #[allow(clippy::too_many_arguments)]
        fn rebind_plain_order(
            prepared: PreparedAppend, footprint: rtdb_fold_persisted::persisted::ReadFootprint,
            table: TableRef, table_id: rtdb_storage_encoding::id::Iid, rows: Vec<MeasuredCensusRow>,
            snapshot_cut: Cut, original_request: &GuardedWrite, request: &GuardedWrite, request_matched: bool,
            reads: &ReadSet, frame: Frame, now: Timestamp, predecessor: Cut, meta: &DbHead,
            tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>, claims: &dyn ClaimVerifier, memory: &Arc<MemoryBudget>,
        ) -> Result<Option<MovedAppend>> {
            let TransactionRecord::Tx(tx) = prepared.record();
            let req_ok = plain_rebind_request_matches(tx, request, original_request, request_matched, now, meta)?;
            if !state_step::plain_rebind_preconditions_ok(
                frame.position.0, predecessor.basis.position(), meta.placed(),
                frame.witnessed_lower == Some(now), tx.receipt.basis.database_id() == predecessor.basis.database_id(), req_ok,
            ) { return Ok(None); }
            let Some((cut, census_moment)) = Self::resolve_plain_rebind_cut(&frame, now, predecessor)? else { return Ok(None) };
            if !Self::verify_plain_rebind_cut(tx, request, reads, snapshot_cut, predecessor, cut, frame.witnessed_upper, meta, claims)? { return Ok(None); }
            Self::finish_plain_rebind(prepared, footprint, table, table_id, rows, request, cut, now, census_moment, meta, tx_basis, memory)
        }

        #[allow(clippy::too_many_arguments)]
        pub fn rebind_order(
            self, request: &GuardedWrite, request_matched: bool, reads: &ReadSet, frame: Frame, now: Timestamp,
            predecessor: Cut, meta: &DbHead, tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>,
            claims: &dyn ClaimVerifier, memory: &Arc<MemoryBudget>,
        ) -> Result<Option<MovedAppend>> {
            if !self.catalog_matches(meta) { return Ok(None); }
            let Self { prepared, footprint, kind, snapshot_cut, original_request, .. } = self;
            match kind {
                RebindableKind::Plain { table, table_id, rows } => Self::rebind_plain_order(
                    prepared, footprint, table, table_id, rows, snapshot_cut, &original_request,
                    request, request_matched, reads, frame, now, predecessor, meta, tx_basis, claims, memory,
                ),
                RebindableKind::Adapter(adapter_state) => {
                    let Some(payload) = Self::rebind_adapter_body(
                        prepared, footprint, *adapter_state, snapshot_cut, &original_request,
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
            tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>,
            memory: &Arc<MemoryBudget>,
        ) -> Result<Option<ReboundAppend>> {
            let Self {
                prepared, footprint, kind, snapshot_cut, original_request, ..
            } = self;
            let RebindableKind::Adapter(adapter_state) = kind else {
                return Ok(None);
            };
            if !adapter_state.unchanged_bases.is_empty() {
                return Ok(None);
            }
            Self::rebind_adapter_body(
                prepared, footprint, *adapter_state, snapshot_cut, &original_request,
                &original_request, true, None, frame, now, predecessor, None, tx_basis, memory,
            )
        }

        fn adapter_rebind_request_ok(
            tx: &ResolvedTransact, request: &GuardedWrite, original_request: &GuardedWrite,
            request_matched: bool, now: Timestamp, check_meta: &DbHead,
        ) -> bool {
            request.key == tx.receipt.key
                && request.anchor == tx.anchor()
                && request.admit_key(now, check_meta).is_ok()
                && (request_matched || same_rebindable_request(request, original_request))
        }

        #[allow(clippy::too_many_arguments)]
        fn rebind_adapter_judged(
            judged: Judged<TransactionRecord, Arc<StagedWrite>>, sections: &mut SharedSections,
            tables: &[AdapterTableMeta], sliced_sections: &BTreeSet<rtdb_index::section::SectionKey>,
            keyed_row_addresses: Option<Vec<rtdb_fold_persisted::sections::KeyedRowAddress>>,
            index_effect_indices: &[usize], changes_effect_offsets: &[(usize, usize)],
            lineage_keys: &rtdb_keys::lineage::LineageKeys, cut: Cut, old_cut: Cut, now: Timestamp,
            census_moment: Timestamp, from_commit: Interval, encoded_frame: Vec<u8>,
            tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>, memory: &Arc<MemoryBudget>,
        ) -> Result<Option<(Judged<TransactionRecord, Arc<StagedWrite>>, Option<rtdb_fold_persisted::sections::RowAddresses>)>> {
            let (data_tables, index_tables, changes_tables) = partition_adapter_rebind_tables(tables);
            let basis_bytes = cut.basis.to_bytes();
            let key = db_writer::tx_key(cut)?;
            judged.rebind(|mut record, write| {
                let TransactionRecord::Tx(tx) = &mut record;
                if tx.rebind_adapter_order(cut, now, census_moment, encoded_frame, from_commit, changes_effect_offsets, index_effect_indices).is_none() {
                    return Ok(None);
                }
                let receipt_encoded = StoredReceipt::new(tx, None).encode()?;
                let Some(write) = Arc::unwrap_or_clone(write).rebind_adapter_order(
                    &data_tables, &index_tables, &changes_tables, key, tx_basis, old_cut.basis.position(),
                    old_cut.system_time, &receipt_encoded, &basis_bytes, lineage_keys, sliced_sections, memory,
                )? else {
                    return Ok(None);
                };
                let rebound_addresses = rebuild_adapter_row_addresses(keyed_row_addresses, tables, &write, cut, sections, tx)?;
                Ok::<_, Anomaly>(Some((record, Arc::new(write), rebound_addresses)))
            })
        }

        #[allow(clippy::too_many_arguments)]
        fn check_adapter_rebind_pre(
            tx: &ResolvedTransact, request: &GuardedWrite, original_request: &GuardedWrite,
            request_matched: bool, frame: &Frame, now: Timestamp, predecessor: Cut, check_meta: &DbHead,
        ) -> bool {
            state_step::adapter_rebind_preconditions_ok(
                check_meta.placed(), frame.witnessed_lower == Some(now),
                tx.receipt.basis.database_id() == predecessor.basis.database_id(),
                request.adapter.is_some(), Self::adapter_rebind_request_ok(tx, request, original_request, request_matched, now, check_meta),
            )
        }

        #[allow(clippy::too_many_arguments)]
        fn finish_rebind_adapter(
            prepared: PreparedAppend, mut footprint: rtdb_fold_persisted::persisted::ReadFootprint,
            tables: Vec<AdapterTableMeta>, sliced_sections: BTreeSet<rtdb_index::section::SectionKey>,
            keyed_row_addresses: Option<Vec<rtdb_fold_persisted::sections::KeyedRowAddress>>,
            index_effect_indices: Vec<usize>, changes_effect_offsets: Vec<(usize, usize)>,
            lineage_keys: rtdb_keys::lineage::LineageKeys, cut: Cut, old_cut: Cut, now: Timestamp,
            census_moment: Timestamp, from_commit: Interval, encoded_frame: Vec<u8>,
            tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>, memory: &Arc<MemoryBudget>,
        ) -> Result<Option<ReboundAppend>> {
            let PreparedAppendInner { judged, mut sections, looked_up, .. } = *prepared.0;
            let Some((judged, rebound_addresses)) = Self::rebind_adapter_judged(
                judged, &mut sections, &tables, &sliced_sections, keyed_row_addresses,
                &index_effect_indices, &changes_effect_offsets, &lineage_keys, cut, old_cut,
                now, census_moment, from_commit, encoded_frame, tx_basis, memory,
            )? else { return Ok(None) };
            let Some(census_ops) = build_adapter_rebound_census(tables, &lineage_keys, cut, from_commit, &mut footprint) else { return Ok(None) };
            footprint.rebind_position(cut.basis.position());
            Ok(Some(ReboundAppend { judged, sections, looked_up, footprint, rebound_addresses, census_ops }))
        }

        fn adapter_rebound_order(
            frame: &Frame, predecessor: Cut, now: Timestamp, snapshot: Cut, before: Option<Timestamp>,
        ) -> Result<Option<(crate::model::FrameOrder, Cut, Timestamp)>> {
            let (Some(time), Some(census)) = (frame.time, frame.census_moment) else { return Ok(None) };
            let Some(order) = time.rebound(predecessor, frame.position, now, snapshot.system_time, before)
                .map_err(crate::system_time::time_refusal)? else { return Ok(None) };
            let cut = Cut { basis: Basis::new(predecessor.basis.database_id(), order.position.0), system_time: order.time };
            Ok(Some((order, cut, census)))
        }

        #[allow(clippy::too_many_arguments)]
        fn rebind_adapter_body(
            prepared: PreparedAppend, footprint: rtdb_fold_persisted::persisted::ReadFootprint,
            adapter_state: AdapterRebindable, snapshot_cut: Cut, original_request: &GuardedWrite,
            request: &GuardedWrite, request_matched: bool, reads: Option<&ReadSet>, frame: Frame,
            now: Timestamp, predecessor: Cut, meta_for_checks: Option<&DbHead>,
            tx_basis: Option<rtdb_storage_encoding::position::TransactionKey>, memory: &Arc<MemoryBudget>,
        ) -> Result<Option<ReboundAppend>> {
            let AdapterRebindable { split_frame, tables, index_effect_indices, changes_effect_offsets, sliced_sections, keyed_row_addresses, unchanged_bases, before_bound, lineage_keys } = adapter_state;
            let TransactionRecord::Tx(tx) = prepared.record();
            let check_meta = state_w47_step::check_metadata(meta_for_checks, prepared.0.meta.as_ref());
            if !Self::check_adapter_rebind_pre(tx, request, original_request, request_matched, &frame, now, predecessor, check_meta) { return Ok(None); }
            let Some((order, cut, census_moment)) = Self::adapter_rebound_order(&frame, predecessor, now, snapshot_cut, before_bound)? else {
                return Ok(None);
            };
            if !Self::check_adapter_rebind_post(tx, cut, frame.witnessed_upper, &unchanged_bases, reads, check_meta, predecessor, snapshot_cut)? { return Ok(None); }
            let encoded_frame = split_frame.encode_rebound(order);
            let (from_commit, old_cut) = (Interval::new(cut.system_time, Timestamp::MAX)?, tx.receipt.timed_cut());
            Self::finish_rebind_adapter(prepared, footprint, tables, sliced_sections, keyed_row_addresses, index_effect_indices, changes_effect_offsets, lineage_keys, cut, old_cut, now, census_moment, from_commit, encoded_frame, tx_basis, memory)
        }

        #[allow(clippy::too_many_arguments)]
        fn check_adapter_rebind_post(
            tx: &ResolvedTransact, cut: Cut, witnessed_upper: Option<Timestamp>, unchanged_bases: &[u64],
            reads: Option<&ReadSet>, check_meta: &DbHead, predecessor: Cut, snapshot_cut: Cut,
        ) -> Result<bool> {
            let stamp_ok = crate::time_window::erase_stamp(cut.system_time, witnessed_upper).is_ok();
            let erase_ok = state_step::rebind_erasure_stamp_ok(tx.effects.iter().any(Effect::records_erasure), stamp_ok);
            Ok(erase_ok && check_adapter_rebind_unchanged(unchanged_bases, reads, check_meta, predecessor, snapshot_cut)?)
        }
    }
}

struct ReboundCensusOp {
    row_id: (rtdb_storage_encoding::id::Iid, rtdb_storage_encoding::id::Iid),
    valid_time: Interval,
    ordinal: u64,
    change: CountedChange,
}

/// A decision moved to its new position, whose metadata is not folded yet. [`Self::finish_meta`] is the only way from
/// here to a [`PreparedAppend`], and it reads the cut, the census moment and the effects from the moved record itself.
pub struct ReboundAppend {
    judged: Judged<TransactionRecord, Arc<StagedWrite>>,
    sections: SharedSections,
    looked_up: super::receipts::LookedUp,
    footprint: rtdb_fold_persisted::persisted::ReadFootprint,
    rebound_addresses: Option<rtdb_fold_persisted::sections::RowAddresses>,
    census_ops: Vec<ReboundCensusOp>,
}

impl ReboundAppend {
    pub fn retained_batch_bytes(&self) -> u64 { self.judged.rows().retained_batch_bytes() }

    /// Folds the moved record over `meta`, the head it follows in commit order.
    pub fn finish_meta(
        self,
        meta: &DbHead,
    ) -> Result<MovedAppend> {
        let TransactionRecord::Tx(tx) = self.judged.record();
        let cut = tx.receipt.timed_cut();
        let next_meta = db_writer::advanced(meta, cut, tx.census_moment, tx.is_expiry_sweep()?)?;
        let mut next_meta = next_meta.with_version_change(crate::record_effect::version_change(&[], &tx.effects, tx.metadata.instant_edits()));
        let census = next_meta.census_fold_mut();
        for op in self.census_ops {
            let mark = EraseMark { time: cut.system_time, version: cut.basis.position(), ordinal: op.ordinal };
            census.apply(op.row_id, cut.system_time, op.valid_time, mark, op.change)?;
        }
        if let Some(addresses) = self.rebound_addresses {
            next_meta.record_row_addresses(addresses)?;
        }
        Ok(MovedAppend {
            judged: self.judged, meta: Arc::new(next_meta), sections: self.sections, looked_up: self.looked_up, footprint: self.footprint,
        })
    }
}

/// A decision at its new position, whose moved record is not checked yet. [`Self::checked_after`] is the only way from here
/// to an append.
pub struct MovedAppend {
    judged: Judged<TransactionRecord, Arc<StagedWrite>>,
    meta: Arc<DbHead>,
    sections: SharedSections,
    looked_up: super::receipts::LookedUp,
    footprint: rtdb_fold_persisted::persisted::ReadFootprint,
}

impl MovedAppend {
    /// The append, where the moved record passes the check before an append over `before`, the head it follows.
    pub fn checked_after(self, before: &HeadState) -> Result<(PreparedAppend, rtdb_fold_persisted::persisted::ReadFootprint)> {
        let TransactionRecord::Tx(tx) = self.judged.record();
        let appendable = Appendable::after(before, tx)?;
        let prepared = PreparedAppend(Box::new(PreparedAppendInner {
            judged: self.judged, meta: self.meta, sections: self.sections, looked_up: self.looked_up, _appendable: appendable,
        }));
        Ok((prepared, self.footprint))
    }
}

impl PreparedAppend {
    pub fn position(&self) -> u64 { self.cut().basis.position() }
    pub fn record(&self) -> &TransactionRecord { self.0.judged.record() }
    /// The rows staged from the record.
    pub fn write(&self) -> &StagedWrite { self.0.judged.rows() }
    /// The entry the record appends: its metadata sections as its staged write built them, then its batch.
    pub fn entry(&self) -> Result<rtdb_history::Entry> { self.record().entry(&self.0.sections) }
    pub fn into_record(self) -> TransactionRecord { self.0.judged.into_parts().0 }
    pub(crate) fn into_parts(self) -> (Judged<TransactionRecord, Arc<StagedWrite>>, SharedSections) { (self.0.judged, self.0.sections) }
    pub(crate) fn can_defer_entry(&self) -> bool {
        let TransactionRecord::Tx(tx) = self.record();
        state_step::can_defer_entry_parts(
            tx.metadata.is_empty(),
            tx.receipt.erasure.is_none(),
            self.0.sections.only_addresses(),
            tx.check_owner_sections().is_ok(),
        )
    }
    pub fn meta(&self) -> &Arc<DbHead> { &self.0.meta }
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

/// State folded from a single stream. A caller resolves at its fresh committed prefix.
#[derive(Clone)]
pub struct TransactState {
    reports: Arc<crate::unexplained::Reports>,
    head: Held<HeadState>,
    memory: Arc<MemoryBudget>,
    /// The notice the latest erase folded here owes, which its writer writes before acknowledging.
    owed: OwedErase<OwedNotice>,
    /// How long an adapter receipt answers a retry, before the readable history window caps it.
    adapter_receipt_retention: std::time::Duration,
    /// `domainStorage.legalErasureBound`: the bound this state's decisions stamp an erase's legal deadline with. Replay and a
    /// follower never consult it: a record carries the deadline it stamped.
    legal_erasure_bound: std::time::Duration,
    /// The reads the next record applied derives its index entries from, prefetched at this head ahead of its
    /// synchronous apply ([`Self::index_reads`]).
    index_reads: Option<ReadSet>,
}

/// What one record changes in a [`TransactState`].
type StateChange<'a> = RecordChange<Records, &'a StagedWrite, Arc<DbHead>, (rtdb_storage_encoding::coord::Version, CatalogEvent), OwedNotice>;

/// A decision's view of the state it decides at: the (speculative) head and the reads fetched for it.
pub(crate) struct View<'a> {
    pub(crate) head: &'a HeadState,
    pub(crate) cut: Cut,
    pub(crate) reads: &'a Reads<'a>,
}

impl<'v> View<'v> {
    pub(crate) fn meta(&self) -> &DbHead { &self.head.meta }

    pub(crate) fn receipt(&self, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Result<Slot<'v>> {
        self.receipt_at(Place::Home, namespace, key)
    }

    /// The stored receipt under `(namespace, key)` at `anchor`, its body or its redacted occupancy.
    pub(crate) fn receipt_at(&self, anchor: Place, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Result<Slot<'v>> {
        Slot::read(self, anchor, namespace, key)
    }

    /// The cut of an applied basis, including the control records after the last batch.
    pub(crate) fn exact(&self, basis: Basis) -> Result<Cut> {
        exact(self.reads, self.cut, basis)
    }
}

/// The time of the version of `head`, whose batch is the newest one there. `None` where only the batch index knows it.
fn newest_batch_time(meta: &DbHead, head: Cut) -> Option<Option<Timestamp>> {
    let version = head.basis.version();
    let restore = meta.restore_links().find(|link| stands_on(link.marker.0, version.0));
    rtdb_fold_persisted::persisted::trailing_data_time(head, restore, meta.starts_below_root(version))
}

/// The cut of `basis`, also where a restore undid it. A caller that answers from the cut asks [`DbHead::check_not_undone`] too.
pub(crate) fn exact(reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    named_cut(reads, head, basis, None)
}

/// The cut that `basis` names. `undone` is the refusal of the restore that undid it.
fn named_cut(reads: &Reads<'_>, head: Cut, basis: Basis, undone: Option<Anomaly>) -> Result<Cut> {
    let observed = reads.head();
    let applied = head.frontier(observed.applied_version());
    // A fork that has written nothing yet starts at its parent's root, and reads less of it than its own version says.
    let below_root = observed.meta.starts_below_root(head.basis.version());
    let same_database = basis.database_id() == head.basis.database_id();
    let source = claim_source(same_database, undone, basis.position(), head.basis.position(), applied.0, below_root)?;
    selected_cut(reads, head, basis, source, applied.0, below_root)
}

fn selected_cut(reads: &Reads<'_>, head: Cut, basis: Basis, source: CutSource, applied: u64, below_root: bool) -> Result<Cut> {
    match source {
        CutSource::Unknown => Err(Anomaly::from_code(rtdb_fold_persisted::errors::UNKNOWN_BASIS, "The basis is not an applied cut of this history")),
        CutSource::Head => Ok(head),
        CutSource::Trailing => trailing_cut(reads, head, basis, applied, below_root),
        CutSource::Recorded => recorded_cut(reads, basis),
    }
}

fn recorded_cut(reads: &Reads<'_>, basis: Basis) -> Result<Cut> {
    let position = basis.position();
    let found = reads.batch_time(position)?.map(|time| time.0);
    let time = recorded_time(found, position).ok_or_else(|| {
        Anomaly::from_code(rtdb_fold_persisted::errors::UNKNOWN_BASIS, "No retained batch time establishes the requested cut")
    })?;
    Ok(Cut { basis, system_time: Timestamp(time) })
}

fn trailing_cut(reads: &Reads<'_>, head: Cut, basis: Basis, applied: u64, below_root: bool) -> Result<Cut> {
    let observed = reads.head();
    let version_floor = observed.meta.floor_version();
    let history = rtdb_history::basis::History::new(Basis::new(head.basis.database_id(), applied),
        version_floor, Some(observed.catalog().fold().read_floor()));
    let restores = observed.meta.restore_links().collect::<Vec<_>>();
    let latest = restores.iter().copied().find(|restore| stands_on(restore.marker.0, basis.version().0));
    let opened = history.open_basis(rtdb_history::basis::BasisSelector::Exact(basis.version()), &restores,
        |cut| {
            let time = match rtdb_fold_persisted::persisted::trailing_data_time(head, latest, below_root) {
                Some(time) => time,
                None => reads.batch_time(cut.position())?,
            };
            Ok((time, ()))
        })?;
    Ok(Cut { basis: opened.cut(), system_time: state_step::trailing_time(opened.recorded_time(), Timestamp::MIN) })
}

/// The cut a claim's basis names. A basis of this database that an in-place restore undid is refused first
/// ([`claim_source`]); any other is [`exact`]'s.
pub(crate) fn claim_cut(meta: &DbHead, reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    named_cut(reads, head, basis, meta.check_not_undone(basis.position()).err())
}

/// Reads of rows by the rules every guard and constraint uses: before a decision, at [`View`];
/// during one, at [`Candidate`] with its own writes on top.
pub(crate) trait Rows {
    fn meta(&self) -> &DbHead;
    fn reads(&self) -> &Reads<'_>;
    fn head(&self) -> Cut;
    /// The versions of one entity that stand at the head from `from` on, newest first, in the table's current generation.
    fn standing(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<Vec<Version>>;
    /// Every entity of a table, for whole-table predicates.
    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>>;
    /// Entities in `range` visible at `at`, counted beyond `range.n` only as far as needed.
    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64>;

    fn row(&self, table: &TableRef, id: &EntityId, at: Timestamp) -> Result<Option<Version>>;

    fn count_at_most(&self, range: &CountRange, default_at: Timestamp) -> Result<bool> {
        let index = checked_count_index(self.meta(), range)?;
        let at = state_step::range_time(range.valid_at.map(|time| time.0), default_at.0);
        let count = self.count(range, index, Timestamp(at))?;
        Ok(state_step::range_fits(count, range.n))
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
        Ok(Version::visible_event(self.reads.standing_events(table, id, at)?, generation, at))
    }

    fn standing(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<Vec<Version>> {
        Ok(current_generation(self.meta(), table, self.reads.standing(table, id, from)?))
    }

    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        Ok(self.reads.table(table)?.into_iter()
            .map(|(id, history)| (id, current_generation(self.meta(), table, history))).collect())
    }

    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64> {
        self.reads.count(db_writer::count_key(range, index, at))
    }
}

mod decisions {
    use super::*;

    impl TransactState {
        pub fn new(head: HeadState, memory: Arc<MemoryBudget>) -> Self {
            Self {
                reports: Arc::default(), head: Held::opened(head), memory, owed: OwedErase::none(),
                adapter_receipt_retention: super::super::ADAPTER_RECEIPT_RETENTION,
                legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND,
                index_reads: None,
            }
        }

        pub(crate) fn with_reports(mut self, reports: Arc<crate::unexplained::Reports>) -> Self {
            self.reports = reports;
            self
        }

        /// The reads applying `record` derives its index entries from (wave 46 I1, `dev/architecture/index.md`): the
        /// definition registry for typed declarations and writes, and of each row written to an indexed table the versions that
        /// stand, or its whole history where the record erases it.
        /// A follower and a replay prefetch them at the head and hand them over before the record applies.
        pub fn index_reads(&self, record: &TransactionRecord) -> BTreeSet<ReadKey> {
            let TransactionRecord::Tx(tx) = record;
            let snapshot = self.head().snapshot();
            let mut keys = BTreeSet::new();
            let mut typed_writes = tx.metadata.defines().iter().any(|(table, _)| db_writer::typed_data_table(table));
            let mut sql_vector_rows = false;
            let mut placements = BTreeMap::new();
            for effect in &tx.effects {
                self.collect_effect_index_read(tx, effect, snapshot, &mut placements, &mut typed_writes, &mut sql_vector_rows, &mut keys);
            }
            self.complete_index_reads(tx, typed_writes, sql_vector_rows, &mut keys);
            keys
        }

        fn complete_index_reads(&self, tx: &ResolvedTransact, typed_writes: bool, sql_vector_rows: bool, keys: &mut BTreeSet<ReadKey>) {
            let statistics = self.needs_erase_statistics_reads(tx);
            if state_step::index_reads_needs_definitions(typed_writes, statistics) {
                self.collect_definition_read(tx, statistics, keys);
            }
            if state_step::index_reads_needs_routers(typed_writes, statistics, sql_vector_rows) {
                router_reads(self.head().snapshot(), keys);
            }
        }

        fn collect_definition_read(&self, tx: &ResolvedTransact, statistics: bool, keys: &mut BTreeSet<ReadKey>) {
            let registry = crate::typed::cells::definitions_table_ref();
            let writes = tx.effects.iter().any(|effect| effect.written_table() == Some(registry));
            if state_w47_step::registry_bypass(writes, statistics) || crate::typed::derive::cached_registry(self.head()).is_none() {
                keys.insert(whole_table(registry));
            }
        }

        fn needs_erase_statistics_reads(&self, tx: &ResolvedTransact) -> bool {
            tx.effects.iter().any(|effect| needs_legacy_typed_erase(tx, effect))
                || tx.text_erase().is_some_and(|evidence| crate::typed::derive::unheld_corrections(&self.head().meta, evidence).next().is_some())
        }

        #[allow(clippy::too_many_arguments)]
        fn collect_effect_index_read<'e>(
            &self, tx: &ResolvedTransact, effect: &'e Effect, snapshot: &rtdb_fold_persisted::snapshot::Snapshot,
            placements: &mut BTreeMap<&'e TableRef, &'e rtdb_storage_encoding::id::PlacementClass>,
            typed_writes: &mut bool, sql_vector_rows: &mut bool, keys: &mut BTreeSet<ReadKey>,
        ) {
            *typed_writes |= Self::record_placement(effect, placements);
            let Some(table) = effect.written_table() else { return };
            let typed = db_writer::typed_data_table(table);
            let sql = self.index_definition(tx, table);
            if !Self::needs_table_read(tx, sql, typed) { return; }
            let class = match placements.get(table) { Some(class) => *class, None => snapshot.placement(table) };
            let Some(iid) = self.effect_index_iid(tx, table, effect, class, snapshot, sql) else { return };
            self.insert_effect_index_key(tx, table, effect, class, iid, sql, typed, typed_writes, sql_vector_rows, keys);
        }

        fn record_placement<'e>(
            effect: &'e Effect, placements: &mut BTreeMap<&'e TableRef, &'e rtdb_storage_encoding::id::PlacementClass>,
        ) -> bool {
            let Effect::Place { table, placement } = effect else { return false };
            placements.insert(table, placement);
            db_writer::typed_data_table(table)
        }

        fn needs_table_read(tx: &ResolvedTransact, sql: Option<&BranchTable>, typed: bool) -> bool {
            let ordered = sql.is_some_and(|definition| !definition.indexes.is_empty());
            let maintained = sql.into_iter().flat_map(|def| def.maintained_sql_indexes(tx.receipt.system_time.0))
                .any(|declaration| rtdb_fold_persisted::index::sql::maintained_kind(&declaration.kind));
            state_step::index_reads_needs_table(typed, ordered, maintained)
        }

        fn index_read_from(effect: &Effect, head_time: Timestamp) -> Timestamp {
            match effect {
                Effect::Put { valid, .. } | Effect::Delete { valid, .. } | Effect::DeletePlaced { valid, .. } => valid.lower().min(head_time),
                Effect::Erase { .. } | Effect::EraseVersions { .. } | Effect::EraseIid { .. } | Effect::CountGroup { .. }
                | Effect::Place { .. } | Effect::CensusIndex { .. } | Effect::FamilyErase { .. }
                | Effect::RowsOwed { .. } | Effect::FoldExpired { .. } => Timestamp::MIN,
            }
        }

        fn maintains_search(tx: &ResolvedTransact, sql: Option<&BranchTable>) -> bool {
            sql.into_iter().flat_map(|def| def.maintained_sql_indexes(tx.receipt.system_time.0))
                .any(|declaration| declaration.kind == rtdb_schema_vocab::index_declaration::SEARCH_KIND)
        }

        fn invalidates_checkpoint(&self, tx: &ResolvedTransact, table: &TableRef) -> bool {
            tx.text_erase().is_none_or(|evidence| {
                state_w47_step::checkpoint_sources(evidence.has_sources(), self.head().meta.has_unbacked_text_checkpoints(table))
            })
        }

        fn effect_index_iid(
            &self, tx: &ResolvedTransact, table: &TableRef, effect: &Effect, class: &rtdb_storage_encoding::id::PlacementClass,
            snapshot: &rtdb_fold_persisted::snapshot::Snapshot, sql: Option<&BranchTable>,
        ) -> Option<rtdb_storage_encoding::id::Iid> {
            let Effect::EraseVersions { iid, .. } = effect else {
                return written_effect_iid(effect, table, class, snapshot);
            };
            // Only legacy SQL checkpoint invalidation needs the erased version to locate its place.
            let placed = class.column().is_some_and(|column| column != "_id");
            state_w47_step::erased_version_read(placed, self.invalidates_checkpoint(tx, table), Self::maintains_search(tx, sql))
                .then_some(*iid)
        }

        #[allow(clippy::too_many_arguments)]
        fn insert_effect_index_key(
            &self, tx: &ResolvedTransact, table: &TableRef, effect: &Effect, class: &rtdb_storage_encoding::id::PlacementClass,
            iid: rtdb_storage_encoding::id::Iid, sql: Option<&BranchTable>, typed: bool,
            typed_writes: &mut bool, sql_vector_rows: &mut bool, keys: &mut BTreeSet<ReadKey>,
        ) {
            let sql_indexes = || sql.into_iter().flat_map(|definition| definition.maintained_sql_indexes(tx.receipt.system_time.0));
            let locates = state_w47_step::index_history(effect.is_erase(), class.is_home(), Self::maintains_search(tx, sql));
            let from = Self::index_read_from(effect, self.head().cut().system_time);
            keys.insert(if locates { history_read(table, iid) } else { row_read(table, iid, from) });
            *typed_writes |= typed;
            *sql_vector_rows |= sql_indexes().any(|declaration| declaration.kind == rtdb_format_keys::vector_index_spec::VECTOR_KIND);
        }

        /// Prefetches at this state's head the reads applying `record` derives its index entries from
        /// ([`Self::index_reads`]) through `buffers` and hands them over ([`Self::with_index_reads`]). The answer holds their
        /// memory until the record is applied.
        async fn prefetch_index_reads(
            &mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, record: &TransactionRecord,
        ) -> Result<Option<Admission>> {
            let Some((reads, funded)) = self.derivation_reads(buffers, record).await? else { return Ok(None) };
            self.with_index_reads(reads);
            Ok(Some(funded))
        }

        /// What [`Self::prefetch_index_reads`] hands over and the memory that it holds, or `None` for a record that derives no
        /// entry.
        ///
        /// The record is ordered, so no size of its reads is refused. Reads that the node has no room for wait for their turn
        /// instead. The first attempt gives up everything it read before it waits, and the second already has the turn, so no
        /// replay waits for another while that one waits for it.
        pub(in crate::transact) async fn derivation_reads(
            &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, record: &TransactionRecord,
        ) -> Result<Option<(ReadSet, Admission)>> {
            let TransactionRecord::Tx(tx) = record;
            let keys = self.index_reads(record);
            if keys.is_empty() {
                return Ok(None);
            }
            let mut admission = Admission::read(&self.memory.replay_overdraft())?;
            let mut reads = self.read_to_apply(buffers, tx, &keys, &mut admission).await;
            if reads.as_ref().is_err_and(|refused| refused.code == rtdb_budget::errors::ERASE_RESERVE_LENT) {
                drop(admission);
                admission = Admission::read(&self.memory.replay_overdraft_in_turn().await)?;
                reads = self.read_to_apply(buffers, tx, &keys, &mut admission).await;
            }
            Ok(Some((reads?, admission)))
        }

        async fn read_to_apply(
            &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, tx: &ResolvedTransact, keys: &BTreeSet<ReadKey>,
            admission: &mut Admission,
        ) -> Result<ReadSet> {
            let reads = prefetch(self.head(), buffers, keys, self.head().cut(), admission).await?;
            let mut bootstrap = self.sql_epoch_bootstrap_reads(tx, keys, &reads)?;
            let registry = crate::typed::cells::definitions_table_ref();
            let cached = crate::typed::derive::cached_registry(self.head());
            if cached.is_some() || reads.try_range(registry, &[], &[]).is_some() {
                bootstrap.extend(self.epoch_bootstrap_reads(tx, &reads, cached)?);
            }
            if bootstrap.is_empty() { return Ok(reads); }
            prefetch(self.head(), buffers, &bootstrap, reads, admission).await
        }

        /// The names of the typed text indexes at this head, for a control record whose `evidence` corrects numbers that are not
        /// held here. Any other record needs none.
        pub(crate) async fn text_index_names(
            &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, evidence: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
        ) -> Result<crate::typed::derive::TextIndexes> {
            use crate::typed::{cells, derive};

            let meta = &self.head().meta;
            if evidence.is_none_or(|evidence| derive::unheld_corrections(meta, evidence).next().is_none()) { return Ok(Default::default()); }
            let registry = cells::definitions_table_ref();
            let mut admission = replay_admission()?;
            let reads = prefetch(self.head(), buffers, &BTreeSet::from([whole_table(registry)]), self.head().cut(), &mut admission).await?;
            let definitions = derive::registry_definitions(
                reads.range(registry, &[], &[])?.iter().filter_map(|(_, events)| events.first()),
            )?;
            Ok(derive::TextIndexes::of(&definitions, meta, self.head().cut().system_time.0))
        }

        fn index_definition<'a>(&'a self, tx: &'a ResolvedTransact, table: &TableRef) -> Option<&'a BranchTable> {
            self.effective_definition(tx, table).filter(|definition| !definition.dropped)
        }

        fn effective_definition<'a>(&'a self, tx: &'a ResolvedTransact, table: &TableRef) -> Option<&'a BranchTable> {
            tx.metadata.defines().iter().find(|(name, _)| name == table).map(|(_, definition)| definition)
                .or_else(|| self.head().meta.table(table))
        }

        fn sql_text_definition<'a>(&'a self, tx: &'a ResolvedTransact, table: &TableRef) -> Option<&'a BranchTable> {
            let time = tx.receipt.system_time.0;
            self.index_definition(tx, table).filter(|definition| {
                self.head().snapshot().contains_table(table)
                    && definition.maintained_sql_indexes(time).any(|declaration| declaration.kind == rtdb_schema_vocab::index_declaration::SEARCH_KIND)
            })
        }

        #[allow(clippy::too_many_arguments)]
        fn collect_sql_place_bootstrap(
            &self, tx: &ResolvedTransact, table: &TableRef, definition: &BranchTable, place: &[u8],
            reads: &ReadSet, asked: &mut BTreeSet<(TableRef, Vec<u8>)>, bootstrap: &mut BTreeSet<ReadKey>,
        ) -> Result<()> {
            if !asked.insert((table.clone(), place.to_vec())) { return Ok(()); }
            let time = tx.receipt.system_time.0;
            match crate::index_settlement::needs_epoch_rows(&self.head().meta, definition, table, place, time, tx.text_erase(), tx.text_writes())? {
                EpochRows::Table => { bootstrap.insert(whole_table(table)); }
                EpochRows::Due(rows) => bootstrap.extend(rows.into_iter().map(|iid| row_read(table, iid, self.head().cut().system_time)).filter(|key| !reads.contains(key))),
            }
            Ok(())
        }

        fn sql_key_events<'k, 'r>(
            key: &'k ReadKey, reads: &'r ReadSet,
        ) -> Result<Option<(&'k TableRef, &'r [rtdb_format::event::StoredEvent])>> {
            match key {
                ReadKey::Point { table, iid } => Ok(Some((table, reads.point(table, *iid)?))),
                ReadKey::Believed { table, iid, from } => Ok(Some((table, reads.standing(table, *iid, *from)?))),
                ReadKey::Since { .. } | ReadKey::Carriers(_) | ReadKey::Shown(_) | ReadKey::Keys { .. }
                | ReadKey::Range { .. } | ReadKey::Seek { .. } | ReadKey::Count { .. } | ReadKey::Receipt { .. }
                | ReadKey::BatchTime { .. } | ReadKey::Coverage { .. } => Ok(None),
            }
        }

        fn collect_sql_key_bootstrap(
            &self, tx: &ResolvedTransact, key: &ReadKey, reads: &ReadSet,
            asked: &mut BTreeSet<(TableRef, Vec<u8>)>, bootstrap: &mut BTreeSet<ReadKey>,
        ) -> Result<()> {
            let Some((table, events)) = Self::sql_key_events(key, reads)? else { return Ok(()) };
            let Some(definition) = self.sql_text_definition(tx, table) else { return Ok(()) };
            let class = self.head().snapshot().placement(table);
            if class.is_home() { return self.collect_sql_place_bootstrap(tx, table, definition, b"", reads, asked, bootstrap); }
            self.collect_sql_events(tx, table, definition, events, reads, asked, bootstrap)
        }

        #[allow(clippy::too_many_arguments)]
        fn collect_sql_events(
            &self, tx: &ResolvedTransact, table: &TableRef, definition: &BranchTable, events: &[rtdb_format::event::StoredEvent],
            reads: &ReadSet, asked: &mut BTreeSet<(TableRef, Vec<u8>)>, bootstrap: &mut BTreeSet<ReadKey>,
        ) -> Result<()> {
            for event in events {
                if let rtdb_format::event::StoredOperation::Put(cells) = &event.operation {
                    self.collect_sql_put_bootstrap(tx, table, definition, cells, reads, asked, bootstrap)?;
                }
            }
            Ok(())
        }

        #[allow(clippy::too_many_arguments)]
        fn collect_sql_put_bootstrap(
            &self, tx: &ResolvedTransact, table: &TableRef, definition: &BranchTable, cells: &StructFields<Value>,
            reads: &ReadSet, asked: &mut BTreeSet<(TableRef, Vec<u8>)>, bootstrap: &mut BTreeSet<ReadKey>,
        ) -> Result<()> {
            let class = self.head().snapshot().placement(table);
            let place = rtdb_fold_persisted::index::sql::put_place(table, class, cells)?;
            self.collect_sql_place_bootstrap(tx, table, definition, &place, reads, asked, bootstrap)
        }

        fn collect_sql_effect_bootstrap(
            &self, tx: &ResolvedTransact, effect: &Effect, reads: &ReadSet,
            asked: &mut BTreeSet<(TableRef, Vec<u8>)>, bootstrap: &mut BTreeSet<ReadKey>,
        ) -> Result<()> {
            let Effect::Put { table, cells, .. } = effect else { return Ok(()) };
            let Some(definition) = self.sql_text_definition(tx, table) else { return Ok(()) };
            if !self.head().snapshot().placement(table).is_home() {
                return self.collect_sql_put_bootstrap(tx, table, definition, cells, reads, asked, bootstrap);
            }
            Ok(())
        }

        fn sql_epoch_bootstrap_reads(
            &self, tx: &ResolvedTransact, keys: &BTreeSet<ReadKey>, reads: &ReadSet,
        ) -> Result<BTreeSet<ReadKey>> {
            let (mut bootstrap, mut asked) = (BTreeSet::new(), BTreeSet::new());
            for key in keys {
                self.collect_sql_key_bootstrap(tx, key, reads, &mut asked, &mut bootstrap)?;
            }
            for effect in &tx.effects {
                self.collect_sql_effect_bootstrap(tx, effect, reads, &mut asked, &mut bootstrap)?;
            }
            Ok(bootstrap)
        }

        #[allow(clippy::too_many_arguments)]
        fn epoch_bootstrap_asked(
            &self, tx: &ResolvedTransact, table: &TableRef, place: &[u8],
            target: &rtdb_index::derive::IndexTarget<'_, rtdb_schema::model::ColumnDef>,
            visibility: Option<&str>, begun: &BTreeSet<rtdb_index::section::SectionKey>,
        ) -> Asked {
            use crate::typed::derive;
            let forgets = state_w47_step::epoch_forgotten(begun.contains(&target.key), derive::name_left_behind(&self.head().meta, &target.key, &target.projection));
            let told = tx.text_writes().is_some_and(|updates| {
                derive::recorded_name(&target.key, &target.projection, updates.projections())
                    .is_some_and(|name| state_w47_step::projection_told(name == target.key, updates.covers(&name, place)))
            });
            let retiring = tx.text_erase().is_some_and(|evidence| state_w47_step::retiring_place(evidence.has_sources(), evidence.covers_place(table, place)));
            Asked {
                held: derive::typed_held(self.head().meta.current_text_checkpoint(&target.key, place, visibility)),
                due: false, forgets, told, retiring,
            }
        }

        #[allow(clippy::too_many_arguments)]
        fn target_needs_epoch_bootstrap(
            &self, tx: &ResolvedTransact, legacy_erase: bool, table: &TableRef, place: &[u8],
            target: &rtdb_index::derive::IndexTarget<'_, rtdb_schema::model::ColumnDef>,
            visibility: Option<&str>, begun: &BTreeSet<rtdb_index::section::SectionKey>,
        ) -> bool {
            let text = matches!(target.projection.kind, rtdb_index::projection::Kind::Text { .. });
            let covered = tx.text_erase().is_some_and(|evidence| evidence.covers(&target.key, place));
            if !state_w47_step::bootstrap_candidate(text, covered) { return false; }
            legacy_erase
                || text_place_step::Rows::All == rows_to_read(self.epoch_bootstrap_asked(tx, table, place, target, visibility, begun))
        }

        fn epoch_metadata<'a>(&'a self, tx: &'a ResolvedTransact, table: &TableRef) -> (u64, Option<&'a str>) {
            let definition = self.effective_definition(tx, table);
            let generation = definition.map_or(0, |definition| definition.generation);
            let visibility = definition.and_then(|definition| definition.visibility.as_ref()).map(|v| v.column.as_str());
            (generation, visibility)
        }

        fn epoch_bootstrap_reads(
            &self, tx: &ResolvedTransact, reads: &ReadSet, cached: Option<crate::typed::derive::CachedRegistry>,
        ) -> Result<BTreeSet<ReadKey>> {
            use crate::typed::derive;

            let (definitions, replaced) = epoch_definitions_with_tx_puts(tx, reads, cached)?;
            let mut keys = BTreeSet::new();
            for effects in tx.effects.chunk_by(|a, b| a.written_table() == b.written_table()) {
                let Some(table) = effects.first().and_then(Effect::written_table) else { continue };
                let Some((name, defined)) = derive::typed_registry_entry(&definitions, table) else { continue };
                if !derive::declares_text(defined, tx.receipt.system_time.0) { continue; }
                if !state_w47_step::epoch_available(defined.def.valid_time(), self.head().snapshot().contains_table(table)) { continue; }
                self.table_epoch_reads(tx, table, defined, replaced.get(name), effects, &mut keys);
            }
            Ok(keys)
        }

        /// One set of projections per run of a table, with a single text target kept inline.
        fn table_epoch_reads(
            &self, tx: &ResolvedTransact, table: &TableRef, defined: &rtdb_schema::model::Defined,
            replaced: Option<&Option<rtdb_schema::model::Defined>>, effects: &[Effect], keys: &mut BTreeSet<ReadKey>,
        ) {
            use crate::typed::derive;

            let mut places = effects.iter().filter_map(|effect| effect_epoch_place(tx.text_erase(), effect)).peekable();
            if places.peek().is_none() { return; }
            let time = tx.receipt.system_time.0;
            let (generation, visibility) = self.epoch_metadata(tx, table);
            let begun = replaced.map_or_else(BTreeSet::new, |previous| {
                derive::begun_text_sections(previous.as_ref(), defined, generation, time)
            });
            let mut targets = rtdb_typed_index::index_projection::index_targets(defined, generation, time)
                .filter(|target| matches!(target.projection.kind, rtdb_index::projection::Kind::Text { .. }));
            let Some(first) = targets.next() else { return };
            let rest: Vec<_> = targets.collect();
            let mut previous = None;
            for current in places {
                if previous.as_ref() == Some(&current) { continue; }
                let (place, legacy) = &current;
                let needs = std::iter::once(&first).chain(&rest)
                    .any(|target| self.target_needs_epoch_bootstrap(tx, *legacy, table, place, target, visibility, &begun));
                if needs {
                    let (lo, hi) = derive::epoch_place_range(place);
                    keys.insert(ReadKey::Range { table: table.clone(), lo, hi });
                }
                previous = Some(current);
            }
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
            let _funded = self.prefetch_index_reads(buffers, &record).await?;
            self.apply_staged(position, record)
        }

        /// Hands over the reads ([`Self::index_reads`]) the record applied next derives its index entries from, read at
        /// this state's head. A record writing a typed table with none read there refuses `rtdb/read-set-miss`: no entry is
        /// derived from a guess.
        pub fn with_index_reads(&mut self, reads: ReadSet) { self.index_reads = Some(reads); }

        /// This state, keeping adapter receipts for `retention` instead of [`super::super::ADAPTER_RECEIPT_RETENTION`].
        pub fn with_adapter_receipt_retention(mut self, retention: std::time::Duration) -> Self {
            self.adapter_receipt_retention = retention;
            self
        }

        pub fn adapter_receipt_retention(&self) -> std::time::Duration { self.adapter_receipt_retention }

        /// This state, whose decisions stamp an erase's legal deadline with `bound` (`domainStorage.legalErasureBound`) instead of
        /// the default [`rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND`]. The deadline a decision stamps is the receipt's and the
        /// ledger entry's from then on, whatever bound a later state holds.
        pub fn with_legal_erasure_bound(mut self, bound: std::time::Duration) -> Self {
            self.legal_erasure_bound = bound;
            self
        }

        pub fn legal_erasure_bound(&self) -> std::time::Duration { self.legal_erasure_bound }

        pub fn head(&self) -> &HeadState { self.head.get() }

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
            let meta = Arc::new(fold(self.head().meta.as_ref())?);
            let raised = meta.raised_floor().filter(|raised| raised.time > self.head().catalog().fold().read_floor());
            let mut head = self.head().clone().with_meta(meta);
            if let Some(raised) = raised {
                let catalog = Arc::new(head.catalog().with_floor_raised(raised.time));
                head = head.with_catalog(catalog);
            }
            self.replace_head(head)
        }

        /// Another image of the prefix this state applied, in its head's place.
        pub(crate) fn replace_head(&mut self, next: HeadState) -> Result<()> {
            self.head = self.head.replaced(next, head_cut, HeadState::keeping_witness_of).ok_or_else(invalid_record)?;
            Ok(())
        }

        /// The last applied cut.
        pub fn cut(&self) -> Cut { head_cut(self.head()) }

        pub fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

        /// Adopts the writer's head once it has absorbed or flushed what this state applied. The
        /// head must be at exactly the applied cut: only its representation may change.
        pub fn rebase(&mut self, head: HeadState) -> Result<()> {
            let applied_version = self.head().applied_version();
            let head = head.keeping_successors_of(self.head());
            self.replace_head(if state_step::rebase_needs_applied_version(head.applied_version().0, applied_version.0) {
                head.with_applied_version(applied_version)
            } else {
                head
            })
        }

        /// The keys a first resolve round of `request` reads. Rounds that depend on earlier reads
        /// (derives, closure folds) ask for the rest through [`Resolved::NeedReads`]. A scoped
        /// request passes its authority: its receipt lives in the admitted namespace.
        pub fn read_keys<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
            &self, request: &GuardedWriteOf<S>, authority: Option<WriteAuthority>,
        ) -> BTreeSet<ReadKey> {
            read_keys(&self.head().meta, self.head().snapshot(), request, authority)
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
            claims: &dyn ClaimVerifier, authority: WriteAuthority,
        ) -> Result<Resolved> {
            self.resolve_with(request, reads, position, now, features, claims, Some(authority))
        }

        #[cfg(test)]
        #[allow(clippy::too_many_arguments)]
        fn resolve_with(
            &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
            claims: &dyn ClaimVerifier, authority: Option<WriteAuthority>,
        ) -> Result<Resolved> {
            // `now` is the caller's keeper sample taken as a point witness: its upper bound is the ceiling an erase decided
            // here is stamped at, and its lower bound admits the binding of a new unit.
            let input = Input { request, position, time: None, census_moment: None, witnessed_lower: Some(now), witnessed_upper: Some(now), now, features, claims, authority, visibility: None, counter_epoch: Some(rtdb_storage_encoding::coord::WriterEpoch(1)), legal_erasure_bound: self.legal_erasure_bound, answer_replays: None };
            resolve(self.head(), &self.memory, self.adapter_receipt_retention, reads, input)
        }

        pub fn apply(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
            self.apply_staged(position, record).map(|applied| applied.receipt)
        }

        /// Folds one committed record. A published record's staged write is applied to this state's
        /// head and returned for the writer's live index.
        pub fn apply_staged(&mut self, position: u64, record: TransactionRecord) -> Result<Applied> {
            let (TransactionRecord::Tx(tx), write) = super::super::publication::publish(record, |TransactionRecord::Tx(tx)| {
                let checked = Checked::after(self.head(), position, tx, &self.reports)?;
                self.install_record(checked)
            })?;
            Ok(Applied {
                receipt: Some(tx.receipt),
                effects: tx.effects,
                staged: Some(write),
            })
        }

        /// Adopts a decision that no writer has queued.
        pub fn adopt_prepared(&mut self, prepared: &PreparedAppend) -> Result<Receipt> {
            let TransactionRecord::Tx(tx) = prepared.record();
            self.adopt_with_proof(tx, prepared.write(), Arc::clone(prepared.meta()), prepared.cut(), Some(&prepared.0._appendable))?;
            Ok(tx.receipt.clone())
        }

        /// Install a decision whose caller needs no journal entry or staged rows afterwards.
        /// The reply takes the record's key and evidence with it.
        pub fn adopt_owned(&mut self, prepared: PreparedAppend) -> Result<Receipt> {
            let inner = prepared.0;
            let TransactionRecord::Tx(tx) = inner.judged.record();
            let write = inner.judged.installable().ok_or_else(invalid_record)?;
            self.adopt_with_proof(tx, write, inner.meta, tx.receipt.timed_cut(), Some(&inner._appendable))?;
            let (TransactionRecord::Tx(tx), _) = inner.judged.into_parts();
            Ok(tx.receipt)
        }

        pub(crate) fn adopt(&mut self, tx: &ResolvedTransact, write: &StagedWrite, meta: Arc<DbHead>, cut: Cut) -> Result<Receipt> {
            self.adopt_with_proof(tx, write, meta, cut, None)?;
            Ok(tx.receipt.clone())
        }

        fn check_appendable<'a>(
            &self, tx: &'a ResolvedTransact, position: u64, appendable: Option<&Appendable>,
        ) -> Result<Checked<'a>> {
            match appendable.and_then(|proof| Checked::from_appendable(self.head(), position, tx, proof, &self.reports)) {
                Some(checked) => Ok(checked),
                None => Checked::after(self.head(), position, tx, &self.reports),
            }
        }

        fn adopt_with_proof(
            &mut self, tx: &ResolvedTransact, write: &StagedWrite, meta: Arc<DbHead>, cut: Cut,
            appendable: Option<&Appendable>,
        ) -> Result<()> {
            let position = cut.basis.position();
            let checked = self.check_appendable(tx, position, appendable)?;
            if meta.head() != cut || !db_writer::matches_staged_cut(cut, tx.receipt.timed_cut(), write.tx_key())? {
                return Err(invalid_record());
            }
            self.install(GroupChange::first(self.change(checked, write, meta)?), None)
        }

        fn extend_staged_group<'a>(
            previous: Option<GroupChange<Records, &'a StagedWrite, Arc<DbHead>, (rtdb_storage_encoding::coord::Version, CatalogEvent), OwedNotice>>, change: StateChange<'a>,
        ) -> Result<GroupChange<Records, &'a StagedWrite, Arc<DbHead>, (rtdb_storage_encoding::coord::Version, CatalogEvent), OwedNotice>> {
            match previous {
                Some(earlier) => earlier.then(change, Records::then).ok_or_else(invalid_record),
                None => Ok(GroupChange::first(change)),
            }
        }

        fn staged_group_change<'a>(
            &self, before: &HeadState, tx: &ResolvedTransact, meta: &Arc<DbHead>, rows: &[&'a StagedWrite], at: usize, count: usize,
        ) -> Result<(Option<HeadState>, StateChange<'a>)> {
            let cut = tx.receipt.timed_cut();
            let checked = Checked::after(before, cut.basis.position(), tx, &self.reports)?;
            let next = if state_step::has_successor(at, count) { Some(checked.left(before, meta)?) } else { None };
            let write = Self::bound_group_row(rows, at, cut)?;
            Ok((next, self.change(checked, write, Arc::clone(meta))?))
        }

        fn bound_group_row<'a>(rows: &[&'a StagedWrite], at: usize, cut: Cut) -> Result<&'a StagedWrite> {
            let write = *rows.get(at).ok_or_else(invalid_record)?;
            state_step::bound_write(db_writer::tx_key(cut)? == write.tx_key(), write).ok_or_else(invalid_record)
        }

        /// Folds a writer-authored group of acknowledged staged decisions in one durable live-index step. Only `rows` reaches
        /// the live tables. Each frame is checked against the head the frame before it left, never against the head before the group.
        pub(crate) fn adopt_staged_group_parts(
            &mut self,
            frames: &[(&ResolvedTransact, &Arc<DbHead>)],
            rows: &[&StagedWrite],
            witness_lo: Option<Timestamp>,
        ) -> Result<Vec<Receipt>> {
            let mut left: Option<HeadState> = None;
            let mut receipts = Vec::with_capacity(frames.len());
            let mut group: Option<GroupChange<_, _, _, _, _>> = None;

            for (at, &(tx, meta)) in frames.iter().enumerate() {
                let before = state_step::group_predecessor(left.as_ref(), self.head());
                let (next, change) = self.staged_group_change(before, tx, meta, rows, at, frames.len())?;
                left = next;
                group = Some(Self::extend_staged_group(group, change)?);
                receipts.push(tx.receipt.clone());
            }

            let Some(group) = group else { return Ok(receipts); };
            self.install(group, witness_lo)?;
            Ok(receipts)
        }

        fn take_index_reads(&mut self) -> ReadSet {
            let cut = self.head().cut();
            match self.index_reads.take() {
                Some(reads) if reads.cut() == cut => reads,
                Some(_) | None => ReadSet::empty(cut),
            }
        }

        fn install_record(&mut self, checked: Checked<'_>) -> Result<Arc<StagedWrite>> {
            let tx = checked.tx();
            let reads = self.take_index_reads();
            let (judged, (meta, sections)) = Judged::stage(tx, |tx| {
                let Staged { write, meta, sections, .. } = stage_record(self.head(), tx, Route::Replay, &self.memory, &reads)?;
                Ok::<_, Anomaly>((tx, write, (meta, sections)))
            })?;
            let (_, write) = judged.into_parts();
            if tx.appended.as_deref().is_some_and(|appended| {
                state_w47_step::sections_disagree(appended.routed, appended.agrees_with_replay(&sections, &meta))
            }) {
                return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections differ from those staging its record builds"));
            }
            self.install(GroupChange::first(self.change(checked, &write, meta)?), None)?;
            Ok(write)
        }
    }

    impl TransactState {
        /// What `checked` changes in this state, where `write` holds the rows staged from it and `meta` is the metadata it leaves.
        pub(super) fn change<'a>(&self, checked: Checked<'_>, write: &'a StagedWrite, meta: Arc<DbHead>) -> Result<StateChange<'a>> {
            let tx = checked.tx();
            let position = tx.receipt.basis.position();
            let (events, owed) = taints(&meta, tx, &tx.effects, write, position, self.head().snapshot().lineage_keys())?;
            Ok(RecordChange { records: checked.into_records(), rows: write, meta, events, owed })
        }

        /// The one step that records take, however many there are and whoever decided them. `witness_lo` is the keeper bound that
        /// the frames of a promoted group carried. A replay folds it before the record.
        fn install(
            &mut self, group: GroupChange<Records, &StagedWrite, Arc<DbHead>, (rtdb_storage_encoding::coord::Version, CatalogEvent), OwedNotice>,
            witness_lo: Option<Timestamp>,
        ) -> Result<()> {
            // The settings are those of the process. The reads were fetched for one record at one head and serve no other.
            let head = self.head();
            let GroupChange { records, rows, meta, events, owed: notice } = group;
            let meta = match witness_lo {
                Some(lo) if meta.witnessed_lo() < Some(lo) => Arc::new(meta.witnessed(lo)),
                _ => meta,
            };
            let next = head.recorded(&rows, meta)?;
            let mut owing = self.owed.clone();
            fold_owed(&mut owing, head.meta.newest_own_erase(), notice)?;
            self.install_head(records, next, events, owing)
        }

        /// A rejected catalog step must leave the predecessor available for replay.
        pub(super) fn install_head(
            &mut self, records: Records, head: HeadState, taints: Vec<(rtdb_storage_encoding::coord::Version, CatalogEvent)>, owed: OwedErase<OwedNotice>,
        ) -> Result<()> {
            let head = super::super::publication::apply_effects(head, taints, |candidate, (at, event)| {
                // A root cut while this erase was acknowledged folds its taint already: the cut's `RootPublish` follows it.
                if let CatalogEvent::Erase(taint) = &event {
                    let last = candidate.catalog().last_erase(taint.table());
                    let last_val = match last { Some(v) => v.0, None => 0 };
                    if state_step::erase_taint_already_folded(last.is_some(), last_val, at.0) {
                        return Ok(candidate);
                    }
                }
                candidate.step(at, &event)
            })?;
            self.head = self.head.appended(records, head, head_cut, HeadState::keeping_witness_of).ok_or_else(invalid_record)?;
            self.owed = owed;
            Ok(())
        }

        /// The notice the latest erase folded here owes, until a later erase replaces it.
        pub fn owed_notice(&self) -> Option<&Erase<OwedNotice>> { self.owed.notice() }
    }
}

/// Folds what one record owes, over a head whose newest erase is `before`. The next head may join this erase with that one, and
/// then no longer names it.
fn fold_owed(owed: &mut OwedErase<OwedNotice>, before: Option<rtdb_storage_encoding::coord::Version>, notice: Option<OwedNotice>) -> Result<()> {
    let Some(notice) = notice else { return Ok(()) };
    if owed.apply(notice.at().0, before.map(|at| at.0), notice) { Ok(()) } else { Err(invalid_record()) }
}

#[test]
fn rejected_erase_after_a_catalog_step_keeps_the_predecessor_and_notice() -> Result<()> {
    use rtdb_storage_encoding::coord::Version as Position;

    let store = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(4 << 20);
    let head = HeadState::empty(rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head.clone(), memory);
    let (moment, cut) = (Timestamp(30), Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(30) });
    let next = head.clone().with_meta(Arc::new(head.meta.advance_at(cut, moment)?));
    let records = || Records::of(&crate::model::RecordOrder::check(head.cut(), 3, cut, false, moment, moment).unwrap());
    let (events, notice) = Taint::erased(Position(3), Timestamp(30),
        vec![(TableRef::new("public", "docs"), rtdb_storage_encoding::id::Iid([1; 16]), 0)]);
    let mut edits = vec![(Position(1), CatalogEvent::Advance)];
    edits.extend(events.into_iter().map(|event| (Position(2), event)));
    let notice = notice.map(|rows| rows.due(Timestamp(60)));
    let mut owed = state.owed.clone();
    fold_owed(&mut owed, state.head().meta.newest_own_erase(), notice)?;
    assert!(state.install_head(records(), next.clone(), edits, owed).is_err());
    assert!(Arc::ptr_eq(state.head().catalog(), head.catalog()));
    assert!(state.owed_notice().is_none());
    assert_eq!(state.cut(), head.cut());
    state.install_head(records(), next.clone(), vec![(Position(1), CatalogEvent::Advance)], OwedErase::none())?;
    assert_eq!(state.head().catalog().at(), Position(1));
    assert_eq!(state.cut(), cut);
    assert!(state.install_head(records(), next, Vec::new(), OwedErase::none()).is_err(), "the records follow an earlier cut");
    Ok(())
}

/// The place of each row `effects` erase, by its digest, as the ledger entry of the erase names it. A row that no typed
/// storage key names has no place.
fn erased_places(effects: &[Effect], keys: &rtdb_keys::lineage::LineageKeys) -> std::collections::BTreeSet<(TableRef, rtdb_storage_encoding::id::Iid)> {
    use rtdb_storage_encoding::id::EntityId;

    effects.iter().filter_map(|effect| match effect {
        Effect::Erase { table, id: EntityId::Binary(key) }
        | Effect::EraseIid { table, id: EntityId::Binary(key), .. }
        | Effect::EraseVersions { table, id: EntityId::Binary(key), .. } => Some((table, split_ordered_component_cow(key)?.0)),
        _ => None,
    }).map(|(table, place)| (table.clone(), keys.change_place(table, &place))).collect()
}

#[test]
fn an_erase_owes_the_place_digest_of_each_row_it_names() {
    use rtdb_storage_encoding::row_key::row_key;
    use rtdb_storage_encoding::id::EntityId;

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

/// Whether a record has something to tell the catalog and the ledger. Such a record is installed alone.
pub(crate) fn tells_an_erase(write: &StagedWrite, effects: &[Effect]) -> bool {
    state_step::tells_an_erase_gate(write.has_erases(), effects.iter().any(Effect::records_erasure))
}

fn erased_versions_from_effects(effects: &[Effect]) -> Vec<(TableRef, rtdb_storage_encoding::id::Iid, EraseMark)> {
    effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, iid, versions, .. } => Some(versions.iter().map(move |version| (table.clone(), *iid, *version))),
        _ => None,
    }).flatten().collect()
}

fn attach_family_erasure_units(
    owed: Option<ErasedRows>, effects: &[Effect], at: rtdb_storage_encoding::coord::Version, t_e: Timestamp,
    part_of: Option<([u8; 16], u64)>,
) -> Option<ErasedRows> {
    if part_of.is_some() { return owed; }
    let units = crate::record_effect::closed_by(effects).into_iter().map(|digest| digest.0).collect();
    let owed = ErasedRows::with_units(owed, at, t_e, units);
    // A fork family member's resolution owes its own entry, naming the family erase it resolves and its units.
    let resolved = effects.iter().filter_map(|effect| match effect {
        Effect::FamilyErase { issuer, position, units, .. } => Some(((*issuer, *position), units.clone())),
        _ => None,
    }).collect();
    ErasedRows::with_resolution(owed, at, t_e, resolved)
}

fn kept_totals_from_effects(after: &DbHead, effects: &[Effect]) -> BTreeSet<rtdb_index::kept_total::KeptTotalIdentity> {
    effects.iter().filter_map(|effect| {
        let Effect::EraseVersions { table, kept_counts, .. } = effect else { return None };
        Some((table, kept_counts))
    }).flat_map(|(table, counts)| {
        let generation = state_w47_step::kept_generation(
            after.table(table).map(|definition| definition.generation), after.defined_at(table).map(|basis| basis.position()),
        );
        counts.iter().map(move |count| rtdb_index::kept_total::KeptTotalIdentity {
            database: after.head().basis.database_id(), table: table.clone(),
            index: count.index.clone(), generation, projection: count.projection,
        })
    }).collect()
}

fn attach_notice_metadata(
    notice: OwedNotice, tx: &ResolvedTransact, effects: &[Effect],
    at: rtdb_storage_encoding::coord::Version, keys: &rtdb_keys::lineage::LineageKeys,
) -> Result<OwedNotice> {
    let ids = match &tx.receipt.adapter {
        Some(rtdb_submit::submit::Evidence::Applied { erasures, .. }) => erasures.as_slice(),
        _ => &[],
    };
    let ordinals = super::erasure_ids::ordinals(at, ids).ok_or_else(invalid_record)?;
    // Every adoption path checked the arm and its erase ordinals before staging this notice.
    Ok(notice.with_erase_ordinals(ordinals)
        .with_places(erased_places(effects, keys)))
}

fn continuing_family(effect: &Effect) -> Option<([u8; 16], u64)> {
    let Effect::FamilyErase { issuer, position, more, .. } = effect else { return None };
    more.then_some((*issuer, *position))
}

fn finish_owed_notice(
    after: &DbHead, tx: &ResolvedTransact, effects: &[Effect], at: rtdb_storage_encoding::coord::Version,
    t_e: Timestamp, owed: Option<ErasedRows>, keys: &rtdb_keys::lineage::LineageKeys,
) -> Result<Option<OwedNotice>> {
    // A part of a resolution resolves nothing and closes nothing: to its own ledger it is an erase of exact versions.
    let part_of = effects.iter().find_map(continuing_family);
    let owed = attach_family_erasure_units(owed, effects, at, t_e, part_of);
    let rows_owed = effects.iter().any(|effect| matches!(effect, Effect::RowsOwed { .. }));
    let Some(rows) = owed else { return Ok(None) };
    let notice = rows.due(tx.receipt.erasure.ok_or_else(invalid_record)?)
        .in_parts(rows_owed, part_of)
        .with_kept_totals(kept_totals_from_effects(after, effects));
    attach_notice_metadata(notice, tx, effects, at, keys).map(Some)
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
) -> Result<(Vec<(rtdb_storage_encoding::coord::Version, CatalogEvent)>, Option<OwedNotice>)> {
    if !tells_an_erase(write, effects) { return Ok((Vec::new(), None)); }
    let at = rtdb_storage_encoding::coord::Version(position);
    let erased = write.erases()?;
    let versions = erased_versions_from_effects(effects);
    let t_e = after.head().system_time;
    let (mut taints, owed) = Taint::erased(at, t_e, erased);
    let (exact, owed) = ErasedRows::with_versions(owed, at, t_e, versions);
    taints.extend(exact);
    let owed = finish_owed_notice(after, tx, effects, at, t_e, owed, keys)?;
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
    pub(crate) authority: Option<WriteAuthority>,
    pub(crate) visibility: Option<&'a rtdb_domain::scope::DecisionScope>,
    pub(crate) answer_replays: Option<&'a super::answer_replay::AnswerReplays>,
    pub(crate) counter_epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    /// The bound an erase's receipt stamps its legal deadline with ([`TransactState::legal_erasure_bound`]).
    pub(crate) legal_erasure_bound: std::time::Duration,
}

/// Resolves `input.request` at `head`, through `set`. A decision that missed a read reports every
/// key it missed instead of its outcome, whatever that outcome would have been.
pub(super) fn resolve(
    head: &HeadState, memory: &Arc<MemoryBudget>, adapter_receipt_retention: std::time::Duration, set: &ReadSet,
    input: Input<'_>,
) -> Result<Resolved> {
    let request = input.request;
    prepare_for_request(head, memory, set, WriteDecision { input, adapter_receipt_retention }, Some(request))
}

/// What [`prepare`] runs at the view it builds. The method holds for every `'v`, so the lookup that a decision appends
/// with is one of that view.
pub(crate) trait Decide {
    fn decide<'v>(self, view: &View<'v>) -> Result<super::decide::Decision<'v>>;
}

struct WriteDecision<'a> {
    input: Input<'a>,
    adapter_receipt_retention: std::time::Duration,
}

impl Decide for WriteDecision<'_> {
    fn decide<'v>(self, view: &View<'v>) -> Result<super::decide::Decision<'v>> {
        let mut decision = super::decide::decide_request(view, self.input, self.adapter_receipt_retention)?;
        bind_decision(&mut decision, self.input.request)?;
        Ok(decision)
    }
}

/// The signed decision covers a typed refusal as well as an applied write.
pub(crate) fn bind_decision<S>(decision: &mut super::decide::Decision<'_>, request: &GuardedWriteOf<S>) -> Result<()> {
    let super::decide::Decision::Append { tx, .. } = decision else { return Ok(()) };
    tx.receipt.decision = state_w47_step::receipt_binding(request.adapter.as_ref().map(|adapter| adapter.decision));
    tx.check_owner_sections()
}

pub(crate) fn prepare(
    head: &HeadState, memory: &Arc<MemoryBudget>, set: &ReadSet, decide: impl Decide,
) -> Result<Resolved> {
    prepare_for_request::<rtdb_submit::submit::Submit>(head, memory, set, decide, None)
}

pub(crate) fn prepare_for_request<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    head: &HeadState, memory: &Arc<MemoryBudget>, set: &ReadSet, decide: impl Decide,
    request: Option<&GuardedWriteOf<S>>,
) -> Result<Resolved> {
    let reads = Reads::new(set, head);
    let view = View { head, cut: head_cut(head), reads: &reads };
    let result = decide.decide(&view);
    if let Some(misses) = decision_misses(&reads, &result) {
        return Ok(Resolved::NeedReads(misses));
    }
    match result? {
        super::decide::Decision::Answer(receipt) => Ok(Resolved::Answered(receipt)),
        super::decide::Decision::NotYet { retry_after } => Ok(Resolved::NotYet { retry_after }),
        super::decide::Decision::Append { mut tx, typed, author, time, vacant } => {
            check_decision_time(&tx, time.time())?;
            // The lookup was of this view (`'v`). It must also be of the slot this record writes.
            let looked_up = vacant.spend(&tx).ok_or_else(invalid_record)?;
            // The receipt depends on every row it writes and every row its decision read: an erase covering any of them
            // redacts its body (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
            tx.bind_receipt_units(set)?;
            let route = Route::Author { publication_intent: typed.and_then(|typed| typed.publication_intent), author };
            stage_author(head, memory, &reads, tx, route, looked_up, request)
        }
    }
}

fn author_submission<'a, S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    req: &'a GuardedWriteOf<S>, recorded: &ResolvedTransact,
) -> Option<super::adapter_resolve::AuthorSubmission<'a>> {
    let adapter = req.adapter.as_ref()?;
    let commitments = recorded.opened.author_commitments()?;
    let submit = adapter.submit.borrow();
    let fingerprint = rtdb_tx_derive::adapter::fingerprint_from_commitments(adapter, submit, commitments);
    Some(super::adapter_resolve::AuthorSubmission {
        key: &req.key,
        principal: adapter.principal,
        expected_incarnation: adapter.expected_incarnation,
        counter_actor: adapter.counter_actor,
        publication_manifest: adapter.publication_manifest,
        fingerprint,
        has_premises: commitments.premises.is_some(),
        submit,
    })
}

fn stage_author<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    head: &HeadState, memory: &Arc<MemoryBudget>, reads: &Reads<'_>, tx: Box<ResolvedTransact>,
    route: Route, looked_up: super::receipts::LookedUp, request: Option<&GuardedWriteOf<S>>,
) -> Result<Resolved> {
    let judged = Judged::stage(tx, |mut tx| {
        let Staged { write, meta, sections, ended_labels } = stage_record(head, &tx, route, memory, reads)?;
        tx.ended_labels = ended_labels;
        let sections = sections.shared();
        attach_appended_sections(&mut tx, &sections);
        Ok::<_, Anomaly>((TransactionRecord::Tx(*tx), write, (meta, sections)))
    });
    let misses = reads.misses();
    if let Some(missing) = state_step::retry_decision(misses.len(), false, misses) {
        return Ok(Resolved::NeedReads(missing));
    }
    let (judged, (meta, sections)) = judged.map_err(|cause| unrecordable(head, cause))?;
    let TransactionRecord::Tx(recorded) = judged.record();
    let author = request.and_then(|req| author_submission(req, recorded));
    let appendable = Appendable::after_with_author(head, recorded, author.as_ref())?;
    Ok(Resolved::Decided(PreparedAppend(Box::new(PreparedAppendInner { judged, meta, sections, looked_up, _appendable: appendable }))))
}

fn decision_misses<T>(reads: &Reads<'_>, result: &Result<T>) -> Option<BTreeSet<ReadKey>> {
    let misses = reads.misses();
    state_step::retry_decision(misses.len(), result.as_ref().is_err_and(db_writer::needs_reads), misses)
}

fn check_decision_time(tx: &ResolvedTransact, granted: Timestamp) -> Result<()> {
    if !keeps_grant(tx.receipt.system_time.0, granted.0) { return Err(invalid_record()); }
    Ok(())
}

fn attach_appended_sections(tx: &mut ResolvedTransact, sections: &SharedSections) {
    if state_step::record_has_appended_sections(
        sections.text_writes.is_some(), sections.text_erase.is_some(), sections.row_addresses.is_some(),
    ) {
        tx.appended = Some(sections.clone());
    }
}

/// How a record reaches its staging. [`stage_record`] takes everything else from the record, its predecessor and the
/// histories read there, so the two routes can differ only by what is named here.
///
/// Both encode the document of a put from the cells that the record carries. An author's publication intent is the one its
/// canonical request retains, and a replay derives it from the record. The text evidence and the row addresses reach the owner sections
/// and the index, and no row of a table: an author builds them and a replay takes the ones the entry carries.
pub(super) enum Route {
    Author { publication_intent: Option<[u8; 32]>, author: super::decide::author::Author },
    Replay,
}

/// The rows, metadata and owner sections `tx` writes over `base`. A decision and the replay of its record both stage here.
pub(super) fn stage_record(
    base: &HeadState, tx: &ResolvedTransact, route: Route, memory: &Arc<MemoryBudget>, histories: &dyn RowHistories,
) -> Result<Staged> {
    let appended = tx.appended.as_deref();
    let (stored, text_erase, text_writes, row_addresses, ended_labels, floor) = match route {
        Route::Author { publication_intent, author } => {
            author.stages(&tx.effects)?;
            (
                StoredReceipt::new(tx, publication_intent), None, RecordTextWrites::Author,
                RecordRowAddresses::Author, RecordEndedLabels::Author, base.catalog().fold().read_floor(),
            )
        }
        // A record read from an entry stages under the history floor its definitions were decided over, and must build
        // the metadata sections that entry carries: the same definitions and hold address.
        Route::Replay => (
            StoredReceipt::of(tx)?, tx.text_erase(), RecordTextWrites::Carried(tx.text_writes()),
            RecordRowAddresses::Replay(appended.and_then(|sections| sections.row_addresses.as_ref())),
            RecordEndedLabels::Carried(&tx.ended_labels),
            match appended.and_then(super::MetadataSections::floor) {
                Some(floor) => floor,
                None => base.catalog().fold().read_floor(),
            },
        ),
    };
    let row = stored.row(tx.receipt_units())?;
    let record = RecordBody {
        metadata: &tx.metadata, effects: &tx.effects,
        text_erase, text_writes, row_addresses, ended_labels, erase_by: tx.receipt.erasure, sweep: tx.is_expiry_sweep()?,
        settles: &tx.receipt,
    };
    stage(
        base, tx.receipt.timed_cut(), tx.census_moment, record, row, floor, memory, tx.submit_frame()?, histories,
    )
}

fn needs_legacy_typed_erase(tx: &ResolvedTransact, effect: &Effect) -> bool {
    let Some((table, key)) = crate::text_erase::erased_epoch_key(effect) else { return false };
    let Some(evidence) = tx.text_erase() else { return rtdb_storage_encoding::index_key::skip_ordered_component(key).is_some() };
    evidence.has_sources() && split_ordered_component_cow(key).is_some_and(|(place, _)| !evidence.covers_place(table, &place))
}

pub fn read_keys_for_write<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    meta: &DbHead,
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot,
    request: &GuardedWriteOf<S>,
    authority: Option<WriteAuthority>,
) -> BTreeSet<ReadKey> {
    read_keys(meta, snapshot, request, authority)
}

/// The least valid time a decision of `request` at `cut` over `meta` may inspect, bounding which historical runs
/// prefetch may skip.
pub fn read_valid_from(meta: &DbHead, request: &GuardedWrite, cut: Cut) -> Timestamp {
    super::candidate::read_valid_from(meta, request, cut)
}

fn router_reads(snapshot: &rtdb_fold_persisted::snapshot::Snapshot, keys: &mut BTreeSet<ReadKey>) {
    let routers = rtdb_index::generation::router_generations_table_ref();
    if snapshot.contains_table(routers) {
        keys.insert(whole_table(routers));
        keys.insert(whole_table(rtdb_index::generation::router_models_table_ref()));
    }
}

/// One effect's borrowed row keying, shared by every row it names.
/// An unknown locality leaves the read to the decision that validates the write.
struct PrefetchRows<'a> {
    keys: &'a rtdb_keys::lineage::LineageKeys,
    table: &'a TableRef,
    class: &'a PlacementClass,
}

impl PrefetchRows<'_> {
    fn of(&self, id: &EntityId, held: Option<&EntityId>) -> Option<Iid> {
        match locality(self.class.placed_by(), id, held) {
            Locality::Home => Some(self.keys.row_iid(self.table, id)),
            Locality::At(value) => Some(self.keys.row_iid_at(self.table, self.keys.place_of(self.class, value), id)),
            Locality::Missing => None,
        }
    }

    fn column(&self) -> Option<&str> {
        state_w47_step::locality_column(self.class.column(), self.class.placed_by_id())
    }

    fn put(&self, id: &EntityId, held: Option<&Value>) -> Option<Iid> {
        match held.filter(|_| self.column().is_some()) {
            Some(Value::Binary(bytes)) => Some(self.keys.row_iid_at(self.table, self.keys.place_binary(self.class, bytes), id)),
            Some(value) => self.of(id, Some(&value.owned_entity_id().ok()?)),
            None => self.of(id, None),
        }
    }

    fn stored_put(&self, cells: &StructFields<Value>) -> Option<Iid> {
        let id = cells.get("_id")?;
        let held = self.column().and_then(|column| cells.get(column));
        let Value::Binary(key) = id else { return self.put(&id.owned_entity_id().ok()?, held) };
        let place = match locality(self.class.placed_by(), id, held) {
            Locality::Home => Place::Home,
            Locality::At(Value::Binary(bytes)) => self.keys.place_binary(self.class, bytes),
            Locality::At(value) => self.keys.place_of(self.class, &value.owned_entity_id().ok()?),
            Locality::Missing => return None,
        };
        Some(self.keys.binary_iid_at(self.table, place, key))
    }
}

#[test]
fn borrowed_prefetch_keys_match_placement_for_native_and_stored_rows() {
    let keys = rtdb_keys::memory::lineage_keys();
    let table = TableRef::new("public", "items");
    let mut document = StructFields::default();
    for class in [
        PlacementClass::Home,
        PlacementClass::PartitionBy { column: "_id".into() },
        PlacementClass::PartitionBy { column: "region".into() },
        PlacementClass::Group { name: "shards".into(), column: "region".into() },
    ] {
        let expected = rtdb_storage_encoding::id::RowIids::new(keys.table(&table), class.clone());
        let rows = PrefetchRows { keys: &keys, table: &table, class: &class };
        assert_eq!(rows.column(), expected.locality_column());
        for value in [Value::Binary(vec![0, 3, 0xff]), Value::Utf8("entry".into()), Value::I64(-8)] {
            let id = value.owned_entity_id().unwrap();
            document.insert("_id".into(), value);
            assert_eq!(rows.of(&id, None), expected.of(&id, None));
            for held in [Value::Binary(vec![0, 2]), Value::Utf8("east".into()), Value::I16(5), Value::Null, Value::Bool(true)] {
                let named = held.owned_entity_id().ok();
                let iid = expected.of(&id, named.as_ref());
                assert_eq!(rows.of(&id, named.as_ref()), iid);
                assert_eq!(rows.put(&id, Some(&held)), iid);
                document.insert("region".into(), held);
                assert_eq!(rows.stored_put(&document), iid);
                assert_eq!(rows.stored_put(&document), rtdb_fold_persisted::live::row_iid(&keys, &table, &class, &id, Some(&document)).ok());
            }
        }
        document.insert("_id".into(), Value::Null);
        assert_eq!(rows.stored_put(&document), None);
    }
}

#[test]
fn a_batch_prefetch_skips_unknown_localities_and_keeps_each_valid_start() {
    let keys = rtdb_keys::memory::lineage_keys();
    let table = TableRef::new("public", "items");
    let class = PlacementClass::PartitionBy { column: "region".into() };
    let placement = PrefetchRows { keys: &keys, table: &table, class: &class };
    let id = EntityId::Integer(7);
    let row = |cell, valid| Row { id: id.clone(), valid, cells: StructFields::from([("region".into(), cell)]) };
    let east = EntityId::Binary(vec![1]);
    let west = EntityId::Binary(vec![2]);
    let rows = [
        row(Cell::Value(Value::Binary(vec![1])), Some(Interval::ALL.into())),
        row(Cell::TxBasis, None), row(Cell::TxTime, None), row(Cell::Value(Value::Null), None),
        row(Cell::Value(Value::Binary(vec![2])), None),
    ];
    let mut reads = BTreeSet::new();
    let at = Timestamp(17);
    put_row_read_keys(&placement, at, &rows, &mut reads);
    let iid = |locality| keys.row_iid_at(&table, keys.place_of(&class, locality), &id);
    assert_eq!(reads, BTreeSet::from([row_read(&table, iid(&east), Timestamp::MIN), row_read(&table, iid(&west), at)]));
    collect_deleted_keys(&placement, at, None, [(&id, None), (&id, Some(&east))].into_iter(), &mut reads);
    assert!(reads.contains(&row_read(&table, iid(&east), at)));
    assert_eq!(reads.len(), 3);
}

fn written_effect_iid(
    effect: &Effect, table: &TableRef, class: &PlacementClass,
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot,
) -> Option<Iid> {
    let rows = PrefetchRows { keys: snapshot.lineage_keys(), table, class };
    match effect {
        Effect::Put { cells, .. } => rows.stored_put(cells),
        Effect::Delete { id, .. } | Effect::Erase { id, .. } => rows.of(id, None),
        Effect::EraseIid { iid, .. } | Effect::DeletePlaced { iid, .. } => Some(*iid),
        _ => None,
    }
}

fn registry_put<'a>(effect: &'a Effect, registry: &TableRef) -> Option<&'a StructFields<Value>> {
    let Effect::Put { table, cells, .. } = effect else { return None };
    (table == registry).then_some(cells)
}

fn read_epoch_definitions(
    reads: &ReadSet, registry: &TableRef,
) -> Result<BTreeMap<rtdb_schema::model::TableName, rtdb_schema::model::Defined>> {
    crate::typed::derive::registry_definitions(
        reads.range(registry, &[], &[])?.iter().filter_map(|(_, events)| events.first()),
    )
}

fn epoch_definitions_with_tx_puts(
    tx: &ResolvedTransact, reads: &ReadSet, cached: Option<crate::typed::derive::CachedRegistry>,
) -> Result<(
    std::sync::Arc<BTreeMap<rtdb_schema::model::TableName, rtdb_schema::model::Defined>>,
    BTreeMap<rtdb_schema::model::TableName, Option<rtdb_schema::model::Defined>>,
)> {
    let registry = crate::typed::cells::definitions_table_ref();
    let mut puts = tx.effects.iter().filter_map(|effect| registry_put(effect, registry)).peekable();
    if puts.peek().is_none() && let Some(cached) = cached {
        return Ok((cached.registry_only(), BTreeMap::new()));
    }
    let definitions = read_epoch_definitions(reads, registry)?;
    overlay_epoch_definitions(definitions, puts)
}

fn overlay_epoch_definitions<'a>(
    mut definitions: BTreeMap<rtdb_schema::model::TableName, rtdb_schema::model::Defined>,
    puts: impl Iterator<Item = &'a StructFields<Value>>,
) -> Result<(
    std::sync::Arc<BTreeMap<rtdb_schema::model::TableName, rtdb_schema::model::Defined>>,
    BTreeMap<rtdb_schema::model::TableName, Option<rtdb_schema::model::Defined>>,
)> {
    let mut replaced = BTreeMap::new();
    for cells in puts {
        let defined = crate::typed::cells::decode_definition(cells)?;
        let name = defined.def.table.clone();
        let previous = definitions.insert(name.clone(), defined);
        replaced.entry(name).or_insert(previous);
    }
    Ok((std::sync::Arc::new(definitions), replaced))
}

fn effect_epoch_place<'e>(
    evidence: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>, effect: &'e Effect,
) -> Option<(std::borrow::Cow<'e, [u8]>, bool)> {
    if let Some((table, key)) = crate::text_erase::erased_epoch_key(effect) {
        let (place, _) = split_ordered_component_cow(key)?;
        let coverage = evidence.map(|evidence| !evidence.has_sources() || evidence.covers_place(table, &place));
        let legacy = state_w47_step::erased_epoch_read(coverage, effect.changed_row().is_some())?;
        return Some((place, legacy));
    }
    let (_, id) = effect.changed_row()?;
    Some((split_ordered_component_cow(id)?.0, false))
}

#[test]
fn epoch_places_borrow_unescaped_keys_and_preserve_erase_coverage() -> Result<()> {
    use std::borrow::Cow;
    use rtdb_fold_persisted::sections::TextEraseCorrections;
    use rtdb_storage_encoding::row_key::row_key;

    let table = TableRef::new("app", "jobs");
    let cut = Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(12) };
    let empty = TextEraseCorrections::new(cut, BTreeMap::new())?;
    let key = rtdb_index::section::SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let address = (key, b"here".to_vec());
    let source = rtdb_text_epochs::epochs::SourceErase { retired: BTreeSet::new(), changes: BTreeMap::new() };
    let told = TextEraseCorrections::from_transitions(
        cut, BTreeMap::from([(address.clone(), BTreeMap::new())]), BTreeMap::from([(address, source)]),
    )?;
    let erased = |place: &[u8]| Effect::Erase { table: table.clone(), id: EntityId::Binary(row_key(place, b"x")) };
    let here = erased(b"here");
    let (place, legacy) = effect_epoch_place(Some(&told), &here).unwrap();
    assert!(matches!(place, Cow::Borrowed(_)));
    assert_eq!(place.as_ref(), b"here");
    assert!(!legacy);
    let other = erased(b"a\0b");
    let (place, legacy) = effect_epoch_place(Some(&told), &other).unwrap();
    assert!(matches!(place, Cow::Owned(_)));
    assert_eq!(place.as_ref(), b"a\0b");
    assert!(legacy);
    assert_eq!(crate::text_erase::erased_epoch_place(&other), Some((&table, place.into_owned())));
    let versionless = Effect::EraseVersions {
        table: table.clone(), id: EntityId::Binary(row_key(b"here", b"y")), iid: Iid([7; 16]),
        versions: Vec::new(), ends_visible: false, kept_counts: Default::default(),
    };
    assert!(effect_epoch_place(None, &versionless).unwrap().1);
    assert!(effect_epoch_place(Some(&empty), &versionless).is_none());
    assert!(effect_epoch_place(Some(&told), &versionless).is_none());
    let delete = Effect::Delete { table: table.clone(), id: EntityId::Binary(row_key(b"here", b"x")), valid: Interval::ALL, units: BTreeSet::new() };
    assert_eq!(effect_epoch_place(None, &delete), effect_epoch_place(Some(&told), &here));
    let invalid = Effect::Erase { table, id: EntityId::Binary(b"bad".to_vec()) };
    assert!(effect_epoch_place(None, &invalid).is_none());
    Ok(())
}

fn guard_read_keys<S>(
    meta: &DbHead, lineage_keys: &rtdb_keys::lineage::LineageKeys, head_time: Timestamp,
    request: &GuardedWriteOf<S>, keys: &mut BTreeSet<ReadKey>,
) {
    keys.extend(request.requires.iter().chain(&request.guards)
        .filter_map(|guard| guard_read_key(meta, lineage_keys, head_time, guard)));
}

fn guard_read_key(
    meta: &DbHead, lineage_keys: &rtdb_keys::lineage::LineageKeys, head_time: Timestamp, guard: &Guard,
) -> Option<ReadKey> {
    match guard {
        Guard::Version { table, id, valid_at, .. } => {
            let from = valid_at.map_or(head_time, |at| at.min(head_time));
            Some(row_read(table, lineage_keys.row_iid(table, id), from))
        }
        Guard::CountAtMost { range, .. } => range.valid_at.zip(count_index(meta, range))
            .map(|(at, index)| db_writer::count_key(range, index, at)),
        Guard::Unchanged(_) => None,
    }
}

fn catalog_read_keys(catalog: &[CatalogEffect], keys: &mut BTreeSet<ReadKey>) {
    for effect in catalog {
        if let CatalogEffect::Declare {
            table,
            change: Declaration::Schema(..)
                | Declaration::Index(_)
                | Declaration::SideIndex(_)
                | Declaration::DropIndex(_)
                | Declaration::Visibility(_)
                | Declaration::Place(_),
        } = effect {
            keys.insert(whole_table(table));
        }
    }
}

fn put_row_read_keys(placement: &PrefetchRows<'_>, head_time: Timestamp, rows: &[Row], keys: &mut BTreeSet<ReadKey>) {
    let column = placement.column();
    keys.extend(rows.iter().filter_map(|row| {
        let held = match column.and_then(|column| row.cells.get(column)) {
            Some(Cell::Value(value)) => Some(value),
            Some(Cell::TxTime | Cell::TxBasis) | None => None,
        };
        let iid = placement.put(&row.id, held)?;
        let from = rtdb_tx_contract::valid_time::least_start(row.valid, head_time).min(head_time);
        Some(row_read(placement.table, iid, from))
    }));
}

fn collect_deleted_keys<'a>(
    placement: &PrefetchRows<'_>, head_time: Timestamp, valid: Option<ValidTime>,
    rows: impl Iterator<Item = (&'a EntityId, Option<&'a EntityId>)>, keys: &mut BTreeSet<ReadKey>,
) {
    let from = rtdb_tx_contract::valid_time::least_start(valid, head_time).min(head_time);
    keys.extend(rows.filter_map(|(id, held)| placement.of(id, held)).map(|iid| row_read(placement.table, iid, from)));
}

fn collect_erased_keys<'a>(
    meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, learned: bool, placement: &PrefetchRows<'_>,
    rows: impl Iterator<Item = (&'a EntityId, Option<&'a EntityId>)>, keys: &mut BTreeSet<ReadKey>,
) {
    let table = placement.table;
    let asks = learned || meta.visibility_columns(table).next().is_some();
    for iid in rows.filter_map(|(id, held)| placement.of(id, held)) {
        keys.insert(row_read(table, iid, Timestamp::MIN));
        if asks { keys.insert(ReadKey::Shown(shown_read(meta, snapshot, table, iid))); }
    }
}

fn row_effect_read_keys(
    meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, head_time: Timestamp,
    learned: bool, effect: &RowEffect, keys: &mut BTreeSet<ReadKey>,
) {
    let table = effect.table();
    let placement = PrefetchRows { keys: snapshot.lineage_keys(), table, class: snapshot.placement(table) };
    match effect {
        RowEffect::Put { rows, .. } => put_row_read_keys(&placement, head_time, rows, keys),
        RowEffect::Delete { ids, valid, .. } => collect_deleted_keys(&placement, head_time, *valid, ids.iter().map(|id| (id, None)), keys),
        RowEffect::DeletePlaced { rows, valid, .. } => collect_deleted_keys(&placement, head_time, *valid, rows.iter().map(|r| (&r.id, Some(&r.locality))), keys),
        RowEffect::Erase { ids, .. } => collect_erased_keys(meta, snapshot, learned, &placement, ids.iter().map(|id| (id, None)), keys),
        RowEffect::ErasePlaced { rows, .. } => collect_erased_keys(meta, snapshot, learned, &placement, rows.iter().map(|r| (&r.id, Some(&r.locality))), keys),
    }
    constrained(meta, table, keys);
}

/// The keys every decision of `request` reads before it can say anything: its receipt, the rows
/// its guards and writes name, and the tables its whole-table predicates scan.
/// A written row of a placed table is read at the place its locality value gives it (SHARD-v1 §7); one whose locality
/// value the request does not name is left to the decision, which refuses it or asks for the read it keyed.
pub(super) fn read_keys<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, request: &GuardedWriteOf<S>, authority: Option<WriteAuthority>,
) -> BTreeSet<ReadKey> {
    let lineage_keys = snapshot.lineage_keys();
    let head_time = meta.head().system_time;
    let learned = snapshot.contains_table(rtdb_index::generation::router_models_table_ref());
    let mut keys = BTreeSet::new();
    let namespace = authority.map(|authority| authority.receipt_namespace);
    keys.insert(ReceiptRow::read_key_at(request.anchor, namespace, &request.key));
    guard_read_keys(meta, lineage_keys, head_time, request, &mut keys);
    adapter_read_keys(meta, snapshot, request, &mut keys);
    for branch in [&request.then, &request.otherwise] {
        catalog_read_keys(&branch.catalog, &mut keys);
        for effect in &branch.rows { row_effect_read_keys(meta, snapshot, head_time, learned, effect, &mut keys); }
    }
    keys
}

fn adapter_read_keys<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, request: &GuardedWriteOf<S>, keys: &mut BTreeSet<ReadKey>,
) {
    let Some(adapter) = &request.adapter else { return };
    super::adapter_resolve::read_keys(snapshot.lineage_keys(), &|table| snapshot.placement(table), adapter, meta, Some(snapshot), keys);
    router_reads(snapshot, keys);
    if meta.tables(meta.head().basis).any(|(_, def)| !def.constraints.is_empty()) {
        for table in adapter.submit.borrow().tables() { constrained(meta, &table.table_ref(), keys); }
    }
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
