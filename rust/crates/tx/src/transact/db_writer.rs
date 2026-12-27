//! The resolver's one seam onto the bounded writer (`dev/doc/bounded-writer-cutover.md` §2.5–2.7).
//!
//! A decision reads only a prefetched [`ReadSet`] and the writer's bounded [`DbHead`], and
//! writes only a [`TransactionBuffer`]. Everything here is synchronous and deterministic: a
//! read the set does not hold is recorded as a miss, the decision fails with
//! [`need_reads`], and [`super::TransactState::resolve`] reports the misses as
//! [`super::Resolved::NeedReads`] for the writer to prefetch and re-run.

use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::census;
use std::{cell::RefCell, collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::event::{ChangeEventOrder, DeleteUnits, StoredEvent, StoredOperation, change_event_key};
pub(crate) use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::meta::{CountRange, IndexDefinition};
use rtdb_fold_persisted::history::{GROUP_COUNT_COLUMNS, group_counts_table};
pub use rtdb_fold_persisted::head::HeadState;
use rtdb_value::coord::{HOME_OWNER, TimedCut as Cut};
use rtdb_fold_persisted::live::{TransactionBase, TransactionBuffer};
use rtdb_fold_persisted::live::StagedWrite;
use rtdb_catalog::TableCatalog;
use rtdb_fold_core::erasure::{EraseMark, LedgerBoundary, LedgerTarget, LineageErasures};
use rtdb_fold_persisted::persisted::{CarrierRead, Carriers, ReadKey, ReadSet, Shown, ShownRead};
use rtdb_row_deadlines::{RowRemovals};
use rtdb_fold_persisted::sections::{KeyedRowAddress, RowAddress as ChangeAddress, RowAddresses, RowSlot, SqlTextWriteProjections, TextEraseCorrections, TextEraseSources, TextWriteProjections, TextWriteUpdates};
use rtdb_value::schema::Schema;
use rtdb_history::row_deadline::RowAddress;
use rtdb_typed::{
    changes::DeclaredWakeupKey,
    model::{Defined, TableName},
    submit::wakeup_lane::DeclaredWakeupKeys,
};
use crate::{claim_step::{EraseSeen, erase_after}, index_derive::DueRoom, record_effect::{Effect, KeptCount, LedgerChange, RowChange}, typed::derive::RowHistories};
use super::keyed_row::{PlacedRow, PlacedWrite, note};
use super::row_shown::{Did, Stored, shown};
use super::row_step::RowStep;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_step;
use rtdb_fold_persisted::persisted::CountRange as CountKey;
use rtdb_fold_core::temporal::time_map::{RECEIPT_ADMISSION, RECEIPT_BODY, RECEIPT_DECISION, RECEIPT_KEY, RECEIPT_NAMESPACE, RECEIPT_UNITS, anchored_receipt_id, is_receipts_table, receipt_anchor, receipts_columns};
use rtdb_fold_core::temporal::time_map::receipts_table;
use {
    rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, PLACEMENT_LOCALITY, Place, TableRef}, time::Interval, ordered::StructFields, timestamp::Timestamp, coord::Cut as Basis, position::TransactionKey, value::Value},
    rtdb_keys::lineage::LineageKeys,
    rtdb_budget::memory::MemoryBudget,
    rtdb_format::SystemColumn,
};

/// Whether `error` says the decision read beyond its prefetched read set.
pub(crate) fn needs_reads(error: &Anomaly) -> bool {
    error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::NeedReads))
}

pub(crate) fn need_reads() -> Anomaly {
    Anomaly::from_code(crate::errors::NEED_READS, "The decision reads beyond its prefetched read set")
}

pub(crate) fn head_cut(head: &HeadState) -> Cut { head.cut() }

pub(crate) fn tx_key(cut: Cut) -> Result<TransactionKey> {
    cut.basis.version().transaction_key(cut.system_time).ok_or_else(oversize_position)
}

pub(crate) fn matches_staged_cut(cut: Cut, receipt: Cut, write: TransactionKey) -> Result<bool> {
    crate::model::matches_cut(cut, receipt, write).ok_or_else(oversize_position)
}

fn oversize_position() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The log position does not fit a transaction id")
}

pub(crate) use crate::record_effect::{event_after, event_version, whole_table};

/// The read of the row `iid` of `table` for a write that puts or deletes it over valid time from `from` on, or for what it
/// shows from there on. The author and a replay both take the key from here, so both derive the same entries from the same
/// versions.
pub(crate) fn row_read(table: &TableRef, iid: Iid, from: Timestamp) -> ReadKey {
    ReadKey::Believed { table: table.clone(), iid, from: least_read(table, from) }
}

/// The least valid time that a read of a row of `table` takes in for one who asks from `from` on.
///
/// A row of a typed table is read over all of valid time. Its definition may let it expire or bind a wakeup to one of its
/// columns, and then a slice that the write leaves alone decides too. A row of a bound has neither.
pub(crate) fn least_read(table: &TableRef, from: Timestamp) -> Timestamp {
    let bound = TableName::new(&table.schema, &table.table).is_some_and(|name| rtdb_typed::bound::is_bound_table(&name));
    if writer_step::reads_all_valid_time(typed_data_table(table), bound) { Timestamp::MIN } else { from }
}

/// The read of the row `iid` of `table` that tells what changed in it after the position `since`, and what stood there. A row
/// that every commit writes again costs it the versions since then, not all of them.
pub(crate) fn changes_read(table: &TableRef, iid: Iid, since: u64) -> ReadKey { ReadKey::Since { table: table.clone(), iid, since } }

/// The read of every version of the row `iid` of `table`, for a judgement that ended versions decide too.
pub(crate) fn history_read(table: &TableRef, iid: Iid) -> ReadKey { ReadKey::Point { table: table.clone(), iid } }

/// The read of the row `iid` of `table` that a claim at the position `since` is judged on: what changed since, or every version
/// where the claimed statement may have asked for ended ones.
pub(crate) fn claim_read(table: &TableRef, iid: Iid, standing: bool, since: u64) -> ReadKey {
    match writer_step::claim_read_kind(standing) {
        writer_step::ClaimReadKind::ChangesSince => changes_read(table, iid, since),
        writer_step::ClaimReadKind::FullHistory => history_read(table, iid),
    }
}

/// The read of what an erase of the whole row `iid` of `table` asks of its older versions: their labels, under every rule that
/// `meta` ever had for the table, and the place where they stood.
pub(crate) fn shown_read(meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, table: &TableRef, iid: Iid) -> ShownRead {
    let columns = meta.visibility_columns(table).chain(snapshot.placement(table).column()).chain(["_id"]).map(str::to_owned).collect();
    ShownRead { table: table.clone(), iid, columns }
}

/// The read of every version of one entity of `table`, in the database `lineage_keys` keys.
pub(crate) fn point(lineage_keys: &LineageKeys, table: &TableRef, id: &EntityId) -> ReadKey {
    history_read(table, lineage_keys.table(table).of(id))
}

/// Whether `table` is a typed table, never one of the index tables (`name$index`) that hold its entries.
pub(crate) fn typed_data_table(table: &TableRef) -> bool { rtdb_typed::model::typed_table(&table.schema, &table.table) }

/// The byte key of the typed row that `effect` puts, whichever decision recorded it: a batch, or a record of the writer's own.
/// A typed row has no other id, so a record that puts one under another is refused.
fn typed_put_key(effect: &Effect) -> Result<Option<&Vec<u8>>> {
    match effect {
        Effect::Put { table, cells, .. } if typed_data_table(table) => match cells.get("_id") {
            Some(Value::Binary(key)) => Ok(Some(key)),
            _ => Err(crate::errors::invalid_record()),
        },
        _ => Ok(None),
    }
}

/// The locality value that the key of a typed row carries. The key of any other row carries none.
fn key_place(table: &TableRef, id: &EntityId) -> Option<EntityId> {
    let EntityId::Binary(key) = id else { return None };
    if !typed_data_table(table) { return None; }
    rtdb_value::place::split_key(key).map(|(place, _)| EntityId::Binary(place.to_vec()))
}

/// The iid that the typed row stored at `key` of `table`, whose placement class is `class`, lies under
/// (SHARD-v2): at the place its key carries where the class places the table by it, and at `Home` otherwise. A key that
/// names no place in a placed table is read at `Home`, where nothing lies: the decision that keys it refuses it.
fn typed_iid(lineage_keys: &LineageKeys, class: &rtdb_value::id::PlacementClass, table: &TableRef, key: &[u8]) -> Iid {
    crate::typed::placer::row_iid(lineage_keys, class, table, key)
        .unwrap_or_else(|_| lineage_keys.table(table).of(&EntityId::Binary(key.to_vec())))
}

/// [`row_read`] of the typed row stored at `key`.
pub(crate) fn typed_row(
    lineage_keys: &LineageKeys, class: &rtdb_value::id::PlacementClass, table: &TableRef, key: &[u8], from: Timestamp,
) -> ReadKey {
    row_read(table, typed_iid(lineage_keys, class, table, key), from)
}

/// The row stored at `key` of typed table `table`, whose placement class is `class`, as the folded deadline table names it.
/// Refuses a key that names no place in a placed table, where no row can lie.
pub(crate) fn folded_row(
    lineage_keys: &LineageKeys, class: &rtdb_value::id::PlacementClass, table: &TableRef, key: &[u8],
) -> Result<rtdb_history::row_deadline::armings::FoldedRow> {
    let iid = crate::typed::placer::row_iid(lineage_keys, class, table, key)?;
    Ok(rtdb_history::row_deadline::armings::FoldedRow { table: table.clone(), iid })
}

/// The read a count constraint over `index` makes, evaluated at `at`.
pub(crate) fn count_key(range: &CountRange, index: &IndexDefinition, at: Timestamp) -> ReadKey {
    let range_key = match writer_step::count_read_kind(range.unbounded()) {
        writer_step::CountReadKind::Present => CountKey::Present { columns: index.columns().map(str::to_owned).collect(), valid_at: Some(at) },
        writer_step::CountReadKind::KeyRange => CountKey::Keys { column: index.column.clone(), lower: range.lower.clone(), upper: range.upper.clone(), valid_at: Some(at) },
    };
    ReadKey::Count { table: range.table.clone(), range: range_key }
}

/// One version of an entity, as the resolver judges it. Expiry is already two intervals and the
/// written basis is a column, so a version is exactly what the live index and the files hold.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Version {
    pub(crate) system_from: Timestamp,
    pub(crate) position: Option<u64>,
    pub(crate) valid: Interval,
    /// `None` for a delete; a redacted put also reads as absent.
    pub(crate) cells: Option<StructFields<Value>>,
}

impl Version {
    pub(super) fn in_generation(&self, generation: u64) -> bool {
        let predates = rtdb_fold_persisted::census::predates_generation(generation, self.written().map(|basis| basis.position()));
        writer_step::version_in_generation(self.cells.is_some(), predates)
    }

    pub(super) fn visible_event(events: &[StoredEvent], generation: u64, at: Timestamp) -> Option<Self> {
        let read = |event: &StoredEvent| {
            let covers = event.valid_time.contains(at);
            let did = match &event.operation {
                StoredOperation::Erase => Did::Erase,
                StoredOperation::Put(cells) => Did::Put {
                    earlier: covers && rtdb_fold_persisted::census::predates_generation(generation, crate::typed::cells::written_position(cells)),
                },
                StoredOperation::Delete(_) | StoredOperation::Redacted => Did::End,
            };
            Stored { did, covers }
        };
        shown(events, read).and_then(|at| events.get(at)).and_then(Self::from_event)
    }

    fn from_event(event: &StoredEvent) -> Option<Self> {
        let cells = match &event.operation {
            StoredOperation::Put(cells) => Some(cells.clone()),
            StoredOperation::Delete(_) | StoredOperation::Redacted => None,
            StoredOperation::Erase => return None,
        };
        Some(Self { system_from: event.system_from, position: event_version(event), valid: event.valid_time, cells })
    }

    pub(crate) fn written(&self) -> Option<Basis> {
        match self.cells.as_ref()?.get(SystemColumn::WrittenBasis.name())? {
            Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
            _ => None,
        }
    }

    /// The application cells, without the columns the resolver writes for itself.
    pub(crate) fn clear_cells(&self) -> Option<StructFields<Value>> {
        let mut cells = self.cells.clone()?;
        cells.remove(SystemColumn::WrittenBasis.name());
        Some(cells)
    }
}

/// Newest first, stopping at the newest erase: nothing before it survives.
pub(super) fn versions(events: &[StoredEvent]) -> Vec<Version> {
    events.iter().map_while(Version::from_event).collect()
}

#[test]
fn point_probe_matches_generation_filtered_history_at_delete_and_erase_edges() {
    let event = |from, to, operation| StoredEvent {
        admission: None, position: None, origin: None, entity_key: None, iid: Iid([1; 16]),
        system_from: Timestamp(10), commit_position: 8, valid_time: Interval::from_micros(from, to).unwrap(),
        operation, recency: None,
    };
    let put = |at| StoredOperation::Put(StructFields::from([(
        SystemColumn::WrittenBasis.name().into(), Value::Binary(Basis::new([2; 16], at).to_bytes().to_vec()),
    )]));
    let events = [
        event(3, 5, StoredOperation::DELETE), event(6, 8, StoredOperation::Redacted),
        event(2, 9, put(2)), event(0, 10, put(1)), event(11, 12, StoredOperation::Erase),
        event(-1, 15, put(1)),
    ];
    for generation in 0..=3 {
        let mut history = versions(&events);
        history.retain(|version| version.in_generation(generation));
        for at in (-1..=15).map(Timestamp) {
            assert_eq!(Version::visible_event(&events, generation, at).as_ref(), visible(&history, at));
        }
    }
}

/// The version visible at valid time `at` in a newest-first history.
pub(crate) fn visible(history: &[Version], at: Timestamp) -> Option<&Version> {
    let read = |version: &Version| Stored {
        did: if version.cells.is_some() { Did::Put { earlier: false } } else { Did::End }, covers: version.valid.contains(at),
    };
    shown(history, read).and_then(|at| history.get(at))
}

/// A decision's reads include every key it asked for that the set lacks.
/// A receipt lookup returns its own missing key. Other reads check first.
pub(crate) struct Reads<'a> {
    set: &'a ReadSet,
    head: &'a HeadState,
    lineage_keys: LineageKeys,
    /// The head's table catalog, whose placement classes say where an entity's row is keyed.
    catalog: Arc<TableCatalog>,
    /// Where the decision keyed each placed row from its locality value, by table and `_id`.
    placed: RefCell<BTreeMap<(TableRef, EntityId), PlacedRow<Iid>>>,
    misses: RefCell<BTreeSet<ReadKey>>,
}

/// A leader's decision derives its write's index entries from the histories it read: a history it did not read is a
/// miss, and the decision prefetches it and decides again.
impl RowHistories for Reads<'_> {
    fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> { self.believed(table, iid, from) }

    fn standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.held(row_read(table, iid, from))?;
        self.set.standing(table, iid, least_read(table, from))
    }

    fn history(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.point(table, iid) }

    fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.held(history_read(table, iid))?;
        self.set.retained(table, iid)
    }

    fn aside_of(&self, table: &TableRef, events: &[StoredEvent]) -> BTreeSet<String> { self.set.aside_of(table, events) }

    fn shown(&self, read: &ShownRead) -> Result<&Shown> { self.shown(read) }

    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[StoredEvent]>> {
        let (lo, hi) = crate::typed::derive::epoch_place_range(place);
        Ok(self.range(table, &lo, &hi)?.iter().map(|(_, events)| events.as_slice()).collect())
    }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[StoredEvent]>> {
        Ok(self.range(table, &[], &[])?.iter().map(|(_, events)| events.as_slice()).collect())
    }

}

impl<'a> Reads<'a> {
    /// `head` is the head `set` was prefetched for, whose database keys every point read.
    pub(crate) fn new(set: &'a ReadSet, head: &'a HeadState) -> Self {
        Self {
            set, head, lineage_keys: head.snapshot().lineage_keys().clone(), catalog: Arc::clone(head.snapshot().shared_table_catalog()),
            placed: RefCell::default(), misses: RefCell::default(),
        }
    }

    pub(crate) fn head(&self) -> &HeadState { self.head }

    pub(crate) fn cut(&self) -> Cut { self.set.cut() }

    /// Records that the decision keys `id`'s row of placed `table` at `iid` for a read or a write other than a put or a
    /// delete: see [`Self::note_keyed`].
    pub(crate) fn note_placed(&self, table: &TableRef, id: &EntityId, iid: Iid) -> Result<()> {
        self.note_keyed(table, id, iid, PlacedWrite::Other)
    }

    /// Records that the decision keys `id`'s row of placed `table` at `iid` for `write`. One decision writes one `_id` of
    /// a table at one place, except as a move (SHARD-v1 §7): a put at a second place after the decision's last write
    /// at the first deleted the row there, which deletes it at its old place and puts it at its new one. Refuses
    /// [`PLACEMENT_LOCALITY`] any other second iid, and a third.
    pub(crate) fn note_keyed(&self, table: &TableRef, id: &EntityId, iid: Iid, write: PlacedWrite) -> Result<()> {
        let mut placed = self.placed.borrow_mut();
        let key = (table.clone(), id.clone());
        let held = placed.get(&key).copied();
        let same = held.is_some_and(|row| row.iid == iid);
        let row = note(held, same, iid, write).ok_or_else(|| {
            Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, format!(
                "One transaction writes one _id of {table} at two locality values, except as a move: a delete at the old one, then a put at the new one"))
        })?;
        placed.insert(key, row);
        Ok(())
    }

    /// The iid the decision keyed `id`'s row of placed `table` at, if it keyed it: after a move, its new place's.
    pub(crate) fn placed_iid(&self, table: &TableRef, id: &EntityId) -> Option<Iid> {
        self.placed.borrow().get(&(table.clone(), id.clone())).map(|row| row.iid)
    }

    /// The iid `id`'s row of placed `table` was deleted at where the decision moved it to another place.
    pub(crate) fn vacated_iid(&self, table: &TableRef, id: &EntityId) -> Option<Iid> {
        self.placed.borrow().get(&(table.clone(), id.clone())).and_then(|row| row.vacated)
    }

    /// The iid `id`'s row of `table` is read under: the one the decision keyed it at, else its iid at `Home`, at the
    /// place `_id` gives a table placed by id, or at the place a typed table's key carries when the table is placed by
    /// its key's place (SHARD-v2): a typed row is read where it was written, whatever the decision has keyed. Refuses
    /// [`PLACEMENT_LOCALITY`] for another placed table's row the decision has not keyed, whose locality value it does not
    /// know.
    pub(crate) fn entity_iid(&self, table: &TableRef, id: &EntityId) -> Result<Iid> {
        if let Some(iid) = self.placed_iid(table, id) { return Ok(iid); }
        let class = self.catalog.placement(table);
        if let (true, EntityId::Binary(key)) = (typed_data_table(table) && class.placed_by_key_place(), id) {
            return crate::typed::placer::row_iid(&self.lineage_keys, class, table, key);
        }
        rtdb_fold_persisted::live::row_iid(&self.lineage_keys, table, class, id, None)
    }

    fn held(&self, key: ReadKey) -> Result<()> {
        if self.set.contains(&key) { return Ok(()); }
        self.misses.borrow_mut().insert(key);
        Err(need_reads())
    }

    pub(crate) fn misses(&self) -> BTreeSet<ReadKey> { self.misses.borrow().clone() }

    pub(super) fn into_misses(self) -> BTreeSet<ReadKey> { self.misses.into_inner() }

    /// Every event of the row `iid`, newest first ([`history_read`]).
    pub(crate) fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.held(history_read(table, iid))?;
        self.set.point(table, iid)
    }

    /// The events of the row `iid` that stand at the cut from `from` on, newest first ([`row_read`]).
    pub(crate) fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.held(row_read(table, iid, from))?;
        self.set.believed(table, iid, least_read(table, from))
    }

    /// The columns that the versions of [`Self::believed`] lack, because no reader decodes their cells. An erase of the row goes on
    /// without them, and nothing may be concluded from a cell that is missing there.
    pub(crate) fn aside(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<BTreeSet<String>> {
        Ok(self.set.aside_of(table, RowHistories::standing(self, table, iid, from)?))
    }

    /// The versions of [`Self::standing`] for a row that is erased, each with the columns that it lacks.
    pub(super) fn erased_standing(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<Vec<(Version, BTreeSet<String>)>> {
        let events = RowHistories::standing(self, table, self.entity_iid(table, id)?, from)?;
        Ok(events.iter().map_while(|event| {
            Some((Version::from_event(event)?, self.set.aside_of(table, std::slice::from_ref(event))))
        }).collect())
    }

    /// The events of the row `iid` after the position `since`, and those that stood there, newest first and as they are stored
    /// ([`changes_read`]).
    pub(crate) fn since(&self, table: &TableRef, iid: Iid, since: u64) -> Result<&[StoredEvent]> {
        self.held(changes_read(table, iid, since))?;
        self.set.since(table, iid, since)
    }

    /// What the versions of a row ever showed in the columns of `read`.
    pub(crate) fn shown(&self, read: &ShownRead) -> Result<&Shown> {
        self.held(ReadKey::Shown(read.clone()))?;
        self.set.shown(read)
    }

    /// The versions of a row that carry an erased unit, as many as `read` asks for.
    pub(crate) fn carriers(&self, read: CarrierRead) -> Result<&Carriers> {
        self.held(ReadKey::Carriers(read.clone()))?;
        self.set.carriers(&read)
    }

    /// The keys that [`Self::seek`] of the same bounds finds.
    pub(crate) fn keys(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[Vec<u8>]> {
        self.held(ReadKey::Keys { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() })?;
        self.set.keys(table, lo, hi)
    }

    pub(crate) fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.held(ReadKey::Range { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() })?;
        self.set.range(table, lo, hi)
    }

    /// The entities of `table` with a visible put whose binary key lies in `[lo, hi)`, sought through the key index.
    pub(crate) fn seek(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.held(ReadKey::Seek { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() })?;
        self.set.seek(table, lo, hi)
    }

    pub(super) fn events(&self, table: &TableRef, id: &EntityId) -> Result<&[StoredEvent]> {
        self.point(table, self.entity_iid(table, id)?)
    }

    /// The events of one entity that stand at the cut from `from` on, newest first.
    pub(super) fn standing_events(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<&[StoredEvent]> {
        self.believed(table, self.entity_iid(table, id)?, from)
    }

    /// The versions of one entity that stand at the cut from `from` on, newest first.
    pub(crate) fn standing(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<Vec<Version>> {
        Ok(versions(self.standing_events(table, id, from)?))
    }

    pub(crate) fn standing_iid(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<Vec<Version>> {
        Ok(versions(self.believed(table, iid, from)?))
    }

    /// Every version of one entity, newest first.
    pub(crate) fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> {
        Ok(versions(self.events(table, id)?))
    }

    /// The versions of a claimed row that [`claim_read`] asks for, newest first. `None` if an erase of the row came after `at`:
    /// the versions end at an erase, so they would not tell of it. The read since a cut comes without masks, so it takes them here.
    pub(crate) fn claimed(&self, table: &TableRef, iid: Iid, standing: bool, at: Cut) -> Result<Option<Vec<Version>>> {
        let events = if standing { self.since(table, iid, at.basis.position())? } else { self.point(table, iid)? };
        if self.erased_after(table, Some(iid), events, at) { return Ok(None); }
        if !standing { return Ok(Some(versions(events))); }
        let masks = self.head.snapshot().lineage_erasures();
        let shown: Vec<StoredEvent> = events.iter()
            .filter_map(|event| rtdb_fold_persisted::erasure::masked_stored_event(masks, table, event.clone())).collect();
        Ok(Some(versions(&shown)))
    }

    /// Whether an erase after `at` took a version of `table`, or of its row `iid` where one is given, whose versions are `events`.
    /// An erase by unit writes no version. The ledger names what it took, or the mask of the head does until the entry is there.
    /// An erase that closed its units and has yet to name its rows, one whose entry is retired, and one whose rows the masks
    /// left in the ledger may have taken any row.
    fn erased_after<'e>(&self, table: &TableRef, iid: Option<Iid>, events: impl IntoIterator<Item = &'e StoredEvent>, at: Cut) -> bool {
        let later = |seen| erase_after(at.basis.position(), at.system_time.0, seen);
        let (masks, meta) = (self.head.snapshot().lineage_erasures(), &self.head.meta);
        let named_after = |issuer, position| later(EraseSeen::Entry(meta.erase_on_history(issuer, position).map(|at| at.0)));
        let Ok(rows) = masks.named_rows(table, |left| named_after(left.issuer, left.position)) else { return true };
        let retired_after = self.head.erases_named_from(|_| false).is_some_and(|named| later(EraseSeen::Retired(named.0)));
        let closing_after = meta.closings_reaching(masks, table, |closed| later(EraseSeen::Closing(closed))).next().is_some();
        let entry_after = rows.is_some_and(|rows| named_rows_erased_after(rows, iid, &named_after));
        if writer_step::erased_after_metadata_hit(retired_after, closing_after, entry_after) { return true; }
        let taken = masks.table(table);
        events.into_iter().any(|event| event_erased_after(event, rows, taken, &later))
    }

    /// [`Self::history`] of a router model without the versions `erasures` hide, each judged by its system time and
    /// event ordinal.
    /// Dropping a hidden version uncovers the one before it, so this answers only whether any model image remains.
    pub(crate) fn unmasked_router_models(&self, id: &EntityId, erasures: &LineageErasures) -> Result<Vec<Version>> {
        let table = &crate::typed::routers::router_models_table();
        let events = self.point(table, self.entity_iid(table, id)?)?;
        Ok(events.iter()
            .filter(|event| matches!(event.operation, StoredOperation::Erase)
                || !erasures.hides(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal(), event.valid_time))
            .map_while(Version::from_event).collect())
    }

    /// Every entity of a table with its iid and versions, newest first.
    pub(crate) fn table_iids(&self, table: &TableRef) -> Result<Vec<(Iid, Vec<Version>)>> {
        let entries = self.range(table, &[], &[])?;
        let mut entities = Vec::with_capacity(entries.len());
        for (_, events) in entries.iter() {
            let Some(iid) = events.first().map(|event| event.iid) else { continue; };
            entities.push((iid, versions(events)));
        }
        Ok(entities)
    }

    /// Every entity of a table with its versions, newest first. A whole-table predicate's
    /// cost is this read, bounded by the request's admission.
    pub(crate) fn table(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        let entries = self.range(table, &[], &[])?;
        let mut entities = Vec::with_capacity(entries.len());
        for (_, events) in entries.iter() {
            let id = events.iter().find_map(|event| match &event.operation {
                StoredOperation::Put(cells) => cells.get("_id").map(Value::owned_entity_id),
                _ => None,
            });
            if let Some(id) = id { entities.push((id?, versions(events))); }
        }
        Ok(entities)
    }

    /// Whether an erase of a row of `table` committed after `at`. The versions of a row end at its erase, so a claim over the
    /// table asks this too.
    pub(crate) fn table_erased_after(&self, table: &TableRef, at: Cut) -> Result<bool> {
        Ok(self.erased_after(table, None, self.range(table, &[], &[])?.iter().flat_map(|(_, events)| events), at))
    }

    pub(crate) fn count(&self, key: ReadKey) -> Result<u64> {
        self.held(key.clone())?;
        self.set.count(&key).ok_or_else(need_reads)
    }

    /// The receipt row under `(namespace, key)` at `anchor`, if one was ever recorded: its body, or the occupancy a family
    /// erase left of it once it covered a unit the receipt depends on.
    /// The receipt row at `(anchor, namespace, key)`: its body, and the write admission and decision binding it holds beside it.
    pub(crate) fn receipt_at(
        &self, anchor: Place, namespace: Option<[u8; 32]>, key: &rtdb_value::retry_identity::RetryIdentity,
    ) -> Result<Option<super::receipts::Retained<((&[u8], Option<&[u8]>, Option<rtdb_typed::submit::decision::Binding>), u64, Timestamp)>>> {
        let fetched = self.set.receipt(anchor, namespace.as_ref(), key.as_bytes());
        let row = super::receipts::require(fetched, &mut self.misses.borrow_mut()).ok_or_else(need_reads)?;
        super::receipts::from_read(row, |cells| {
            let (place, scope, identity, body) = ReceiptRow::columns(cells)?;
            if !super::receipts::same_row(anchor, key.as_bytes(), namespace, place, identity, scope) {
                return Err(Anomaly::from_code(crate::errors::RECEIPT_ROW, "A stored receipt row belongs to another identity"));
            }
            Ok((body, ReceiptRow::admission(cells)?, ReceiptRow::decision(cells)?))
        })
    }

    /// The system time of the last batch at or below `position`, from `rtdb$batches` or the live tail.
    pub(crate) fn batch_time(&self, position: u64) -> Result<Option<Timestamp>> {
        self.held(ReadKey::BatchTime { pos: position })?;
        self.set.batch_time(position)
    }

    /// Whether the batch at `position` names a label of `read`, or none where no row of it is held.
    pub(crate) fn batch_names(&self, position: u64, read: &BTreeSet<Vec<u8>>) -> Result<Option<bool>> {
        use rtdb_fold_core::temporal::time_map::{batch_iid, batches_table};
        use rtdb_fold_persisted::persisted::{BatchScope, batch_row_names, live_batch_names};

        let scope = BatchScope::reading(self.head.snapshot().lineage_keys(), read);
        if let Some(batch) = self.head.live().batches().get(&position) { return Ok(Some(live_batch_names(batch, &scope))); }
        Ok(self.point(&batches_table(), batch_iid(position))?.iter().find_map(|event| batch_row_names(event, &scope)))
    }

    pub(crate) fn wakeup_layout(&self, id: uuid::Uuid) -> Option<(rtdb_value::hash::Digest, rtdb_typed::changes::lanes::Layout)> {
        self.set.wakeup_layout(id)
    }

    pub(crate) fn wakeup_keys(&self) -> Option<&rtdb_typed::submit::wakeup_lane::DeclaredWakeupKeys> {
        self.set.wakeup_keys()
    }

    pub(crate) fn deadline_identity(&self, armed: rtdb_history::row_deadline::Armed) -> Option<rtdb_history::row_deadline::Armed> {
        self.set.deadline_identity(armed)
    }

    /// What the signed sections of `table` say of the index of projection `identity` under `generation`
    /// ([`ReadKey::Coverage`]).
    pub(crate) fn coverage(&self, table: &TableRef, identity: [u8; 32], generation: u64) -> Result<rtdb_fold_persisted::index::SectionCoverage> {
        self.held(ReadKey::Coverage { table: table.clone(), identity, generation })?;
        self.set.coverage(table, &identity, generation)
    }
}

/// The row an erase ends, as its `EraseVersions` names it: what a kept event it carries must name.
pub(crate) struct ErasedRow<'a> {
    pub(crate) table: &'a TableRef,
    pub(crate) place: &'a [u8],
    pub(crate) iid: Iid,
    pub(crate) versions: &'a [rtdb_fold_core::erasure::EraseMark],
}


/// Refuses a kept event that does not name the event its record ends (SHARD-v2 R44).
pub(crate) fn kept_event_forged(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::KEPT_EVENT_FORGED, message)
}

/// Authenticates `event`, carried by `count` of the erase of `erased` that a record staged at `cut` holds, against that
/// sealed record and the applying head (SHARD-v2 R44): it names the record's database and version, the erased row, its place,
/// one of the versions the erase ends, the count's projection, the table's generation at the cut and Home as its
/// owner, and its expiry evidence shows the row unexpired at the cut. Anything else is a forged identity, refused before
/// anything is settled.
pub(crate) fn authenticate_kept_event(
    _base: &HeadState, meta: &DbHead, cut: Cut, erased: &ErasedRow<'_>, count: &KeptCount, event: &rtdb_index::kept_total::KeptEvent,
) -> Result<()> {
    let generation = meta.table(erased.table).map(|definition| definition.generation);
    let ended = rtdb_fold_core::erasure::EraseMark { time: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal };
    if event.database != cut.basis.database_id() || event.ended_at != cut.basis.position() {
        return Err(kept_event_forged("A kept event names another ending record"));
    }
    if !writer_step::kept_event_target_valid(event.table == *erased.table, event.place == erased.place, event.version.iid == erased.iid.0, erased.versions.contains(&ended)) {
        return Err(kept_event_forged("A kept event names another row or version than its erase ends"));
    }
    if !writer_step::kept_event_section_valid(event.projection == count.projection, generation, event.generation) {
        return Err(kept_event_forged("A kept event names another projection section than its count"));
    }
    if event.owner != HOME_OWNER {
        return Err(kept_event_forged("A kept event names another owner than the row's cell has at its cut"));
    }
    if !event.unexpired_at(cut.system_time.0) {
        return Err(kept_event_forged("A kept event's expiry evidence shows the row expired at its ending cut"));
    }
    Ok(())
}

fn named_rows_erased_after<R: std::ops::Deref<Target = [LedgerBoundary]>>(
    rows: &BTreeMap<Iid, R>, iid: Option<Iid>, named_after: &impl Fn([u8; 16], u64) -> bool,
) -> bool {
    let entry = |boundary: &LedgerBoundary| named_after(boundary.issuer, boundary.version.0);
    match iid {
        Some(iid) => rows.get(&iid).is_some_and(|named| named.iter().any(entry)),
        None => rows.values().any(|named| named.iter().any(entry)),
    }
}

fn event_erased_after<R: std::ops::Deref<Target = [LedgerBoundary]>>(
    event: &StoredEvent,
    rows: Option<&BTreeMap<Iid, R>>,
    taken: Option<&rtdb_fold_core::erasure::ErasedIids>,
    later: &impl Fn(EraseSeen) -> bool,
) -> bool {
    let header = event.header();
    let mark = EraseMark { time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() };
    let record = EraseSeen::Record { written: event_version(event), written_at: event.system_from.0 };
    matches!(event.operation, StoredOperation::Erase) && later(record)
        || taken.and_then(|taken| taken.tombstoned_at(event.iid, mark.time, mark.version, mark.ordinal))
            .is_some_and(|(_, at)| later(EraseSeen::Mask { at, named: mark_in_ledger(rows, event.iid, &mark) }))
}

fn mark_in_ledger<R: std::ops::Deref<Target = [LedgerBoundary]>>(rows: Option<&BTreeMap<Iid, R>>, iid: Iid, mark: &EraseMark) -> bool {
    rows.and_then(|rows| rows.get(&iid)).is_some_and(|named| named.iter().any(|boundary| {
        matches!(&boundary.target, LedgerTarget::Exact(versions) if versions.contains(mark))
    }))
}

/// The rows the record decided at `cut` removes: the one reading of a removal, from the record's effects and metadata
/// alone, whatever decided it (a typed delete, erase by unit or drop, a SQL delete, erase or drop, the expired-row
/// sweep, a family member's erase resolution). Every row deadline on a removed row ends in the same decision
/// (control-plane `NoDeadlineOutlivesItsRow`): the folded deadline table records the removal ([`stage`]) and the writer
/// stages it into the deadline index before the record's own deadline edits.
///
/// A row is removed by a delete covering the commit's valid time, by an erase of the whole row, and by an erase by
/// unit of its visible version; a table, and every row of
/// it, by its drop (a drop the same record redefines it after included: its generation starts at the record). Only a
/// typed table's rows carry deadlines, so only typed tables count.
///
/// `ended` are the deadlines that the record's own answer says it ended. Those of a row that it leaves in place had ended
/// before by the clock alone, or an erase left the row without a version, so only the slot goes ([`RowRemovals::slots`]).
pub fn row_removals<'a>(
    cut: Cut, metadata: &super::Metadata, effects: &[Effect], ended: impl IntoIterator<Item = &'a rtdb_typed::submit::RowDeadlineAddress>,
) -> RowRemovals {
    let mut removals = RowRemovals::default();
    for effect in effects {
        if let Some(row) = effect_removed_typed_row(cut, effect) { removals.rows.insert(row); }
    }
    removals.tables.extend(ended_tables(cut, metadata).filter(|table| typed_data_table(table)).cloned());
    removals.slots = ended.into_iter()
        .map(|address| (RowAddress { table: address.key.table.clone(), row_key: address.key.bytes.to_vec() }, address.role.clone()))
        .filter(|(row, _)| !removals.removes(row)).collect();
    removals
}

fn effect_removed_typed_row(cut: Cut, effect: &Effect) -> Option<RowAddress> {
    let (table, id, removes) = match effect {
        Effect::Delete { table, id, valid, .. } | Effect::DeletePlaced { table, id, valid, .. } => (table, id, valid.contains(cut.system_time)),
        Effect::Erase { table, id } | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, ends_visible: true, .. } => (table, id, true),
        _ => return None,
    };
    let EntityId::Binary(key) = id else { return None; };
    writer_step::removes_typed_row_deadlines(typed_data_table(table), true, removes)
        .then(|| RowAddress { table: table.clone(), row_key: key.clone() })
}

/// The deadlines that the answer of a record says it ended, whether a typed submission or another transaction decided it.
pub(crate) fn ended_addresses(receipt: &crate::model::Receipt) -> impl Iterator<Item = &rtdb_typed::submit::RowDeadlineAddress> {
    let adapter = match &receipt.adapter {
        Some(rtdb_typed::submit::Evidence::Applied { cancelled, .. }) => cancelled.as_slice(),
        _ => &[],
    };
    adapter.iter().map(|ended| &ended.address).chain(receipt.cancelled_deadlines.iter().map(|ended| &ended.address))
}

/// The tables whose rows a record at `cut` ends by a drop. A table that the same record defines again is one of them,
/// since a drop sets the generation of every later definition of the name.
fn ended_tables(cut: Cut, metadata: &super::Metadata) -> impl Iterator<Item = &TableRef> {
    metadata.defines().iter()
        .filter(move |(_, definition)| writer_step::table_ended_at_cut(definition.dropped, definition.generation, cut.basis.position()))
        .map(|(table, _)| table)
}

/// The staged write of one record, the metadata after it, and the owner sections of the record's metadata.
pub(crate) struct Staged {
    pub(crate) write: Arc<StagedWrite>,
    pub(crate) meta: Arc<DbHead>,
    pub(crate) sections: super::MetadataSections,
    /// The labels of the stored rows the record ends, replaces or erases ([`super::ended_labels`]), as a batch names them.
    pub(crate) ended_labels: BTreeSet<Vec<u8>>,
}

/// The record a staging stages: its metadata, which folds first, and its effects on rows.
#[derive(Clone, Copy)]
pub(crate) struct RecordBody<'a> {
    pub(crate) metadata: &'a super::Metadata,
    pub(crate) effects: &'a [Effect],
    pub(crate) write_admission: Option<&'a rtdb_format::event::EventAdmission>,
    pub(crate) text_erase: Option<&'a TextEraseCorrections>,
    pub(crate) text_writes: RecordTextWrites<'a>,
    pub(crate) row_addresses: RecordRowAddresses<'a>,
    pub(crate) ended_labels: RecordEndedLabels<'a>,
    /// The legal deadline the record's receipt stated (`Receipt::erasure`), which each erase this staging records holds as its
    /// own: the bound in force at the commit, never recomputed from a configuration at replay (SHARD-v2 §5.1 K11). `None` for a
    /// record that erases nothing.
    pub(crate) erase_by: Option<Timestamp>,
    /// Whether the record is one of RTDB's own expiry sweeps ([`super::ResolvedTransact::is_expiry_sweep`]).
    pub(crate) sweep: bool,
    /// The receipt the record folds, which settles the history pins its transaction arms ([`settled_pins`]).
    pub(crate) settles: &'a crate::model::Receipt,
}

#[derive(Clone, Copy)]
pub(crate) enum RecordEndedLabels<'a> {
    Author,
    Carried(&'a BTreeSet<Vec<u8>>),
}

#[derive(Clone, Copy)]
pub(crate) enum RecordTextWrites<'a> {
    Author,
        Carried(Option<&'a TextWriteUpdates>),
}

#[derive(Clone, Copy)]
pub(crate) enum RecordRowAddresses<'a> {
    Author(Option<&'a ReceiptKeys>),
    Replay(Option<&'a RowAddresses>),
}

/// The ordered declarations and selected columns from which a writer derives signed coordinates.
pub(crate) struct ReceiptKeys(BTreeMap<TableRef, ReceiptKeyDefinition>);

struct ReceiptKeyDefinition {
    definition: Defined,
    keys: Vec<DeclaredWakeupKey>,
}

impl ReceiptKeys {
    pub(crate) fn bind(keys: &DeclaredWakeupKeys, mut definitions: BTreeMap<TableName, Defined>) -> Result<Self> {
        let bound = keys.bind(|table| definitions.get(table).map(|defined| &defined.def))?;
        Ok(Self(bound.into_iter().map(|(table, keys)| {
            let definition = definitions.remove(&table).ok_or_else(crate::errors::invalid_record)?;
            Ok((table.table_ref(), ReceiptKeyDefinition { definition, keys }))
        }).collect::<Result<_>>()?))
    }
}

impl ReceiptKeyDefinition {
    fn coordinates(
        &self, lineage: &LineageKeys, table: &TableRef, key: &[u8], valid: Interval, cells: &StructFields<Value>,
    ) -> Result<BTreeMap<String, u32>> {
        self.row_coordinates(lineage, table, &crate::typed::cells::row(&self.definition, key, valid, cells)?)
    }

    fn row_coordinates(&self, lineage: &LineageKeys, table: &TableRef, row: &rtdb_typed::model::Row) -> Result<BTreeMap<String, u32>> {
        self.keys.iter().map(|column| {
            let encoded = column.encode_row(row)?;
            let name = column.column();
            Ok((name.to_owned(), lineage.change_column_coordinate(table, name, &encoded)))
        }).collect()
    }

    /// The coordinates of the newest put of the row that counts, also below a delete.
    fn predecessor_coordinates(
        &self, base: &HeadState, histories: &dyn RowHistories, table: &TableRef, key: &[u8], iid: Iid,
    ) -> Result<BTreeMap<String, u32>> {
        let generation = base.meta.table(table).map_or(0, |definition| definition.generation);
        let erasures = base.snapshot().lineage_erasures();
        let standing = histories.believed(table, iid, Timestamp::MIN)?;
        let newest = match newest_counted_put(standing, table, iid, generation, erasures) {
            Some(event) => Some(event),
            None if standing.last().is_some_and(|event| !is_erase_event(event)) =>
                newest_counted_put(histories.history(table, iid)?, table, iid, generation, erasures),
            None => None,
        };
        let Some(StoredEvent { operation: StoredOperation::Put(cells), valid_time, .. }) = newest else { return Ok(BTreeMap::new()); };
        self.coordinates(base.snapshot().lineage_keys(), table, key, *valid_time, cells)
    }

    /// The coordinates under which an erase of `versions` of the row is signed. The lanes of a column hear of the erase by them.
    ///
    /// A row that was deleted and put again can have another value in the column. So a column is left out unless every image
    /// that the row ever showed holds the same value there. An erase of the newest put alone is signed under its value. A value
    /// that nobody can read counts as another one. An erase without the column names no lane, and every lane of the place hears
    /// of it. The read holds one image for each different value, so a long history refuses no erase.
    fn erased_coordinates(
        &self, base: &HeadState, histories: &dyn RowHistories, table: &TableRef, key: &[u8], iid: Iid, versions: &[EraseMark],
    ) -> Result<BTreeMap<String, u32>> {
        let columns = self.keys.iter().map(|column| column.column()).chain([rtdb_typed::model::PLACE]).map(str::to_owned).collect();
        let read = histories.shown(&ShownRead { table: table.clone(), iid, columns })?;
        let shown = &read.versions;
        let mark = |event: &StoredEvent| EraseMark {
            time: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
        };
        let images = match shown.first() {
            Some(newest) if *versions == [mark(newest)] => &shown[..1],
            _ => shown.as_slice(),
        };
        let generation = base.meta.table(table).map_or(0, |definition| definition.generation);
        if read.lacks.contains(rtdb_typed::model::PLACE) { return Ok(BTreeMap::new()); }
        self.agreed_coordinates(base.snapshot().lineage_keys(), generation, table, key, images, read)
    }

    /// The coordinates that all of `images` agree on, without the columns that some version of the row lacks. None at all if an
    /// image is no put of the table's `generation`, or if nobody can read it.
    fn agreed_coordinates(
        &self, lineage: &LineageKeys, generation: u64, table: &TableRef, key: &[u8], images: &[StoredEvent], read: &Shown,
    ) -> Result<BTreeMap<String, u32>> {
        let keyed: BTreeSet<String> = self.keys.iter().map(|column| column.column().to_owned()).collect();
        let mut signed: Option<BTreeMap<String, u32>> = None;
        for event in images {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(BTreeMap::new()); };
            if rtdb_fold_persisted::census::predates_generation(generation, crate::typed::cells::written_position(cells)) {
                return Ok(BTreeMap::new());
            }
            let row = crate::typed::cells::projected_row(&self.definition, key, event.valid_time, cells, Some(&keyed), |_| Ok(()));
            let Ok(held) = row.and_then(|row| self.row_coordinates(lineage, table, &row)) else {
                return Ok(BTreeMap::new());
            };
            match &mut signed {
                Some(signed) => signed.retain(|column, hash| held.get(column) == Some(hash)),
                None => signed = Some(held),
            }
        }
        Ok(Self::readable(signed, read))
    }

    /// The columns of `signed` that every version of the row holds readably.
    fn readable(signed: Option<BTreeMap<String, u32>>, read: &Shown) -> BTreeMap<String, u32> {
        let mut signed = signed.unwrap_or_default();
        signed.retain(|column, _| !read.lacks.contains(column));
        signed
    }
}

fn is_erase_event(event: &StoredEvent) -> bool { matches!(event.operation, StoredOperation::Erase) }

fn newest_counted_put<'e>(
    events: &'e [StoredEvent], table: &TableRef, iid: Iid, generation: u64, erasures: &LineageErasures,
) -> Option<&'e StoredEvent> {
    events.iter().take_while(|event| !is_erase_event(event)).find(|event| {
        matches!(&event.operation, StoredOperation::Put(cells)
            if !rtdb_fold_persisted::census::predates_generation(generation, crate::typed::cells::written_position(cells))
                && erasures.slot(table, iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal()).is_none())
    })
}

pub(super) fn admits_text_erase(head: &DbHead) -> bool {
    head.admitted_schemas().schemas()
        .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID)
}

/// Stages `record` and the receipt row at `cut` over `base`. Both the leader's resolve and a
/// follower's apply call this, so they cannot disagree about what a record writes. A definition evicts below `floor`:
/// the leader passes its head's history floor, and a replay the floor the record's entry carries.
///
/// A hold names its publication row by its table's oid. A table the record writes for the first time
/// takes its oid from the whole staged write, the system tables staging adds included, so such a record is staged
/// over an estimate first and again over the oids its write gives when the estimate missed.
///
/// The staged write carries the signed index entries it derives ([`crate::typed::derive::derive_write`]) over the row
/// versions `histories` holds at `base`: the leader's decision reads, or a follower's prefetch of the entry it applies.
///
/// The staged metadata has settled the history pins the record's transaction arms ([`settled_pins`]), so every head
/// a record is folded into, the writer's own candidates included, settles them alike.
#[allow(clippy::too_many_arguments)]
pub(crate) fn stage(
    base: &HeadState, cut: Cut, census_moment: Timestamp, record: RecordBody<'_>, receipt: ReceiptRow, floor: Timestamp,
    memory: &Arc<MemoryBudget>, adapter_frame: Option<&crate::adapter::SubmitFrame>, histories: &dyn RowHistories,
) -> Result<Staged> {
    let staged = stage_unsettled(base, cut, census_moment, record, receipt, floor, memory, adapter_frame, histories)?;
    Ok(Staged { meta: settled_pins(staged.meta, record.settles)?, ..staged })
}

/// The metadata after a folded receipt settled the history pins its transaction arms
/// ([`rtdb_fold_persisted::history::DbHead::settle_pins`]). The transaction committed when it took its `then` effects
/// and its adapter, if any, applied the primary arm. A written adapter alternative also has a `then` receipt,
/// but it did not record the primary arm's placements or releases.
/// Refuses a commit whose request the pins settled as refused: such a log contradicts itself, and nothing is folded from it.
fn settled_pins(meta: Arc<DbHead>, receipt: &crate::model::Receipt) -> Result<Arc<DbHead>> {
    let committed = writer_step::pins_settled_as_committed(
        matches!(receipt.outcome, crate::transaction_api::settlement::Outcome::Then),
        receipt.adapter.as_ref().is_none_or(rtdb_typed::submit::Evidence::applied_primary),
    );
    Ok(Arc::new(meta.settle_pins(receipt.key.as_bytes(), committed)?))
}

#[allow(clippy::too_many_arguments)]
fn stage_unsettled(
    base: &HeadState, cut: Cut, census_moment: Timestamp, record: RecordBody<'_>, receipt: ReceiptRow, floor: Timestamp,
    memory: &Arc<MemoryBudget>, adapter_frame: Option<&crate::adapter::SubmitFrame>, histories: &dyn RowHistories,
) -> Result<Staged> {
    let catalog = base.snapshot().table_catalog();
    let addressed: BTreeSet<&TableRef> = record.metadata.addressed_table().into_iter().collect();
    let renewed = renewed_tables(&base.meta, record.metadata);
    if writer_step::stage_single_pass(renewed.is_empty(), addressed.iter().all(|table| catalog.entry(table).is_some())) {
        return stage_over(base, catalog, cut, census_moment, record, receipt, floor, memory, adapter_frame, histories, DueRoom::beside(record.effects));
    }
    let oids = |catalog: &TableCatalog| addressed.iter().map(|table| catalog.entry(table).map(|entry| entry.oid)).collect::<Vec<_>>();
    let defined = record.metadata.defines().iter().map(|(table, _)| table);
    let estimate = catalog.with_renewed_oids(&renewed)?
        .with_entries_for(defined.chain(record.effects.iter().filter_map(Effect::written_table)).chain(addressed.iter().copied()).cloned())?;
    let staged = stage_over(base, &estimate, cut, census_moment, record, receipt.clone(), floor, memory, adapter_frame, histories, DueRoom::beside(record.effects))?;
    let written = staged.write.register_tables(catalog)?;
    if oids(&estimate) == oids(&written) { return Ok(staged); }
    let restaged = stage_over(base, &written, cut, census_moment, record, receipt, floor, memory, adapter_frame, histories, DueRoom::beside(record.effects))?;
    if oids(&restaged.write.register_tables(catalog)?) != oids(&written) {
        return Err(Anomaly::from_code(crate::errors::UNSTABLE_OIDS, "Restaging a record changed the tables its write registers"));
    }
    Ok(restaged)
}

/// `head` moved to `cut` by a record. A `sweep` leaves the version that the database is decided through.
pub(crate) fn advanced(head: &DbHead, cut: Cut, census_moment: Timestamp, sweep: bool) -> Result<DbHead> {
    match writer_step::advance_mode(sweep) {
        writer_step::AdvanceMode::Sweep => head.advance_sweep_at(cut, census_moment),
        writer_step::AdvanceMode::Normal => head.advance_at(cut, census_moment),
    }
}

#[allow(clippy::too_many_arguments)]
fn stage_over(
    base: &HeadState, catalog: &TableCatalog, cut: Cut, census_moment: Timestamp, record: RecordBody<'_>, receipt: ReceiptRow,
    floor: Timestamp, memory: &Arc<MemoryBudget>, adapter_frame: Option<&crate::adapter::SubmitFrame>, histories: &dyn RowHistories,
    mut due: DueRoom,
) -> Result<Staged> {
    let RecordBody { metadata, effects, write_admission, text_erase, text_writes, row_addresses: address_source, ended_labels: ended_source, erase_by, sweep, settles } = record;
    let erase_by = || erase_by.ok_or_else(crate::errors::invalid_record);
    let addresses = rtdb_fold_persisted::history::Addresses::new(catalog, base.snapshot().lineage_keys());
    let mut buffer = TransactionBuffer::new(base.snapshot().clone(), tx_key(cut)?, Arc::clone(memory))?;
    let before = &**base.meta;
    let address_admitted = writer_step::address_authoring_enabled(
        matches!(address_source, RecordRowAddresses::Author(_)),
        before.admitted_schemas().schemas().any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID),
    );
    let receipt_keys = match address_source {
        RecordRowAddresses::Author(keys) => keys,
        RecordRowAddresses::Replay(_) => None,
    };
    let mut row_slots = Vec::new();
    let mut keyed_rows = Vec::new();
    let mut arm_coordinates = BTreeMap::new();
    // A held copy and its index entries are addressed at the copy's source row's cell, where they lie (SHARD-v2 R33, R57 §1, R75).
    // The record's metadata folds ahead of its rows (Pass B §3.4): a definition takes effect at the transaction's start.
    for (table, definition) in metadata.defines() {
        let columns = definition.schema.columns().into_iter().collect::<Vec<_>>();
        buffer.declare_table(table.clone(), columns.iter().map(|(name, _)| name.clone()))?;
        // Scoped SQL binds to declared columns, independent of the rows it can see.
        buffer.record_sql_declaration(table, &columns)?;
    }
    let mut folded = metadata.fold(&advanced(before, cut, census_moment, sweep)?, floor, &addresses)?;
    // A replacement retracts its predecessor before an exact closure can remove the replacement.
    // Family resolutions carry only digests, so a wrapping floor cannot stand in for these effects.
    let closed = crate::record_effect::closed_by(effects);
    let mut lost = rtdb_fold_persisted::persisted::timeseries_store::LostSamples::default();
    if !closed.is_empty() {
        let (series, taken) = folded.instant_series().close_at(cut.basis.version(), &closed.into_iter().collect())?;
        folded = folded.with_instant_series(series);
        lost = taken;
    }
    // The domains the record's tables declare as its folded head holds them, a table the record drops included.
    let structural = crate::record_effect::structural_change(metadata.defines(), effects,
        &|table| folded.index().definition(table, cut.basis).and_then(|definition| definition.domain.as_ref()));
    let mut meta = folded.with_structural_change(structural);
    if let Some(edit) = metadata.staging() {
        let section = rtdb_value::schema::Framed::encode(edit)?;
        meta = meta.fold_control(&section, cut.basis.position())?;
    }
    // Only a decision refuses. The replay of a record that an earlier build decided folds it whatever it holds.
    if matches!(address_source, RecordRowAddresses::Author(_)) {
        meta.instant_series().require_room(metadata.instant_edits(), meta.limits().instant_series_bytes)?;
    }
    let mut sections = metadata.sections(floor, &addresses)?;
    let mut labels: Vec<_> = metadata.instant_edits().iter().map(|edit| edit.label.clone()).collect();
    let mut ended = match ended_source {
        RecordEndedLabels::Author => lost.labels,
        RecordEndedLabels::Carried(labels) => labels.clone(),
    };
    if matches!(ended_source, RecordEndedLabels::Author) && super::ended_labels::ends_unknown_labels(base, metadata, effects) {
        ended.insert(super::ended_labels::unknown_label());
    }
    let mut counts_declared = false;
    let mut reindexed = Vec::new();
    let mut masked = Vec::new();
    let mut rows = RowStep::at(buffer.staged_events());
    for effect in effects {
        // A record writes one row of the receipts, its own, which is appended after its effects.
        if effect.written_table().is_some_and(is_receipts_table) { return Err(crate::errors::invalid_record()); }
        // A keyed change read finds a typed row by its signed address, and the erase of a whole row signs none. A typed
        // row is erased by its versions ([`keyed_exact_erase_addresses`]).
        if erases_typed_row_whole(effect) { return Err(crate::errors::invalid_record()); }
        let typed_key = typed_put_key(effect)?;
        match effect.ledger_change() {
            LedgerChange::Places { table, placement } => {
                buffer.declare_table(table.clone(), std::iter::empty::<String>())?;
                buffer.declare_placement(table.clone(), placement.clone())?;
            }
            LedgerChange::Versions { table, iid, versions } => masked.push((table, iid, versions)),
            // The record's closures are folded ahead of its rows.
            LedgerChange::Closes(_) | LedgerChange::Keeps => {}
        }
        match effect {
            Effect::Put { table, valid, cells } => {
                // A unit's marker is an erase by unit's closure: the record owes an erase ledger entry naming the unit,
                // so its erase has a legal deadline even where it reached no version.
                if *table == crate::erased_units::marker_table() {
                    meta = meta.record_erase(erase_by()?)?;
                }
                if let Some(label) = meta.visibility(table).and_then(|visibility| visibility.label(cells)) {
                    labels.push(label.to_vec());
                }
                // The id says how the row is stored, whoever decided the record. No untyped write has a byte id
                // ([`super::decide::author::ClearedArm`]).
                if let Some(key) = typed_key {
                    let document = crate::typed::cells::document(cells, memory)?;
                    let admission = write_admission.filter(|_| application_event_table(effect).is_some());
                    buffer.append_funded_put_document(table, &EntityId::Binary(key.clone()), Some(cells), document, *valid, admission)?;
                } else if matches!(cells.get("_id"), Some(Value::Binary(_))) {
                    buffer.put_byte_key(table.clone(), cells.clone(), *valid)?;
                } else {
                    buffer.put(table.clone(), cells.clone(), *valid)?;
                }
            }
            Effect::Delete { table, id, valid, units } => {
                buffer.delete(table.clone(), id, *valid)?;
                buffer.record_last_delete_units(table, DeleteUnits::of(units.iter().map(Vec::as_slice))?)?;
            }
            Effect::DeletePlaced { table, id, iid, valid, units } => {
                buffer.delete_placed(table, id, key_place(table, id).as_ref(), *iid, *valid)?;
                buffer.record_last_delete_units(table, DeleteUnits::of(units.iter().map(Vec::as_slice))?)?;
            }
            Effect::Erase { table, id } => {
                buffer.erase(table.clone(), id)?;
                meta = meta.record_erase(erase_by()?)?;
            }
            Effect::EraseIid { table, id, iid } => {
                buffer.erase_placed(table, id, key_place(table, id).as_ref(), *iid)?;
                meta = meta.record_erase(erase_by()?)?;
            }
            Effect::EraseVersions { table, id, iid, versions, ends_visible, kept_counts } => {
                meta = meta.record_erase(erase_by()?)?;
                if !kept_counts.is_empty() {
                    let EntityId::Binary(key) = id else { return Err(crate::errors::invalid_record()); };
                    let (place, _) = rtdb_value::place::split_key(key).ok_or_else(crate::errors::invalid_record)?;
                    if !ends_visible { return Err(crate::errors::invalid_record()); }
                    // Legacy count-only records have no event evidence.
                    if kept_counts.iter().all(|count| count.event.is_none() && count.group.is_none()) {
                        for projection in kept_counts.iter().map(|count| count.projection).collect::<BTreeSet<_>>() {
                            meta = meta.keep_total_count(table, place, projection, 1, floor)?;
                        }
                    } else {
                        let erased = ErasedRow { table, place, iid: *iid, versions };
                        for count in kept_counts {
                            let event = count.event.as_ref().ok_or_else(|| kept_event_forged("A kept count carries no event beside one that does"))?;
                            authenticate_kept_event(base, &meta, cut, &erased, count, event)?;
                            meta = match &count.group {
                                Some(group) => meta.settle_erased_contribution(event, &group.contribution(event.projection, false), floor)?,
                                None => meta.settle_kept_event(event, floor)?,
                            };
                        }
                    }
                }
            }
            Effect::FamilyErase { .. } | Effect::RowsOwed { .. } => meta = meta.record_erase(erase_by()?)?,
            Effect::HeldCopies { unit, step } => meta = meta.step_held_copies(*unit, *step)?,
            Effect::LineageAttach(_) => {}
            // A unit's registration, freeze or closure at its anchor, and its marker at the writing owner (SHARD-v2 §5.1): fold
            // state of the owner that keeps the effect, which no event carries.
            Effect::BindingPremise { adopted_from, .. } if adopted_from.is_none() =>
                return Err(crate::errors::invalid_record()),
            Effect::BindingPremise { .. } => {}
            Effect::FoldExpired { table, place, projection, events } => {
                let table = table.table_ref();
                let generation = meta.table(&table).ok_or_else(crate::errors::invalid_record)?.generation;
                let class = base.snapshot().placement(&table);
                for event in events {
                    if !writer_step::expiry_fold_group_valid(rtdb_index::projection::Projection::is_expiry_folded_count(projection), event.group.is_some()) {
                        return Err(kept_event_forged("An expiry fold does not carry its projection's contribution"));
                    }
                    let iid = crate::typed::placer::row_iid(base.snapshot().lineage_keys(), &class, &table, &event.key)?;
                    let identity = rtdb_index::kept_total::KeptEvent {
                        database: cut.basis.database_id(), ended_at: cut.basis.position(), owner: HOME_OWNER,
                        table: table.clone(), generation, projection: *projection, place: place.clone(),
                        version: event.version, deadline: Some(event.deadline),
                    };
                    if iid.0 != event.version.iid || identity.ending(cut.system_time.0) != rtdb_index::kept_total::Ending::Expiry
                        || !rtdb_value::place::split_key(&event.key).is_some_and(|(name, _)| name == place)
                    {
                        return Err(kept_event_forged("An expiry fold names a different place, row, or expiry than its ending permits"));
                    }
                    meta = match &event.group {
                        Some(group) => meta.settle_expiry_contribution(&identity, &group.contribution(*projection, true), cut.system_time, floor)?,
                        None => meta.settle_kept_event(&identity, floor)?,
                    };
                }
            }
            Effect::CountGroup { group, count } => {
                let table = group_counts_table();
                if !std::mem::replace(&mut counts_declared, true) { buffer.declare_table(table.clone(), GROUP_COUNT_COLUMNS.map(str::to_owned))?; }
                if count.is_empty() { buffer.delete(table, &group.id(), Interval::ALL)?; } else { buffer.put_byte_key(table, count.cells(group), Interval::ALL)?; }
            }
            Effect::Place { .. } => {}
            Effect::CensusIndex { table, rows } => reindexed.push((table, rows)),
        }
        rows = rows.after(effect.stages_row(), buffer.staged_events(), effect_table_end(&buffer, effect))
            .ok_or_else(crate::errors::invalid_record)?;
        if typed_key.is_none() && let Some(admission) = write_admission && let Some(table) = application_event_table(effect) {
            buffer.record_last_write_admission(table, admission)?;
        }
        if matches!(ended_source, RecordEndedLabels::Author) && let Some((table, iid, taken)) = taken_rows(&buffer, effect)? {
            super::ended_labels::ended_labels(base, &meta, histories, table, iid, taken, &mut ended)?;
        }
        if address_admitted && let Some((table, header)) = addressed_event(&buffer, effect)?
        {
            let receipt = rtdb_format::event::writer_change_key(table, header);
            let signed = keyed_rows.len();
            let lineage = base.snapshot().lineage_keys();
            if let Some((_, key)) = keyed_slice(effect)
                && let Some(mut address) = keyed_address_for_key(lineage, table, key, header.iid, receipt)?
            {
                if let Some(columns) = receipt_keys.and_then(|selected| selected.0.get(table)) {
                    let row = (table, header.iid);
                    address.column_coordinates = match effect {
                        Effect::Put { cells, valid, .. } => {
                            let coordinates = columns.coordinates(lineage, table, key, *valid, cells)?;
                            arm_coordinates.insert(row, coordinates.clone());
                            coordinates
                        }
                        _ => match arm_coordinates.get(&row) {
                            Some(coordinates) => coordinates.clone(),
                            None => columns.predecessor_coordinates(base, histories, table, key, header.iid)?,
                        },
                    };
                }
                keyed_rows.push(address);
            }
            if owes_an_address(effect) && keyed_rows.len() == signed { return Err(crate::errors::invalid_record()); }
            row_slots.push(RowSlot { table: table.clone(), writer_receipt: receipt });
        } else if address_admitted && owes_an_address(effect) {
            return Err(crate::errors::invalid_record());
        }
    }
    super::system_tables::write_declarations(metadata.defines(), before, cut, &mut buffer)?;
    // The folded deadline table records the rows this record removes ahead of its own deadline edits, in the order the
    // writer stages both into the deadline index: a removal ends the slots armed before it, and the record's own arms
    // stand (NoDeadlineOutlivesItsRow).
    let removals = row_removals(cut, metadata, effects, ended_addresses(settles));
    let row_deadlines = match adapter_frame {
        Some(frame) => match frame.outcome() {
            rtdb_typed::judge::BatchOutcome::Writes { row_deadlines, .. } => row_deadlines.clone(),
            rtdb_typed::judge::BatchOutcome::Refused(_) => Vec::new(),
        },
        None => Vec::new(),
    };
    let table = rtdb_row_deadlines::row_deadlines_table();
    let has_table = base.catalog().tables().any(|existing| *existing == table) || base.snapshot().contains_table(&table);
    if writer_step::row_deadlines_table_needed(!row_deadlines.is_empty(), has_table, !removals.is_empty()) {
        use rtdb_row_deadlines::{
            ROW_DEADLINE_COLUMNS, row_deadline_armed_cells, row_deadline_cleared_cells, row_deadline_slot_id, row_deadline_table_cleared_cells,
        };
        buffer.declare_table(table.clone(), ROW_DEADLINE_COLUMNS.map(str::to_owned))?;
        let valid = Interval::new(cut.system_time, Timestamp::MAX)?;
        let lineage_keys = base.snapshot().lineage_keys();
        for dropped in &removals.tables {
            buffer.put_byte_key(table.clone(), row_deadline_table_cleared_cells(dropped)?, valid)?;
        }
        for row in &removals.rows {
            let row = folded_row(lineage_keys, &buffer.placement(&row.table), &row.table, &row.row_key)?;
            buffer.put_byte_key(table.clone(), row_deadline_cleared_cells(&row)?, valid)?;
        }
        for (row, role) in &removals.slots {
            // The record's own edit of the slot is its newest entry.
            if row_deadlines.iter().any(|edit| edit.address.role == *role && edit.address.key.table == row.table && edit.address.key.bytes == row.row_key) {
                continue;
            }
            let row = folded_row(lineage_keys, &buffer.placement(&row.table), &row.table, &row.row_key)?;
            buffer.delete(table.clone(), &row_deadline_slot_id(&row, role), valid)?;
        }
        for edit in row_deadlines {
            let key = &edit.address.key;
            let row = folded_row(lineage_keys, &buffer.placement(&key.table), &key.table, &key.bytes)?;
            match edit.armed {
                Some(armed) => buffer.put_byte_key(table.clone(), row_deadline_armed_cells(&row, &edit.address.role, armed)?, valid)?,
                None => buffer.delete(table.clone(), &row_deadline_slot_id(&row, &edit.address.role), valid)?,
            }
        }
    }
    let rows = RowStep::at(buffer.staged_events());
    receipt.clone().append(cut, &mut buffer)?;
    rows.after(true, buffer.staged_events(), table_end(&buffer, &receipts_table())).ok_or_else(crate::errors::invalid_record)?;
    let renewed = renewed_tables(before, metadata);
    // The record and the batch's row outlive an erase of the labelled rows, so both name a label by its digest. A record that
    // was carried here names its ended labels so already.
    let named = |label: &Vec<u8>| rtdb_fold_persisted::persisted::batch_label(base.snapshot().lineage_keys(), label);
    if matches!(ended_source, RecordEndedLabels::Author) { ended = ended.iter().map(named).collect(); }
    let labels = labels.iter().map(named).chain(ended.iter().cloned()).collect();
    let write = buffer.stage()?.with_labels(labels).with_renewed_tables(renewed.clone());
    // Only an author refuses: a replay installs what the log acknowledged.
    if matches!(address_source, RecordRowAddresses::Author(_)) { base.snapshot().require_page_layout(&write, memory)?; }
    let keys = base.snapshot().lineage_keys();
    for table in renewed.iter().chain(ended_tables(cut, metadata)) {
        meta.census_fold_mut().drop_table(census::table_id(keys, table))?;
    }
    for (table, rows) in reindexed {
        if !writer_step::census_table_applies(census::includes(table), meta.table(table).is_some_and(|definition| definition.dropped)) { continue; }
        let table_id = census::table_id(keys, table);
        let census = meta.census_fold_mut();
        for (iid, segments) in rows {
            census.update_index_bytes((table_id, *iid), cut.system_time, segments)?;
        }
    }
    for (table, written) in write.tables() {
        if !census::includes(table) { continue; }
        let table_id = census::table_id(keys, table);
        if meta.table(table).is_some_and(|definition| definition.dropped) {
            meta.census_fold_mut().drop_table(table_id)?;
        } else if let Some(batch) = written.batch() {
            let definition = meta.table(table).cloned();
            let census = meta.census_fold_mut();
            for row in 0..batch.len() {
                census.apply_event(table, definition.as_ref(), table_id, cut.system_time, batch.view().read_event(row)?)?;
            }
        }
    }
    for &(table, iid, versions) in &masked {
        if census::includes(table) {
            meta.census_fold_mut().erase_versions(census::table_id(keys, table), iid, versions)?;
        }
    }
    use crate::typed::derive::TextPublication;
    let mut authored = TextWriteProjections::new();
    let mut sql = SqlTextWriteProjections::new();
    let mut retiring = TextEraseSources::new();
    let authors_local_writes = before.admitted_schemas().schemas()
        .any(|(family, id)| family == TextWriteUpdates::NAME && id == TextWriteUpdates::ID);
    let admits_corrections = admits_text_erase(before);
    let publication = match text_writes {
        RecordTextWrites::Author if authors_local_writes => {
            if writer_step::author_text_erases_planned(admits_corrections, effects.iter().any(Effect::is_erase)) {
                retiring = crate::text_erase::plan(base, &write, effects)?;
            }
            TextPublication::Author { writes: &mut authored, sql: &mut sql, erases: &mut retiring, due: &mut due }
        }
        RecordTextWrites::Carried(Some(updates)) => TextPublication::Replay(updates),
        RecordTextWrites::Author | RecordTextWrites::Carried(None) => TextPublication::Derived,
    };
    // The owner's own append stages the changes of its expiry deadlines under that append's reservation (SHARD-v2 R69), so only
    // the author derives them. No record carries them, and a replay does not prefetch the rows that lose versions.
    let mut automatic_expiries = BTreeMap::new();
    let expiries = matches!(text_writes, RecordTextWrites::Author)
        .then(|| crate::typed::derive::ExpiryChanges::beside(&mut automatic_expiries, &masked));
    let index = crate::index_settlement::settle_write(&write, cut.basis.position(), histories, base, &mut meta, text_erase, publication, expiries)?;
    sections.text_writes = match text_writes {
        RecordTextWrites::Carried(updates) => updates.cloned(),
        RecordTextWrites::Author if !authored.is_empty() || !sql.is_empty() => Some(TextWriteUpdates::new(cut, authored, sql)?),
        RecordTextWrites::Author => None,
    };
    if due.counted() && let Some(updates) = &sections.text_writes
        && writer_step::text_writes_restage_needed(true, true, crate::index_settlement::leaves_room(&write, updates)?)
    {
        return stage_over(base, catalog, cut, census_moment, record, receipt, floor, memory, adapter_frame, histories, DueRoom::none());
    }
    // The definition is judged first. The other refusal tells the caller to drop an index that was there before.
    if matches!(text_writes, RecordTextWrites::Author) && authors_local_writes {
        crate::index_settlement::require_definitions_countable(metadata.defines(), &write, histories, base, &meta)?;
        crate::index_settlement::require_later_counts_fit(&write, histories, base, &meta)?;
    }
    if let (RecordTextWrites::Author, Some(updates)) = (text_writes, &sections.text_writes) {
        crate::index_settlement::require_counts_fit(updates, &write, histories, &meta)?;
    }
    if address_admitted {
        for (table, key, versions, mut routes) in keyed_exact_erase_addresses(keys, effects)? {
            if let Some(columns) = receipt_keys.and_then(|selected| selected.0.get(table)) {
                let coordinates = columns.erased_coordinates(base, histories, table, key, routes[0].iid, &versions)?;
                for route in &mut routes {
                    route.column_coordinates = coordinates.clone();
                }
            }
            for route in routes {
                row_slots.push(RowSlot { table: table.clone(), writer_receipt: route.writer_receipt });
                keyed_rows.push(route);
            }
        }
        row_slots.sort_unstable_by_key(|slot| slot.writer_receipt);
    }
    if !row_slots.is_empty() {
        sections.row_addresses = Some(RowAddresses::from_local_slots(
            cut.basis.database_id(), rtdb_value::coord::Version(cut.basis.position()), row_slots,
        )?.with_keyed_rows(keyed_rows)?);
    }
    if let RecordRowAddresses::Replay(carried) = address_source {
        sections.row_addresses = carried.cloned();
    }
    if let Some(addresses) = &sections.row_addresses {
        meta.record_row_addresses(addresses.clone())?;
    }
    crate::text_erase::retain_held(&meta, &mut retiring);
    let authored_erase = (!retiring.is_empty()).then(|| before.prepare_text_erase(cut, retiring)).transpose()?;
    let foldable = text_erase.map(|evidence| crate::typed::derive::foldable_corrections(&write, histories, &mut meta, evidence)).transpose()?;
    let evidence = text_erase.or(authored_erase.as_ref());
    if let Some(evidence) = foldable.as_ref().or(evidence) {
        if text_erase.is_some_and(TextEraseCorrections::has_sources) {
            let planned = crate::text_erase::plan_held(base, &meta, &write, effects)?;
            if evidence.source_transitions().len() != planned.len() || evidence.source_transitions().iter().any(|(place, edit)| {
                planned.get(place).is_none_or(|expected| expected.retired != edit.retired)
            }) {
                return Err(crate::errors::invalid_record());
            }
        }
        meta = meta.with_text_erase_corrections(evidence.clone())?;
    }
    if evidence.is_none_or(TextEraseCorrections::has_sources) {
        crate::index_settlement::republish_erased_corpora(&write, effects, histories, base, &mut meta, evidence)?;
    }
    sections.text_erase = evidence.cloned();
    meta.retire_resting_text();
    let write = write.with_index(index);
    Ok(Staged { write: Arc::new(write.with_automatic_expiries(automatic_expiries).with_erased_series(lost.places)), meta: Arc::new(meta), sections, ended_labels: ended })
}

pub(super) fn application_event_table(effect: &Effect) -> Option<&TableRef> {
    if !effect.row_change().is_some_and(RowChange::stages_event) { return None; }
    let table = effect.written_table()?;
    (!rtdb_typed::client_write::engine_table(&table.schema, &table.table)
        && *table != receipts_table()).then_some(table)
}

/// The count of staged events at the last one of `table`.
fn table_end<S: TransactionBase>(buffer: &TransactionBuffer<S>, table: &TableRef) -> Option<u64> {
    buffer.last_buffered_event(table)?.position?.ordinal.checked_add(1)
}

/// [`table_end`] of the table in which `effect` stages its row.
fn effect_table_end<S: TransactionBase>(buffer: &TransactionBuffer<S>, effect: &Effect) -> Option<u64> {
    match effect {
        Effect::CountGroup { .. } => table_end(buffer, &group_counts_table()),
        _ => table_end(buffer, effect.written_table()?),
    }
}

/// What the row effect just staged takes from the readers of the stored row it names.
fn taken_rows<'a, S: TransactionBase>(
    buffer: &TransactionBuffer<S>, effect: &'a Effect,
) -> Result<Option<(&'a TableRef, Iid, super::ended_labels::Ended<'a>)>> {
    use super::ended_labels::Ended;
    let staged = |table: &TableRef| buffer.last_buffered_event(table).ok_or_else(crate::errors::invalid_record);
    Ok(match effect {
        Effect::Put { table, .. } | Effect::Delete { table, .. } | Effect::DeletePlaced { table, .. } => {
            let header = staged(table)?;
            Some((table, header.iid, Ended::Slice(header.valid_time)))
        }
        Effect::Erase { table, .. } | Effect::EraseIid { table, .. } => Some((table, staged(table)?.iid, Ended::Row)),
        Effect::EraseVersions { table, iid, versions, .. } => Some((table, *iid, Ended::Versions(versions))),
        Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::CountGroup { .. } | Effect::CensusIndex { .. }
        | Effect::FoldExpired { .. } | Effect::Place { .. } | Effect::HeldCopies { .. } | Effect::BindingPremise { .. }
        | Effect::LineageAttach(_) => None,
    })
}

/// The payload-free address and original writer identity of the row event just staged by this effect.
/// The identity is derived from the buffer's assigned header, which already accounts for writes with no address.
fn addressed_event<'a, S: TransactionBase>(
    buffer: &TransactionBuffer<S>, effect: &'a Effect,
) -> Result<Option<(&'a TableRef, rtdb_value::time::EventHeader)>> {
    let Some((table, _)) = keyed_slice(effect) else { return Ok(None) };
    if rtdb_typed::client_write::engine_table(&table.schema, &table.table) {
        return Ok(None);
    }
    let header = buffer.last_buffered_event(table).ok_or_else(crate::errors::invalid_record)?;
    Ok(Some((table, header)))
}

/// Whether the event that `effect` stages has to sign the address of the row it changes. A wakeup on the row is matched
/// with [`Effect::changed_row`] and judged from the signed addresses alone, so a change without one would pass both unseen.
/// An exact erase stages no event and signs its ledger entry instead ([`keyed_exact_erase_addresses`]).
fn owes_an_address(effect: &Effect) -> bool {
    effect.row_change().zip(effect.changed_row()).is_some_and(|(change, (table, key))|
        change.owes_an_address(typed_data_table(table), rtdb_value::place::split_key(key).is_some()))
}

#[cfg(test)]
#[test]
fn every_row_change_that_a_wakeup_is_matched_with_signs_an_address_or_is_refused() {
    use rtdb_fold_persisted::history::held_copies_step::HeldCopiesStep;
    let keys = LineageKeys::derive(&[8; 32]).unwrap();
    let table = TableRef::new("app", "jobs");
    let key = rtdb_value::place::row_key(b"input", b"x");
    let (id, iid) = (EntityId::Binary(key.clone()), Iid([5; 16]));
    let mark = rtdb_fold_core::erasure::EraseMark { time: Timestamp(10), version: 3, ordinal: 1 };
    let erase = |versions| Effect::EraseVersions {
        table: table.clone(), id: id.clone(), iid, versions, ends_visible: false, kept_counts: BTreeSet::new(),
    };
    let put = |id: Value| Effect::Put { table: table.clone(), valid: Interval::ALL, cells: StructFields::from([("_id".into(), id)]) };
    let changes = [
        put(Value::Binary(key.clone())),
        Effect::Delete { table: table.clone(), id: id.clone(), valid: Interval::ALL, units: BTreeSet::new() },
        Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid, valid: Interval::ALL, units: BTreeSet::new() },
        Effect::Erase { table: table.clone(), id: id.clone() },
        Effect::EraseIid { table: table.clone(), id: id.clone(), iid },
        erase(vec![mark]),
    ];
    for change in &changes {
        assert_eq!(change.changed_row(), Some((&table, key.as_slice())), "{change:?}");
        let staged = keyed_slice(change) == Some((&table, key.as_slice()));
        let ledger = keyed_exact_erase_addresses(&keys, std::slice::from_ref(change)).unwrap().len() == 1;
        assert_eq!(owes_an_address(change), !ledger, "{change:?}");
        assert!(staged || ledger || erases_typed_row_whole(change), "nothing names {change:?}");
    }
    for silent in [
        erase(Vec::new()), put(Value::I64(1)), Effect::Place { table: table.clone(), placement: Default::default() },
        Effect::FamilyErase { issuer: [1; 16], position: 1, units: vec![[2; 32]], part: 0, more: false },
        Effect::RowsOwed { subjects: 1 },
        Effect::HeldCopies { unit: [3; 32], step: HeldCopiesStep::Written { copies: 1 } },
    ] {
        assert_eq!(silent.changed_row(), None, "{silent:?}");
        assert!(!owes_an_address(&silent));
    }
}

fn erases_typed_row_whole(effect: &Effect) -> bool {
    effect.row_change().zip(effect.written_table()).is_some_and(|(change, table)| change.is_unsigned(typed_data_table(table)))
}

#[cfg(test)]
#[test]
fn only_a_typed_row_is_never_erased_whole() {
    let id = EntityId::Binary(rtdb_value::place::row_key(b"input", b"x"));
    let name = TableName::new("app", "jobs").unwrap();
    for (table, refused) in [
        (name.table_ref(), true), (rtdb_typed::seek::Index::Units.of(&name), false), (TableRef::new("public", "jobs"), false),
    ] {
        assert_eq!(erases_typed_row_whole(&Effect::Erase { table: table.clone(), id: id.clone() }), refused);
        assert_eq!(erases_typed_row_whole(&Effect::EraseIid { table, id: id.clone(), iid: Iid([5; 16]) }), refused);
    }
}

/// The row whose event `effect` stages and signs the address of, by its table and storage key.
fn keyed_slice(effect: &Effect) -> Option<(&TableRef, &[u8])> {
    match effect.row_change()? {
        RowChange::Slice => effect.changed_row(),
        RowChange::Row | RowChange::Versions => None,
    }
}

fn keyed_address_for_key(
    keys: &LineageKeys, table: &TableRef, key: &[u8], iid: Iid, writer_receipt: [u8; 32],
) -> Result<Option<KeyedRowAddress>> {
    if !typed_data_table(table) { return Ok(None); }
    let row_hash = keys.row_coordinate(table, key);
    let Some((place, _)) = rtdb_value::place::split_key(key) else { return Ok(None); };
    Ok(Some(KeyedRowAddress {
        writer_receipt, iid, place_digest: keys.change_place(table, place), row_hash,
        column_coordinates: BTreeMap::new(),
    }))
}

/// Exact erasures have no buffered writer event. Sign their ledger position and the position of a possible
/// survivor repair while the effect still holds the typed storage key. Projection decides whether a survivor exists.
fn keyed_exact_erase_addresses<'a>(
    keys: &LineageKeys, effects: &'a [Effect],
) -> Result<Vec<(&'a TableRef, &'a [u8], Vec<EraseMark>, [KeyedRowAddress; 2])>> {
    let mut seen: BTreeMap<_, usize> = BTreeMap::new();
    let mut addresses: Vec<(_, _, Vec<EraseMark>, _)> = Vec::new();
    for effect in effects {
        let Effect::EraseVersions { table, id: EntityId::Binary(key), iid, versions, .. } = effect else { continue; };
        if versions.is_empty() { continue; }
        // Two effects on one row are one erase with one address.
        if let Some(&held) = seen.get(&(table, *iid)) {
            if let Some((_, _, taken, _)) = addresses.get_mut(held) { taken.extend(versions); }
            continue;
        }
        let [ledger, repair] = [ChangeEventOrder::Ledger, ChangeEventOrder::ExactImage]
            .map(|order| change_event_key(table, order, &[&iid.0]));
        let Some(ledger) = keyed_address_for_key(keys, table, key, *iid, ledger)? else { continue; };
        let repair = KeyedRowAddress { writer_receipt: repair, ..ledger.clone() };
        seen.insert((table, *iid), addresses.len());
        addresses.push((table, key.as_slice(), versions.clone(), [ledger, repair]));
    }
    Ok(addresses)
}

#[cfg(test)]
#[test]
fn keyed_exact_erasure_signs_the_ledger_and_repair_in_the_row_id_namespace() {
    let keys = LineageKeys::derive(&[8; 32]).unwrap();
    let table = TableRef::new("app", "jobs");
    let row = rtdb_value::place::row_key(b"input", b"x");
    let iid = Iid([5; 16]);
    let erase = Effect::EraseVersions {
        table: table.clone(), id: EntityId::Binary(row.clone()), iid,
        versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(10), version: 3, ordinal: 1 }],
        ends_visible: false, kept_counts: BTreeSet::new(),
    };
    let effects = [erase.clone(), erase];
    let pairs = keyed_exact_erase_addresses(&keys, &effects).unwrap();
    let [(held, key, _, routes)] = pairs.as_slice() else { panic!("expected one erased row"); };
    assert_eq!(*held, &table);
    assert_eq!(*key, row.as_slice());
    let receipts = [ChangeEventOrder::Ledger, ChangeEventOrder::ExactImage].map(|order| change_event_key(&table, order, &[&iid.0]));
    assert_eq!(routes.each_ref().map(|route| route.writer_receipt), receipts);
    for route in routes {
        assert_eq!(route.iid, iid);
        assert_eq!(route.place_digest, keys.change_place(&table, b"input"));
        assert_eq!(route.row_hash, keys.row_coordinate(&table, &row));
    }
}

#[cfg(test)]
#[test]
fn declared_key_receipt_uses_the_bound_column_coordinate() {
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, Row, TableDef, ValidTime, Value as Cell},
        changes::KeySelector,
        submit::wakeup_lane::WakeupInterest,
    };

    let table = TableName::new("app", "jobs").unwrap();
    let definition = TableDef {
        table: table.clone(),
        columns: vec![
            ColumnDef { name: "queue".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
        ],
        indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    };
    let enrollment = WakeupInterest::new_keyed(
        uuid::Uuid::from_u128(1), table.clone(), None, KeySelector::DeclaredColumn("queue".into()),
        rtdb_typed::changes::lanes::LaneCount::ONE,
    ).unwrap();
    let columns = ReceiptKeys::bind(
        &DeclaredWakeupKeys::from_interests([&enrollment]),
        BTreeMap::from([(table.clone(), Defined::fresh(definition.clone()))]),
    ).unwrap();
    let row = Row {
        place: b"input".to_vec(), id: b"x".to_vec(), units: BTreeSet::new(),
        columns: BTreeMap::from([("queue".into(), Cell::Utf8("east".into())), ("body".into(), Cell::Utf8("message".into()))]),
        valid: ValidTime::ALWAYS, expires: None,
    };
    let table = table.table_ref();
    let lineage = LineageKeys::derive(&[8; 32]).unwrap();
    let cells = crate::typed::cells::cells(&row).unwrap();
    let encoded = DeclaredWakeupKey::bind(&definition, "queue").unwrap().encode_row(&row).unwrap();
    assert_eq!(
        columns.0[&table].coordinates(&lineage, &table, &row.key(), Interval::ALL, &cells).unwrap(),
        BTreeMap::from([("queue".into(), lineage.change_column_coordinate(&table, "queue", &encoded))]),
    );
}

#[cfg(test)]
#[test]
fn keyed_row_address_uses_the_logical_place_and_the_r73_row_coordinate() {
    let keys = LineageKeys::derive(&[8; 32]).unwrap();
    let table = TableRef::new("app", "jobs");
    let row = rtdb_value::place::row_key(b"input", b"x");
    let iid = Iid([5; 16]);
    let effect = Effect::Delete { table: table.clone(), id: EntityId::Binary(row.clone()), valid: Interval::ALL, units: BTreeSet::new() };
    let position = keyed_address_for_key(&keys, &table, keyed_slice(&effect).unwrap().1, iid, [4; 32]).unwrap().unwrap();
    assert_eq!(position.writer_receipt, [4; 32]);
    assert_eq!(position.iid, iid);
    assert_eq!(position.row_hash, keys.row_coordinate(&table, &row));
    assert_eq!(position.place_digest, keys.change_place(&table, b"input"));
    assert_ne!(position.place_digest, keys.change_place(&table, b"output"));
}


/// The tables `metadata` redeclares after their drop, in an earlier commit or in this one, each of which takes a fresh oid, so
/// that what named the dropped table by its oid, the publication address of a hold, names no table rather than the redeclared one.
fn renewed_tables(before: &DbHead, metadata: &super::Metadata) -> BTreeSet<TableRef> {
    let mut latest = BTreeMap::new();
    metadata.defines().iter().filter(|defined| {
        let (table, definition) = *defined;
        let dropped = latest.insert(table, definition.dropped)
            .unwrap_or_else(|| before.definition(table, before.head().basis).is_some_and(|previous| previous.dropped));
        super::index_change::renews(dropped, definition.dropped)
    }).map(|(table, _)| table.clone()).collect()
}

/// One `rtdb$receipts` row: its `_id` is `hash(namespace ‖ key)`, so a lookup is a point read. A row anchored at a
/// place has `hash(namespace ‖ key) ‖ place` as its `_id` and is keyed at that place.
/// Its `_units` attachment names the erasure units its receipt depends on: a family erase closing any of them redacts
/// the row's body, never its occupancy (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers). The attachment is not
/// an application row's: it registers no unit, owes no erase ledger entry and is never checked against closed units.
/// Its `admission` column holds the write admission its decision committed with its application events: a receipt
/// answer, the admission it discloses included, is a function of the row alone, and a redaction removes both.
/// Its `decision` column holds what the commitment in the decision's frame binds besides the outcome, and a redaction removes it too.
#[derive(Clone)]
pub(crate) struct ReceiptRow {
    pub(crate) namespace: Option<[u8; 32]>,
    pub(crate) key: rtdb_value::retry_identity::RetryIdentity,
    pub(crate) encoded: Vec<u8>,
    pub(crate) anchor: Place,
    pub(crate) units: BTreeSet<Vec<u8>>,
    pub(crate) admission: Option<rtdb_format::event::EventAdmission>,
    pub(crate) decision: Option<rtdb_typed::submit::decision::Binding>,
}

impl ReceiptRow {
    pub(crate) fn read_key(namespace: Option<[u8; 32]>, key: &rtdb_value::retry_identity::RetryIdentity) -> ReadKey {
        Self::read_key_at(Place::Home, namespace, key)
    }

    pub(crate) fn read_key_at(anchor: Place, namespace: Option<[u8; 32]>, key: &rtdb_value::retry_identity::RetryIdentity) -> ReadKey {
        ReadKey::Receipt { anchor, namespace, key: key.as_bytes().to_vec() }
    }

    pub(crate) fn id(&self) -> EntityId { anchored_receipt_id(self.anchor, self.namespace, self.key.as_bytes()) }

    /// Borrow both binary columns. The reader compares the key against
    /// a canonical request. Only the writer needs to decode an owned key.
    pub(super) fn columns(cells: &StructFields<Value>) -> Result<(Place, Option<[u8; 32]>, &[u8], &[u8])> {
        let invalid = || Anomaly::from_code(crate::errors::RECEIPT_ROW, "A receipt row lacks its namespace, key or body");
        let namespace = match cells.get(RECEIPT_NAMESPACE) {
            Some(Value::FixedSizeBinary(bytes)) => Some(<[u8; 32]>::try_from(bytes.as_slice()).map_err(|_| invalid())?),
            Some(Value::Null) | None => None,
            Some(_) => return Err(invalid()),
        };
        let binary = |column| match cells.get(column) {
            Some(Value::Binary(bytes)) => Ok(bytes.as_slice()),
            _ => Err(invalid()),
        };
        let key = binary(RECEIPT_KEY)?;
        let anchor = receipt_anchor(binary("_id")?, namespace, key).ok_or_else(invalid)?;
        Ok((anchor, namespace, key, binary(RECEIPT_BODY)?))
    }

    /// The row's write admission column: absent or null for a decision that committed none.
    pub(super) fn admission(cells: &StructFields<Value>) -> Result<Option<&[u8]>> {
        match cells.get(RECEIPT_ADMISSION) {
            Some(Value::Binary(bytes)) if writer_step::receipt_admission_present(true, bytes.len()) => Ok(Some(bytes.as_slice())),
            Some(Value::Null) | None => Ok(None),
            Some(_) => Err(Anomaly::from_code(crate::errors::RECEIPT_ROW, "A receipt row's write admission is not one encoded admission")),
        }
    }

    /// The row's decision column: absent or null for a decision that signed no commitment.
    pub(super) fn decision(cells: &StructFields<Value>) -> Result<Option<rtdb_typed::submit::decision::Binding>> {
        let invalid = || Anomaly::from_code(crate::errors::RECEIPT_ROW, "A receipt row's decision binding is not 64 bytes");
        match cells.get(RECEIPT_DECISION) {
            Some(Value::FixedSizeBinary(bytes)) => bytes.as_slice().try_into()
                .map(|bytes| Some(rtdb_typed::submit::decision::Binding::from_bytes(bytes))).map_err(|_| invalid()),
            Some(Value::Null) | None => Ok(None),
            Some(_) => Err(invalid()),
        }
    }

    pub(crate) fn cells(self) -> StructFields<Value> {
        StructFields::from([
            ("_id".into(), self.id().as_value()),
            (RECEIPT_NAMESPACE.into(), self.namespace.map_or(Value::Null, |namespace| Value::FixedSizeBinary(namespace.to_vec()))),
            (RECEIPT_KEY.into(), Value::Binary(self.key.into_bytes())),
            (RECEIPT_BODY.into(), Value::Binary(self.encoded)),
            (RECEIPT_UNITS.into(), Value::list(self.units.into_iter().map(Value::Binary).collect())),
            (RECEIPT_ADMISSION.into(), self.admission.map_or(Value::Null, |admission| Value::Binary(admission.encoded().to_vec()))),
            (RECEIPT_DECISION.into(), self.decision.map_or(Value::Null, |binding| Value::FixedSizeBinary(binding.to_bytes().to_vec()))),
        ])
    }

    /// `rtdb$receipts` was seeded with only `_id`, so every receipt write declares its columns.
    pub(super) fn append(self, cut: Cut, buffer: &mut TransactionBuffer<Snapshot>) -> Result<()> {
        let table = receipts_table();
        let iid = buffer.iids(&table).at(self.anchor, &self.id());
        buffer.append(
            table.clone(),
            StoredEvent {
                admission: None,
                position: None,
                origin: None,
                entity_key: None,
                iid,
                system_from: cut.system_time,
                commit_position: 0,
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(self.cells()),
                recency: None,
            },
        )?;
        buffer.declare_document_types(&table, receipts_columns().iter())
    }
}

pub(crate) use rtdb_fold_persisted::meta::index_key;

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::position::TxId;

    #[test]
    fn row_address_receipts_skip_unaddressed_slots_without_renumbering() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 20);
        let meta = DbHead::genesis([4; 16]);
        let head = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), meta.clone(), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut buffer = TransactionBuffer::new(
            head.snapshot().clone(), TransactionKey { tx_id: TxId(8), system_time: Timestamp(10) }, memory,
        )?;
        let table = TableRef::new("public", "notes");
        let id = EntityId::Binary(rtdb_value::place::row_key(b"place", b"key"));
        buffer.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL)?;
        buffer.delete(table.clone(), &id, Interval::ALL)?;
        let effect = Effect::Delete { table: table.clone(), id, valid: Interval::ALL, units: BTreeSet::new() };
        let (addressed_table, header) = addressed_event(&buffer, &effect)?.unwrap();
        let receipt = rtdb_format::event::writer_change_key(addressed_table, header);
        assert_eq!(header.ordinal(), 1);
        assert_eq!(receipt, rtdb_format::event::writer_change_key(&table, header));
        assert_eq!(&receipt[1..9], &1u64.to_be_bytes());
        assert_eq!(*addressed_table, table);
        Ok(())
    }
}
