//! The resolver's one seam onto the bounded writer (`dev/doc/bounded-writer-cutover.md` §2.5–2.7).
//!
//! A decision reads only a prefetched [`ReadSet`] and the writer's bounded [`DbHead`], and
//! writes only a [`TransactionBuffer`]. Everything here is synchronous and deterministic: a
//! read the set does not hold is recorded as a miss, the decision fails with
//! [`need_reads`], and [`super::TransactState::resolve`] reports the misses as
//! [`super::Resolved::NeedReads`] for the writer to prefetch and re-run.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod db_writer_w50_step;

use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::census;
use std::{cell::RefCell, collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::event::{ChangeEventOrder, DeleteUnits, StoredEvent, StoredOperation, change_event_key};
pub(crate) use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::meta::{CountRange, IndexDefinition};
use rtdb_fold_persisted::history::{GROUP_COUNT_COLUMNS, group_counts_table};
pub use rtdb_fold_persisted::head::HeadState;
use rtdb_storage_encoding::coord::{HOME_OWNER, TimedCut as Cut};
use rtdb_fold_persisted::live::{PutDocument, TransactionBase, TransactionBuffer};
use rtdb_fold_persisted::live::StagedWrite;
use rtdb_catalog::TableCatalog;
use rtdb_fold_core::erasure::{EraseMark, LedgerBoundary, LedgerTarget, LineageErasures};
use rtdb_fold_persisted::persisted::{CarrierRead, Carriers, ReadKey, ReadSet, Shown, ShownRead};
use rtdb_fold_persisted::sections::{KeyedRowAddress, RowAddress as ChangeAddress, RowAddresses, RowSlot, SqlTextWriteProjections, TextEraseCorrections, TextEraseSources, TextWriteProjections, TextWriteUpdates};
use rtdb_storage_encoding::schema::Schema;
use rtdb_schema::model::TableName;
use crate::{claim_step::{EraseSeen, erase_after}, index_derive::DueRoom, record_effect::{Effect, KeptCount, LedgerChange, RowChange}, typed::derive::RowHistories};
use super::keyed_row::{PlacedRow, PlacedWrite, note};
use super::row_shown::{Did, Stored, shown};
use super::row_step::RowStep;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_step;
use rtdb_fold_persisted::persisted::CountRange as CountKey;
use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_DECISION, RECEIPT_KEY, RECEIPT_NAMESPACE, RECEIPT_UNITS, anchored_receipt_id, is_receipts_table, receipt_anchor, receipts_columns_ref, receipts_table_ref};
use rtdb_storage_encoding::index_key::{skip_ordered_component, split_ordered_component_cow};
use {
    rtdb_storage_encoding::{id::{Iid, PLACEMENT_LOCALITY, Place}, coord::Cut as Basis, position::TransactionKey},
    rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_keys::lineage::LineageKeys,
    rtdb_budget::memory::MemoryBudget,
};
use rtdb_schema_vocab::SystemColumn;

/// Whether `error` says the decision read beyond its prefetched read set.
pub(crate) fn needs_reads(error: &Anomaly) -> bool {
    error.code.is(&crate::errors::NEED_READS)
}

pub(crate) fn need_reads() -> Anomaly {
    Anomaly::from_code(crate::errors::NEED_READS, "The decision reads beyond its prefetched read set")
}

pub(crate) fn head_cut(head: &HeadState) -> Cut { head.cut() }

pub(crate) fn tx_key(cut: Cut) -> Result<TransactionKey> {
    rtdb_storage_encoding::position::TransactionKey::from_version(cut.basis.version(), cut.system_time).ok_or_else(oversize_position)
}

pub(crate) fn matches_staged_cut(cut: Cut, receipt: Cut, write: TransactionKey) -> Result<bool> {
    rtdb_tx_contract::identity::matches_cut(cut, receipt, write).ok_or_else(oversize_position)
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
/// A row of a typed table is read over all of valid time. Its definition may let it expire, and then a slice that the write
/// leaves alone decides too. A row of a bound never expires.
pub(crate) fn least_read(table: &TableRef, from: Timestamp) -> Timestamp {
    if !typed_data_table(table) {
        return from;
    }
    let bound = rtdb_bounds::bound::is_bound_table_parts(&table.schema, &table.table);
    if writer_step::reads_all_valid_time(true, bound) { Timestamp::MIN } else { from }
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
    history_read(table, lineage_keys.row_iid(table, id))
}

/// Whether `table` is a typed table, never one of the index tables (`name$index`) that hold its entries.
pub(crate) fn typed_data_table(table: &TableRef) -> bool { rtdb_schema::model::typed_table(&table.schema, &table.table) }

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
    rtdb_storage_encoding::row_key::split_key(key).map(|(place, _)| EntityId::Binary(place))
}

/// The iid that the typed row stored at `key` of `table`, whose placement class is `class`, lies under
/// (SHARD-v2): at the place its key carries where the class places the table by it, and at `Home` otherwise. A key that
/// names no place in a placed table is read at `Home`, where nothing lies: the decision that keys it refuses it.
fn typed_iid(lineage_keys: &LineageKeys, class: &rtdb_storage_encoding::id::PlacementClass, table: &TableRef, key: &[u8]) -> Iid {
    crate::typed::placer::row_iid(lineage_keys, class, table, key)
        .unwrap_or_else(|_| lineage_keys.binary_iid(table, key))
}

/// [`row_read`] of the typed row stored at `key`.
pub(crate) fn typed_row(
    lineage_keys: &LineageKeys, class: &rtdb_storage_encoding::id::PlacementClass, table: &TableRef, key: &[u8], from: Timestamp,
) -> ReadKey {
    row_read(table, typed_iid(lineage_keys, class, table, key), from)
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
        Some(Self::with_cells(event, cells))
    }

    fn with_cells(event: &StoredEvent, cells: Option<StructFields<Value>>) -> Self {
        Self { system_from: event.system_from, position: event_version(event), valid: event.valid_time, cells }
    }

    pub(crate) fn written(&self) -> Option<Basis> {
        match self.cells.as_ref()?.get(SystemColumn::WrittenBasis.name())? {
            Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
            _ => None,
        }
    }

    /// The application cells, without the columns the resolver writes for itself.
    pub(crate) fn into_application_cells(self) -> Option<StructFields<Value>> {
        let mut cells = self.cells?;
        cells.remove(SystemColumn::WrittenBasis.name());
        Some(cells)
    }
}

/// Newest first, stopping at the newest erase: nothing before it survives.
pub(super) fn versions(events: &[StoredEvent]) -> Vec<Version> {
    events.iter().map_while(Version::from_event).collect()
}

/// A claim on a since-read sees the same versions as a masked point read.
/// Only retained puts need their cells, and a retained erase ends the history.
fn masked_versions(masks: &LineageErasures, table: &TableRef, events: &[StoredEvent]) -> Vec<Version> {
    use rtdb_fold_core::erasure::Slot;
    let mut history = Vec::new();
    for event in events {
        let version = match rtdb_fold_persisted::erasure::stored_event_slot(masks, table, event) {
            Some(Slot::Erased) => continue,
            Some(Slot::Tombstone) => Version::with_cells(event, None),
            None => {
                let Some(version) = Version::from_event(event) else { break };
                version
            }
        };
        history.push(version);
    }
    history
}

/// The version visible at valid time `at` in a newest-first history.
pub(crate) fn visible(history: &[Version], at: Timestamp) -> Option<&Version> {
    let read = |version: &Version| Stored {
        did: if version.cells.is_some() { Did::Put { earlier: false } } else { Did::End }, covers: version.valid.contains(at),
    };
    shown(history, read).and_then(|at| history.get(at))
}

/// A decision's reads include every key it asked for that the set lacks.
/// A receipt lookup returns its own missing key. Other reads construct one on a miss.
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
        let from = least_read(table, from);
        if let Some(found) = self.set.try_standing(table, iid, from) {
            return Ok(found);
        }
        Err(self.missing(ReadKey::Believed { table: table.clone(), iid, from }))
    }

    fn history(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.point(table, iid) }

    fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        if let Ok(found) = self.set.retained(table, iid) {
            return Ok(found);
        }
        Err(self.missing(history_read(table, iid)))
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

mod prefetched_reads {
    use super::*;
    use rtdb_columnar::EntityIdRef;

    /// The table and typed identity in the same order as the owned keys of `Reads::placed`.
    trait PlacedKey {
        fn parts(&self) -> (&TableRef, EntityIdRef<'_>);
    }

    impl PlacedKey for (TableRef, EntityId) {
        fn parts(&self) -> (&TableRef, EntityIdRef<'_>) { (&self.0, EntityIdRef::from(&self.1)) }
    }

    impl PlacedKey for (&TableRef, EntityIdRef<'_>) {
        fn parts(&self) -> (&TableRef, EntityIdRef<'_>) { *self }
    }

    impl<'a> std::borrow::Borrow<dyn PlacedKey + 'a> for (TableRef, EntityId) {
        fn borrow(&self) -> &(dyn PlacedKey + 'a) { self }
    }

    impl PartialEq for dyn PlacedKey + '_ {
        fn eq(&self, other: &Self) -> bool { self.parts() == other.parts() }
    }
    impl Eq for dyn PlacedKey + '_ {}
    impl PartialOrd for dyn PlacedKey + '_ {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
    }
    impl Ord for dyn PlacedKey + '_ {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.parts().cmp(&other.parts()) }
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
            self.placed_ref(table, EntityIdRef::from(id))
        }

        fn placed_ref(&self, table: &TableRef, id: EntityIdRef<'_>) -> Option<Iid> {
            let placed = self.placed.borrow();
            if placed.is_empty() { return None; }
            placed.get(&(table, id) as &dyn PlacedKey).map(|row| row.iid)
        }

        /// The iid `id`'s row of placed `table` was deleted at where the decision moved it to another place.
        pub(crate) fn vacated_iid(&self, table: &TableRef, id: &EntityId) -> Option<Iid> {
            let placed = self.placed.borrow();
            if placed.is_empty() { return None; }
            placed.get(&(table.clone(), id.clone())).and_then(|row| row.vacated)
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

        /// As [`Self::entity_iid`] for a borrowed binary identity.
        /// A separate locality column still requires its value from a document.
        pub(in crate::transact) fn binary_iid(&self, table: &TableRef, key: &[u8]) -> Result<Iid> {
            let id = EntityIdRef::Binary(key);
            if let Some(iid) = self.placed_ref(table, id) { return Ok(iid); }
            let class = self.catalog.placement(table);
            if db_writer_w50_step::binary_key_suffices(
                class.is_home(), class.placed_by_id(), class.placed_by_key_place() && typed_data_table(table), class.placed_by_key_place(),
            ) {
                return crate::typed::placer::row_iid(&self.lineage_keys, class, table, key);
            }
            rtdb_fold_persisted::live::row_iid(&self.lineage_keys, table, class, &id.into_owned(), None)
        }

        /// The iid of the entry at `key` of `index`, an index table whose keys start with their row's place. It lies at that place.
        pub(crate) fn entry_iid(&self, index: &TableRef, key: &[u8]) -> Result<Iid> {
            crate::typed::placer::row_iid(&self.lineage_keys, self.catalog.placement(index), index, key)
        }

        pub(super) fn missing(&self, key: ReadKey) -> Anomaly {
            self.misses.borrow_mut().insert(key);
            need_reads()
        }

        fn read_failure(&self, error: Anomaly, key: ReadKey) -> Anomaly {
            let missed = error.code.is(&rtdb_fold_persisted::errors::READ_SET_MISS);
            match writer_step::route_read_failure(missed, key, error) {
                Ok(missing) => self.missing(missing),
                Err(original) => original,
            }
        }

        fn held(&self, key: ReadKey) -> Result<()> {
            if self.set.contains(&key) { Ok(()) } else { Err(self.missing(key)) }
        }

        /// Take this round's missing reads at a decision or staging boundary.
        /// Any nonempty set ends the round.
        pub(in crate::transact) fn misses(&self) -> BTreeSet<ReadKey> { self.misses.take() }

        pub(in crate::transact) fn into_misses(self) -> BTreeSet<ReadKey> { self.misses.into_inner() }

        /// Every event of the row `iid`, newest first ([`history_read`]).
        pub(crate) fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
            if let Some(found) = self.set.try_point(table, iid) {
                return found;
            }
            Err(self.missing(history_read(table, iid)))
        }

        /// The events of the row `iid` that stand at the cut from `from` on, newest first ([`row_read`]).
        pub(crate) fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
            let least = least_read(table, from);
            if let Some(found) = self.set.try_believed(table, iid, least) {
                return found;
            }
            Err(self.missing(ReadKey::Believed { table: table.clone(), iid, from: least }))
        }

        /// The columns that the versions of [`Self::believed`] lack, because no reader decodes their cells. An erase of the row goes on
        /// without them, and nothing may be concluded from a cell that is missing there.
        pub(crate) fn aside(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<BTreeSet<String>> {
            Ok(self.set.aside_of(table, RowHistories::standing(self, table, iid, from)?))
        }

        /// The versions of [`Self::standing`] for a row that is erased, each with the columns that it lacks.
        pub(in crate::transact) fn erased_standing(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<Vec<(Version, BTreeSet<String>)>> {
            let events = RowHistories::standing(self, table, self.entity_iid(table, id)?, from)?;
            Ok(events.iter().map_while(|event| {
                Some((Version::from_event(event)?, self.set.aside_of(table, std::slice::from_ref(event))))
            }).collect())
        }

        /// The events of the row `iid` after the position `since`, and those that stood there, newest first and as they are stored
        /// ([`changes_read`]).
        pub(crate) fn since(&self, table: &TableRef, iid: Iid, since: u64) -> Result<&[StoredEvent]> {
            if let Some(found) = self.set.try_since(table, iid, since) {
                return found;
            }
            Err(self.missing(changes_read(table, iid, since)))
        }

        /// What the versions of a row ever showed in the columns of `read`.
        pub(crate) fn shown(&self, read: &ShownRead) -> Result<&Shown> {
            self.set.shown(read).map_err(|error| self.read_failure(error, ReadKey::Shown(read.clone())))
        }

        /// The versions of a row that carry an erased unit, as many as `read` asks for.
        pub(crate) fn carriers(&self, read: CarrierRead) -> Result<&Carriers> {
            self.set.carriers(&read).map_err(|error| self.read_failure(error, ReadKey::Carriers(read)))
        }

        /// The keys that [`Self::seek`] of the same bounds finds.
        pub(crate) fn keys(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[Vec<u8>]> {
            if let Some(found) = self.set.try_keys(table, lo, hi) {
                return Ok(found);
            }
            Err(self.missing(ReadKey::Keys { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() }))
        }

        pub(crate) fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
            if let Some(found) = self.set.try_range(table, lo, hi) {
                return Ok(found);
            }
            Err(self.missing(ReadKey::Range { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() }))
        }

        /// The entities of `table` with a visible put whose binary key lies in `[lo, hi)`, sought through the key index.
        pub(crate) fn seek(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
            if let Some(found) = self.set.try_seek(table, lo, hi) {
                return Ok(found);
            }
            Err(self.missing(ReadKey::Seek { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() }))
        }

        pub(in crate::transact) fn events(&self, table: &TableRef, id: &EntityId) -> Result<&[StoredEvent]> {
            self.point(table, self.entity_iid(table, id)?)
        }

        /// The events of one entity that stand at the cut from `from` on, newest first.
        pub(in crate::transact) fn standing_events(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<&[StoredEvent]> {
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
            Ok(Some(if standing {
                masked_versions(self.head.snapshot().lineage_erasures(), table, events)
            } else {
                versions(events)
            }))
        }

        /// Whether an erase after `at` took a version of `table`, or of its row `iid` where one is given, whose versions are `events`.
        /// An erase by unit writes no version. The ledger names what it took, or the mask of the head does until the entry is there.
        /// An erase that closed its units and has yet to name its rows, one whose entry is retired, and one whose rows the masks
        /// left in the ledger may have taken any row.
        fn erased_after<'e>(&self, table: &TableRef, iid: Option<Iid>, events: impl IntoIterator<Item = &'e StoredEvent>, at: Cut) -> bool {
            let later = |seen| erase_after(at.basis.position(), at.system_time.0, seen);
            let masks = self.head.snapshot().lineage_erasures();
            let named_after = |issuer, position| later(EraseSeen::Entry(self.head.meta.erase_on_history(issuer, position).map(|at| at.0)));
            let Ok(rows) = masks.named_rows(table, |left| named_after(left.issuer, left.position)) else { return true };
            writer_step::erased_after_metadata_hit(
                self.retired_after(&later), self.closing_after(table, &later), entry_erased_after(rows, iid, &named_after),
            ) || events.into_iter().any(|event| event_erased_after(event, rows, masks.table(table), &later))
        }

        /// Whether an erase whose entry is retired, or whose rows the masks left in the ledger, came `later`.
        fn retired_after(&self, later: &impl Fn(EraseSeen) -> bool) -> bool {
            self.head.erases_named_from(|_| false).is_some_and(|named| later(EraseSeen::Retired(named.0)))
        }

        /// Whether an erase that closed its units and has yet to name its rows came `later`.
        fn closing_after(&self, table: &TableRef, later: &impl Fn(EraseSeen) -> bool) -> bool {
            let masks = self.head.snapshot().lineage_erasures();
            self.head.meta.closings_reaching(masks, table, |closed| later(EraseSeen::Closing(closed))).next().is_some()
        }

        /// [`Self::history`] of a router model without the versions `erasures` hide, each judged by its system time and
        /// event ordinal.
        /// Dropping a hidden version uncovers the one before it, so this answers only whether any model image remains.
        pub(crate) fn unmasked_router_models(&self, id: &EntityId, erasures: &LineageErasures) -> Result<Vec<Version>> {
            let table = &rtdb_index::generation::router_models_table();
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
                if let Some(id) = events.iter().find_map(stored_entity_id) { entities.push((id?, versions(events))); }
            }
            Ok(entities)
        }

        /// Whether an erase of a row of `table` committed after `at`. The versions of a row end at its erase, so a claim over the
        /// table asks this too.
        pub(crate) fn table_erased_after(&self, table: &TableRef, at: Cut) -> Result<bool> {
            Ok(self.erased_after(table, None, self.range(table, &[], &[])?.iter().flat_map(|(_, events)| events), at))
        }

        pub(crate) fn count(&self, key: ReadKey) -> Result<u64> {
            self.set.count(&key).ok_or_else(|| self.missing(key))
        }

        /// The receipt row under `(namespace, key)` at `anchor`, if one was ever recorded: its body, or the occupancy a family
        /// erase left of it once it covered a unit the receipt depends on.
        /// The receipt row at `(anchor, namespace, key)`: its body, and the decision binding it holds beside it.
        pub(crate) fn receipt_at(
            &self, anchor: Place, namespace: Option<[u8; 32]>, key: &rtdb_domain::retry_identity::RetryIdentity,
        ) -> Result<Option<super::super::receipts::Retained<((&[u8], Option<rtdb_submit::submit::decision::Binding>), u64, Timestamp)>>> {
            let fetched = self.set.receipt(anchor, namespace.as_ref(), key.as_bytes());
            let row = super::super::receipts::require(fetched, &mut self.misses.borrow_mut()).ok_or_else(need_reads)?;
            super::super::receipts::from_read(row, |cells| {
                let (place, scope, identity, body) = ReceiptRow::columns(cells)?;
                if !super::super::receipts::same_row(anchor, key.as_bytes(), namespace, place, identity, scope) {
                    return Err(Anomaly::from_code(crate::errors::RECEIPT_ROW, "A stored receipt row belongs to another identity"));
                }
                Ok((body, ReceiptRow::decision(cells)?))
            })
        }

        /// The system time of the last batch at or below `position`, from `rtdb$batches` or the live tail.
        pub(crate) fn batch_time(&self, position: u64) -> Result<Option<Timestamp>> {
            self.set.batch_time(position).map_err(|error| self.read_failure(error, ReadKey::BatchTime { pos: position }))
        }

        /// What the signed sections of `table` say of the index of projection `identity` under `generation`
        /// ([`ReadKey::Coverage`]).
        pub(crate) fn coverage(&self, table: &TableRef, identity: [u8; 32], generation: u64) -> Result<rtdb_fold_persisted::index::SectionCoverage> {
            self.held(ReadKey::Coverage { table: table.clone(), identity, generation })?;
            self.set.coverage(table, &identity, generation)
        }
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
    let ended = EraseMark { time: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal };
    let fault = writer_step::kept_event_fault(
        event.database == cut.basis.database_id() && event.ended_at == cut.basis.position(),
        writer_step::kept_event_target_valid(event.table == *erased.table, event.place == erased.place, event.version.iid == erased.iid.0, erased.versions.contains(&ended)),
        writer_step::kept_event_section_valid(event.projection == count.projection, generation, event.generation),
        event.owner == HOME_OWNER, event.unexpired_at(cut.system_time.0),
    );
    if let Some(fault) = fault { return Err(kept_event_forged(fault_message(fault))); }
    Ok(())
}

/// The id of the entity that `event` puts. Only a put holds one.
fn stored_entity_id(event: &StoredEvent) -> Option<Result<EntityId>> {
    match &event.operation {
        StoredOperation::Put(cells) => cells.get("_id").map(Value::owned_entity_id),
        _ => None,
    }
}

fn fault_message(fault: writer_step::KeptEventFault) -> &'static str {
    use writer_step::KeptEventFault;
    match fault {
        KeptEventFault::Record => "A kept event names another ending record",
        KeptEventFault::Row => "A kept event names another row or version than its erase ends",
        KeptEventFault::Section => "A kept event names another projection section than its count",
        KeptEventFault::Owner => "A kept event names another owner than the row's cell has at its cut",
        KeptEventFault::Expired => "A kept event's expiry evidence shows the row expired at its ending cut",
    }
}

fn named_rows_erased_after<R: std::ops::Deref<Target = [LedgerBoundary]>>(
    rows: &BTreeMap<Iid, R>, iid: Option<Iid>, named_after: &impl Fn([u8; 16], u64) -> bool,
) -> bool {
    let named = |row: &R| row.iter().any(|boundary| named_after(boundary.issuer, boundary.version.0));
    match iid {
        Some(iid) => rows.get(&iid).is_some_and(named),
        None => rows.values().any(named),
    }
}

/// [`named_rows_erased_after`] of a table whose rows the ledger names, if it names any.
fn entry_erased_after<R: std::ops::Deref<Target = [LedgerBoundary]>>(
    rows: Option<&BTreeMap<Iid, R>>, iid: Option<Iid>, named_after: &impl Fn([u8; 16], u64) -> bool,
) -> bool {
    rows.is_some_and(|rows| named_rows_erased_after(rows, iid, named_after))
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

/// The tables whose rows a record at `cut` ends by a drop. A table that the same record defines again is one of them,
/// since a drop sets the generation of every later definition of the name.
fn ended_tables(cut: Cut, metadata: &super::Metadata) -> impl Iterator<Item = &TableRef> {
    metadata.defines().iter()
        .filter(move |(_, definition)| writer_step::table_ended_at_cut(definition.dropped, definition.generation, cut.basis.position()))
        .map(|(table, _)| table)
}

/// The staged write, its successor metadata and the owner sections this staging built.
/// On replay the signed addresses come from the entry and live in the successor head.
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
    pub(crate) settles: &'a rtdb_tx_contract::receipt::Receipt,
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
    Author,
    Replay(Option<&'a RowAddresses>),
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
    base: &HeadState, cut: Cut, census_moment: Timestamp, record: RecordBody<'_>, receipt: ReceiptRow<'_>, floor: Timestamp,
    memory: &Arc<MemoryBudget>, adapter_frame: Option<&crate::adapter::SubmitFrame>, histories: &dyn RowHistories,
) -> Result<Staged> {
    let staged = stage_unsettled(base, cut, census_moment, record, receipt, floor, memory, adapter_frame, histories)?;
    Ok(Staged { meta: settled_pins(staged.meta, record.settles)?, ..staged })
}

/// The metadata after a folded receipt settled the history pins its transaction arms
/// ([`rtdb_fold_persisted::history::DbHead::settle_pins`]). The transaction committed when it took its `then` effects
/// and its adapter submission, if any, applied.
/// Refuses a commit whose request the pins settled as refused: such a log contradicts itself, and nothing is folded from it.
fn settled_pins(meta: Arc<DbHead>, receipt: &rtdb_tx_contract::receipt::Receipt) -> Result<Arc<DbHead>> {
    let committed = writer_step::pins_settled_as_committed(
        matches!(receipt.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then),
        receipt.adapter.as_ref().is_none_or(rtdb_submit::submit::Evidence::applied),
    );
    DbHead::settle_pins_arc(meta, receipt.key.as_bytes(), committed)
}

#[allow(clippy::too_many_arguments)]
fn stage_unsettled(
    base: &HeadState, cut: Cut, census_moment: Timestamp, record: RecordBody<'_>, receipt: ReceiptRow<'_>, floor: Timestamp,
    memory: &Arc<MemoryBudget>, adapter_frame: Option<&crate::adapter::SubmitFrame>, histories: &dyn RowHistories,
) -> Result<Staged> {
    let catalog = base.snapshot().table_catalog();
    let addressed = record.metadata.addressed_table();
    let renewed = renewed_tables(&base.meta, record.metadata);
    let receipt = receipt.prepare(base.snapshot().lineage_keys())?;
    let stage = |catalog: &TableCatalog| stage_over(
        base, catalog, cut, census_moment, record, &receipt, floor, memory, adapter_frame, histories, DueRoom::beside(record.effects),
    );
    let known = addressed.is_none_or(|table| catalog.entry(table).is_some());
    if writer_step::stage_single_pass(renewed.is_empty(), known) { return stage(catalog); }
    let estimate = estimated_catalog(catalog, &renewed, record, addressed)?;
    let staged = stage(&estimate)?;
    let written = staged.write.register_tables(catalog)?;
    if same_oid(&estimate, &written, addressed) { return Ok(staged); }
    let restaged = stage(&written)?;
    require_stable(same_oid(&restaged.write.register_tables(catalog)?, &written, addressed))?;
    Ok(restaged)
}

fn same_oid(left: &TableCatalog, right: &TableCatalog, addressed: Option<&TableRef>) -> bool {
    writer_step::oid_stable(addressed.map(|table| {
        (left.entry(table).map(|entry| entry.oid), right.entry(table).map(|entry| entry.oid))
    }))
}

/// The catalog that a record is first staged over, with an entry for each table that it can register.
fn estimated_catalog(
    catalog: &TableCatalog, renewed: &BTreeSet<TableRef>, record: RecordBody<'_>, addressed: Option<&TableRef>,
) -> Result<TableCatalog> {
    let defined = record.metadata.defines().iter().map(|(table, _)| table);
    catalog.with_renewed_oids(renewed)?
        .with_entries_for(defined.chain(record.effects.iter().filter_map(Effect::written_table)).chain(addressed).cloned())
}

fn require_stable(same_oids: bool) -> Result<()> {
    if same_oids { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::UNSTABLE_OIDS, "Restaging a record changed the tables its write registers"))
}

/// `head` moved to `cut` by a record. A `sweep` leaves the version that the database is decided through.
pub(crate) fn advanced(head: &DbHead, cut: Cut, census_moment: Timestamp, sweep: bool) -> Result<DbHead> {
    match writer_step::advance_mode(sweep) {
        writer_step::AdvanceMode::Sweep => head.advance_sweep_at(cut, census_moment),
        writer_step::AdvanceMode::Normal => head.advance_at(cut, census_moment),
    }
}

type MaskedRows<'a> = Vec<(&'a TableRef, Iid, &'a [EraseMark])>;
type IndexRows<'a> = Vec<(&'a TableRef, &'a [(Iid, Vec<(Interval, u64)>)])>;

#[derive(Default)]
struct RowChanges<'a> {
    row_slots: Vec<RowSlot>,
    keyed_rows: Vec<KeyedRowAddress>,
    reindexed: IndexRows<'a>,
    masked: MaskedRows<'a>,
    counts_declared: bool,
    labels: Vec<&'a [u8]>,
    ended: BTreeSet<Vec<u8>>,
}

struct StagedIndexes {
    index: rtdb_index::section::IndexDelta,
    automatic_expiries: BTreeMap<rtdb_fold_persisted::expiry_entries::ExpiryDeadline, bool>,
    retiring: TextEraseSources,
    authors_local_writes: bool,
}

#[allow(clippy::too_many_arguments)]
fn stage_over(
    base: &HeadState, catalog: &TableCatalog, cut: Cut, census_moment: Timestamp, record: RecordBody<'_>, receipt: &PreparedReceipt,
    floor: Timestamp, memory: &Arc<MemoryBudget>, adapter_frame: Option<&crate::adapter::SubmitFrame>, histories: &dyn RowHistories,
    mut due: DueRoom,
) -> Result<Staged> {
    let RecordBody { metadata, effects, text_erase, text_writes, row_addresses: address_source, ended_labels: ended_source, .. } = record;
    let keys = base.snapshot().lineage_keys();
    let addresses = rtdb_fold_persisted::history::Addresses::new(catalog, keys);
    let mut buffer = TransactionBuffer::new_borrowed(base.snapshot().clone(), tx_key(cut)?, Arc::clone(memory))?;
    let before = &**base.meta;
    let address_admitted = address_enabled(before, address_source);
    declare_tables(metadata, &mut buffer)?;
    let (mut meta, lost) = fold_metadata(record, before, cut, census_moment, floor, &addresses)?;
    let mut sections = metadata.sections(floor, &addresses)?;
    let mut changes = RowChanges::start(base, record, lost.labels);
    meta = changes.stage_effects(base, record, cut, floor, memory, histories, address_admitted, &mut buffer, meta)?;
    super::system_tables::write_declarations(metadata.defines(), before, cut, &mut buffer)?;
    let rows = RowStep::at(buffer.staged_events());
    receipt.append(&mut buffer)?;
    rows.after(true, buffer.staged_events(), table_end(&buffer, receipts_table_ref())).ok_or_else(crate::errors::invalid_record)?;
    let renewed = renewed_tables(before, metadata);
    let RowChanges { row_slots, keyed_rows, reindexed, masked, mut labels, ended, .. } = changes;
    labels.sort_unstable();
    labels.dedup();
    let ended = named_labels(keys, ended_source, ended);
    let labels = labels.iter().map(|label| rtdb_fold_persisted::persisted::batch_label(keys, label)).chain(ended.iter().cloned()).collect();
    let write = buffer.stage()?.with_labels(labels);
    require_layout(base, address_source, &write, memory)?;
    fold_census(&mut meta, keys, cut, metadata, &renewed, reindexed, &write, &masked)?;
    let write = write.with_renewed_tables(renewed);
    let StagedIndexes { index, automatic_expiries, retiring, authors_local_writes } =
        stage_indexes(base, record, cut, histories, &write, &mut meta, &masked, &mut due, &mut sections)?;
    if restage_counts(&due, &sections, &write)? {
        return stage_over(base, catalog, cut, census_moment, record, receipt, floor, memory, adapter_frame, histories, DueRoom::none());
    }
    require_counts(text_writes, authors_local_writes, metadata, &write, histories, base, &meta, &sections)?;
    record_addresses(keys, effects, cut, address_admitted, address_source, row_slots, keyed_rows, &mut sections, &mut meta)?;
    meta = correct_text(base, cut, meta, text_erase, retiring, &write, effects, histories, &mut sections)?;
    let write = write.with_index(index);
    Ok(Staged { write: Arc::new(write.with_automatic_expiries(automatic_expiries).with_erased_series(lost.places)), meta: Arc::new(meta), sections, ended_labels: ended })
}

/// The record and the batch's row outlive an erase of the labelled rows, so both name a label by its digest. A record that
/// was carried here names its ended labels so already.
fn named_labels(keys: &LineageKeys, source: RecordEndedLabels<'_>, ended: BTreeSet<Vec<u8>>) -> BTreeSet<Vec<u8>> {
    match source {
        RecordEndedLabels::Author => ended.iter().map(|label| rtdb_fold_persisted::persisted::batch_label(keys, label)).collect(),
        RecordEndedLabels::Carried(_) => ended,
    }
}

/// Only an author refuses: a replay installs what the log acknowledged.
fn require_layout(base: &HeadState, source: RecordRowAddresses<'_>, write: &StagedWrite, memory: &Arc<MemoryBudget>) -> Result<()> {
    match source {
        RecordRowAddresses::Author => base.snapshot().require_page_layout(write, memory),
        RecordRowAddresses::Replay(_) => Ok(()),
    }
}

fn address_enabled(before: &DbHead, address_source: RecordRowAddresses<'_>) -> bool {
    writer_step::address_authoring_enabled(
        matches!(address_source, RecordRowAddresses::Author),
        before.admitted_schemas().schemas().any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID),
    )
}

fn declare_tables<P: PutDocument>(metadata: &super::Metadata, buffer: &mut TransactionBuffer<Snapshot, P>) -> Result<()> {
    // The record's metadata folds ahead of its rows (Pass B §3.4): a definition takes effect at the transaction's start.
    for (table, definition) in metadata.defines() {
        let columns = definition.schema.columns().into_iter().collect::<Vec<_>>();
        buffer.declare_table(table.clone(), columns.iter().map(|(name, _)| name.clone()))?;
        // Scoped SQL binds to declared columns, independent of the rows it can see.
        buffer.record_sql_declaration(table, &columns)?;
    }
    Ok(())
}

fn fold_metadata(
    record: RecordBody<'_>, before: &DbHead, cut: Cut, census_moment: Timestamp, floor: Timestamp,
    addresses: &rtdb_fold_persisted::history::Addresses<'_>,
) -> Result<(DbHead, rtdb_fold_persisted::persisted::timeseries_store::LostSamples)> {
    let RecordBody { metadata, effects, sweep, row_addresses: address_source, .. } = record;
    let folded = metadata.fold(&advanced(before, cut, census_moment, sweep)?, floor, addresses)?;
    let (folded, lost) = close_series(folded, cut, effects)?;
    let mut meta = folded.with_version_change(crate::record_effect::version_change(metadata.defines(), effects, metadata.instant_edits()));
    if let Some(edit) = metadata.staging() {
        meta = meta.fold_control(&rtdb_storage_encoding::schema::Framed::encode(edit)?, cut.basis.position())?;
    }
    require_series_room(&meta, metadata, address_source)?;
    Ok((meta, lost))
}

/// Only a decision refuses. The replay of a record that an earlier build decided folds it whatever it holds.
fn require_series_room(meta: &DbHead, metadata: &super::Metadata, source: RecordRowAddresses<'_>) -> Result<()> {
    match source {
        RecordRowAddresses::Author => meta.instant_series().require_room(metadata.instant_edits(), meta.limits().instant_series_bytes),
        RecordRowAddresses::Replay(_) => Ok(()),
    }
}

/// A replacement retracts its predecessor before an exact closure can remove the replacement.
/// Family resolutions carry only digests, so a wrapping floor cannot stand in for these effects.
fn close_series(
    folded: DbHead, cut: Cut, effects: &[Effect],
) -> Result<(DbHead, rtdb_fold_persisted::persisted::timeseries_store::LostSamples)> {
    let closed = crate::record_effect::closed_by(effects);
    if closed.is_empty() { return Ok((folded, Default::default())); }
    let (series, lost) = folded.instant_series().close_at(cut.basis.version(), &closed.into_iter().collect())?;
    Ok((folded.with_instant_series(series), lost))
}

impl<'a> RowChanges<'a> {
    fn start(base: &HeadState, record: RecordBody<'a>, lost: BTreeSet<Vec<u8>>) -> Self {
        let RecordBody { metadata, effects, ended_labels: ended_source, .. } = record;
        let labels = metadata.instant_edits().iter().map(|edit| edit.label.as_slice()).collect();
        let ended = match ended_source {
            RecordEndedLabels::Author => authored_labels(base, metadata, effects, lost),
            RecordEndedLabels::Carried(labels) => labels.clone(),
        };
        Self { labels, ended, ..Self::default() }
    }

    fn stage_effects(
        &mut self, base: &HeadState, record: RecordBody<'a>, cut: Cut, floor: Timestamp, memory: &Arc<MemoryBudget>,
        histories: &dyn RowHistories, address_admitted: bool, buffer: &mut TransactionBuffer<Snapshot, std::borrow::Cow<'a, StructFields<Value>>>, mut meta: DbHead,
    ) -> Result<DbHead> {
        let RecordBody { effects, ended_labels: ended_source, erase_by, .. } = record;
        let mut rows = RowStep::at(buffer.staged_events());
        let mut last_table: Option<(&TableRef, bool)> = None;
        for effect in effects {
            let is_typed = match effect.written_table() {
                None => false,
                Some(table) => match last_table {
                    Some((prev, cached)) if prev == table => cached,
                    _ => {
                        let typed = typed_data_table(table);
                        last_table = Some((table, typed));
                        typed
                    }
                },
            };
            require_stageable_typed(effect, is_typed)?;
            let typed_key = typed_put_key_flag(effect, is_typed)?;
            self.note_ledger(buffer, effect)?;
            meta = self.stage_effect(base, cut, floor, memory, buffer, meta, effect, typed_key, erase_by)?;
            rows = rows.after(effect.stages_row(), buffer.staged_events(), effect_table_end(buffer, effect))
                .ok_or_else(crate::errors::invalid_record)?;
            self.note_ended(base, &meta, histories, ended_source, buffer, effect)?;
            self.address(base, address_admitted, buffer, effect, is_typed)?;
        }
        Ok(meta)
    }

    /// Only an author derives the labels that the staged effect ended. A carried record states them.
    fn note_ended<P: PutDocument>(
        &mut self, base: &HeadState, meta: &DbHead, histories: &dyn RowHistories, source: RecordEndedLabels<'_>,
        buffer: &TransactionBuffer<Snapshot, P>, effect: &Effect,
    ) -> Result<()> {
        if matches!(source, RecordEndedLabels::Carried(_)) { return Ok(()); }
        let Some((table, iid, taken)) = taken_rows(buffer, effect)? else { return Ok(()); };
        super::ended_labels::ended_labels(base, meta, histories, table, iid, taken, &mut self.ended)?;
        Ok(())
    }

    fn note_ledger<P: PutDocument>(&mut self, buffer: &mut TransactionBuffer<Snapshot, P>, effect: &'a Effect) -> Result<()> {
        match effect.ledger_change() {
            LedgerChange::Places { table, placement } => {
                buffer.declare_table(table.clone(), std::iter::empty::<String>())?;
                buffer.declare_placement(table.clone(), placement.clone())?;
            }
            LedgerChange::Versions { table, iid, versions } => self.masked.push((table, iid, versions)),
            // The record's closures are folded ahead of its rows.
            LedgerChange::Closes(_) | LedgerChange::Keeps => {}
        }
        Ok(())
    }

    fn stage_effect(
        &mut self, base: &HeadState, cut: Cut, floor: Timestamp, _memory: &Arc<MemoryBudget>, buffer: &mut TransactionBuffer<Snapshot, std::borrow::Cow<'a, StructFields<Value>>>,
        meta: DbHead, effect: &'a Effect, typed_key: Option<&Vec<u8>>, erase_by: Option<Timestamp>,
    ) -> Result<DbHead> {
        let erase_by = || erase_by.ok_or_else(crate::errors::invalid_record);
        match effect {
            Effect::Put { table, valid, cells } => self.put(meta, buffer, table, cells, valid, typed_key, erase_by),
            Effect::CountGroup { .. } | Effect::Place { .. } | Effect::CensusIndex { .. } => self.note_index(buffer, effect).map(|()| meta),
            Effect::Delete { .. } | Effect::DeletePlaced { .. } | Effect::Erase { .. } | Effect::EraseIid { .. }
            | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } => stage_removal(buffer, meta, effect, erase_by),
            Effect::EraseVersions { .. } | Effect::FoldExpired { .. } => settle_ended(base, meta, cut, floor, effect, erase_by),
        }
    }

    /// Stages an effect that changes no metadata of the head.
    fn note_index<P: PutDocument>(&mut self, buffer: &mut TransactionBuffer<Snapshot, P>, effect: &'a Effect) -> Result<()> {
        match effect {
            Effect::CountGroup { group, count } => self.count_group(buffer, group, count)?,
            Effect::CensusIndex { table, rows } => self.reindexed.push((table, rows)),
            _ => {}
        }
        Ok(())
    }

    fn put(
        &mut self, mut meta: DbHead, buffer: &mut TransactionBuffer<Snapshot, std::borrow::Cow<'a, StructFields<Value>>>, table: &TableRef,
        cells: &'a StructFields<Value>, valid: &Interval, typed_key: Option<&Vec<u8>>, erase_by: impl Fn() -> Result<Timestamp>,
    ) -> Result<DbHead> {
        if crate::erased_units::is_marker_table(table) { meta = meta.record_erase(erase_by()?)?; }
        if let Some(label) = meta.visibility(table).and_then(|visibility| visibility.label(cells)) { self.labels.push(label); }
        // The id says how the row is stored, whoever decided the record. No untyped write has a byte id
        // ([`super::decide::author::ClearedArm`]).
        if writer_step::stores_byte_key(typed_key.is_some(), matches!(cells.get("_id"), Some(Value::Binary(_)))) {
            buffer.put_byte_key_borrowed(table, cells, *valid)?;
        } else {
            buffer.put_borrowed(table, cells, *valid)?;
        }
        Ok(meta)
    }

    fn count_group<P: PutDocument>(
        &mut self, buffer: &mut TransactionBuffer<Snapshot, P>, group: &rtdb_fold_persisted::history::CountedGroup,
        count: &rtdb_fold_persisted::history::GroupCount,
    ) -> Result<()> {
        let table = group_counts_table();
        if !std::mem::replace(&mut self.counts_declared, true) { buffer.declare_table(table.clone(), GROUP_COUNT_COLUMNS.map(str::to_owned))?; }
        if count.is_empty() { buffer.delete(table, &group.id(), Interval::ALL)?; } else { buffer.put_byte_key(table, count.cells(group), Interval::ALL)?; }
        Ok(())
    }

    fn address<P: PutDocument>(&mut self, base: &HeadState, address_admitted: bool, buffer: &TransactionBuffer<Snapshot, P>, effect: &Effect, is_typed: bool) -> Result<()> {
        if !address_admitted { return Ok(()); }
        let owes = owes_an_address_typed(effect, is_typed);
        let Some((table, header)) = addressed_event(buffer, effect)? else { return refuse_unsigned(owes); };
        let receipt = rtdb_format::event::writer_change_key(table, header);
        let signed = self.keyed_rows.len();
        self.keyed_rows.extend(signed_slice_typed(base.snapshot().lineage_keys(), table, effect, header.iid, receipt, is_typed)?);
        refuse_unsigned(db_writer_w50_step::missing_signature(owes, signed, self.keyed_rows.len()))?;
        self.row_slots.push(RowSlot { table: table.clone(), writer_receipt: receipt });
        Ok(())
    }
}

/// The labels that an author's record ends before any row of it is staged.
fn authored_labels(base: &HeadState, metadata: &super::Metadata, effects: &[Effect], mut ended: BTreeSet<Vec<u8>>) -> BTreeSet<Vec<u8>> {
    if super::ended_labels::ends_unknown_labels(base, metadata, effects) { ended.insert(super::ended_labels::unknown_label()); }
    ended
}

/// A record writes one row of the receipts, its own, which is appended after its effects. A keyed change read finds a typed row
/// by its signed address, and the erase of a whole row signs none: a typed row is erased by its versions
/// ([`keyed_exact_erase_addresses`]).
fn require_stageable_typed(effect: &Effect, is_typed: bool) -> Result<()> {
    let erases_whole = effect.row_change().is_some_and(|change| change.is_unsigned(is_typed));
    if effect.written_table().is_some_and(is_receipts_table) || erases_whole { return Err(crate::errors::invalid_record()); }
    Ok(())
}

fn typed_put_key_flag(effect: &Effect, is_typed: bool) -> Result<Option<&Vec<u8>>> {
    match effect {
        Effect::Put { cells, .. } if is_typed => match cells.get("_id") {
            Some(Value::Binary(key)) => Ok(Some(key)),
            _ => Err(crate::errors::invalid_record()),
        },
        _ => Ok(None),
    }
}

fn owes_an_address_typed(effect: &Effect, is_typed: bool) -> bool {
    effect.row_change().zip(effect.changed_row()).is_some_and(|(change, (_, key))|
        change.owes_an_address(is_typed, skip_ordered_component(key).is_some()))
}

/// The address of the keyed row whose event `effect` staged, where it stages one.
fn signed_slice_typed(keys: &LineageKeys, table: &TableRef, effect: &Effect, iid: Iid, receipt: [u8; 32], is_typed: bool) -> Result<Option<KeyedRowAddress>> {
    if !is_typed { return Ok(None); }
    let Some((_, key)) = keyed_slice(effect) else { return Ok(None); };
    let Some((place, _)) = split_ordered_component_cow(key) else { return Ok(None); };
    let row_hash = keys.row_coordinate(table, key);
    Ok(Some(KeyedRowAddress {
        writer_receipt: receipt, iid, place_digest: keys.change_place(table, &place), row_hash,
    }))
}

fn refuse_unsigned(missing: bool) -> Result<()> {
    if missing { Err(crate::errors::invalid_record()) } else { Ok(()) }
}

fn stage_removal<P: PutDocument>(
    buffer: &mut TransactionBuffer<Snapshot, P>, meta: DbHead, effect: &Effect, erase_by: impl Fn() -> Result<Timestamp>,
) -> Result<DbHead> {
    if matches!(effect, Effect::Delete { .. } | Effect::DeletePlaced { .. }) {
        stage_delete(buffer, effect)?;
        return Ok(meta);
    }
    stage_erase(buffer, effect)?;
    meta.record_erase(erase_by()?)
}

fn stage_delete<P: PutDocument>(buffer: &mut TransactionBuffer<Snapshot, P>, effect: &Effect) -> Result<()> {
    let (table, units) = match effect {
        Effect::Delete { table, id, valid, units } => {
            buffer.delete(table.clone(), id, *valid)?;
            (table, units)
        }
        Effect::DeletePlaced { table, id, iid, valid, units } => {
            buffer.delete_placed(table, id, key_place(table, id).as_ref(), *iid, *valid)?;
            (table, units)
        }
        _ => return Err(crate::errors::invalid_record()),
    };
    buffer.record_last_delete_units(table, DeleteUnits::of(units.iter().map(Vec::as_slice))?)?;
    Ok(())
}

/// Stages the event of an erase. A family erase and rows still owed stage none.
fn stage_erase<P: PutDocument>(buffer: &mut TransactionBuffer<Snapshot, P>, effect: &Effect) -> Result<()> {
    match effect {
        Effect::Erase { table, id } => buffer.erase(table.clone(), id)?,
        Effect::EraseIid { table, id, iid } => buffer.erase_placed(table, id, key_place(table, id).as_ref(), *iid)?,
        Effect::FamilyErase { .. } | Effect::RowsOwed { .. } => {}
        _ => return Err(crate::errors::invalid_record()),
    }
    Ok(())
}

/// Settles what an erase of exact versions or an expiry fold ended.
fn settle_ended(
    base: &HeadState, meta: DbHead, cut: Cut, floor: Timestamp, effect: &Effect, erase_by: impl Fn() -> Result<Timestamp>,
) -> Result<DbHead> {
    match effect {
        Effect::EraseVersions { table, id, iid, versions, ends_visible, kept_counts } =>
            settle_exact(base, meta.record_erase(erase_by()?)?, cut, floor, table, id, iid, versions, ends_visible, kept_counts),
        Effect::FoldExpired { table, place, projection, events } =>
            settle_expiries(base, meta, cut, floor, table, place, projection, events),
        _ => Err(crate::errors::invalid_record()),
    }
}

fn settle_exact(
    base: &HeadState, meta: DbHead, cut: Cut, floor: Timestamp, table: &TableRef, id: &EntityId, iid: &Iid,
    versions: &[EraseMark], ends_visible: &bool, kept_counts: &BTreeSet<KeptCount>,
) -> Result<DbHead> {
    if kept_counts.is_empty() { return Ok(meta); }
    let EntityId::Binary(key) = id else { return Err(crate::errors::invalid_record()); };
    let (place, _) = rtdb_storage_encoding::row_key::split_key(key).ok_or_else(crate::errors::invalid_record)?;
    if !ends_visible { return Err(crate::errors::invalid_record()); }
    if counts_only(kept_counts) { return settle_counts(meta, table, &place, kept_counts, floor); }
    settle_events(base, meta, cut, floor, ErasedRow { table, place: &place, iid: *iid, versions }, kept_counts)
}

/// Legacy count-only records have no event evidence.
fn counts_only(kept_counts: &BTreeSet<KeptCount>) -> bool {
    kept_counts.iter().all(|count| count.event.is_none() && count.group.is_none())
}

/// Keeps one row for each projection that the counts name.
fn settle_counts(
    mut meta: DbHead, table: &TableRef, place: &[u8], kept_counts: &BTreeSet<KeptCount>, floor: Timestamp,
) -> Result<DbHead> {
    for projection in kept_counts.iter().map(|count| count.projection).collect::<BTreeSet<_>>() {
        meta = meta.keep_total_count(table, place, projection, 1, floor)?;
    }
    Ok(meta)
}

fn settle_events(
    base: &HeadState, mut meta: DbHead, cut: Cut, floor: Timestamp, erased: ErasedRow<'_>, kept_counts: &BTreeSet<KeptCount>,
) -> Result<DbHead> {
    for count in kept_counts {
        let event = count.event.as_ref().ok_or_else(|| kept_event_forged("A kept count carries no event beside one that does"))?;
        authenticate_kept_event(base, &meta, cut, &erased, count, event)?;
        meta = match &count.group {
            Some(group) => meta.settle_erased_contribution(event, &group.contribution(event.projection, false), floor)?,
            None => meta.settle_kept_event(event, floor)?,
        };
    }
    Ok(meta)
}

fn settle_expiries(
    base: &HeadState, mut meta: DbHead, cut: Cut, floor: Timestamp, table: &TableName, place: &Vec<u8>, projection: &[u8; 32],
    events: &BTreeSet<rtdb_submit::submit::ExpiredEvent>,
) -> Result<DbHead> {
    let table = table.table_ref();
    let generation = meta.table(&table).ok_or_else(crate::errors::invalid_record)?.generation;
    let class = base.snapshot().placement(&table);
    let identified = |event: &rtdb_submit::submit::ExpiredEvent| rtdb_index::kept_total::KeptEvent {
        database: cut.basis.database_id(), ended_at: cut.basis.position(), owner: HOME_OWNER,
        table: table.clone(), generation, projection: *projection, place: place.clone(),
        version: event.version, deadline: Some(event.deadline),
    };
    for event in events {
        require_expiry_group(projection, event)?;
        let iid = crate::typed::placer::row_iid(base.snapshot().lineage_keys(), class, &table, &event.key)?;
        let identity = identified(event);
        validate_expiry(iid, &identity, event, cut, place)?;
        meta = match &event.group {
            Some(group) => meta.settle_expiry_contribution(&identity, &group.contribution(*projection, true), cut.system_time, floor)?,
            None => meta.settle_kept_event(&identity, floor)?,
        };
    }
    Ok(meta)
}

fn require_expiry_group(projection: &[u8; 32], event: &rtdb_submit::submit::ExpiredEvent) -> Result<()> {
    if !writer_step::expiry_fold_group_valid(rtdb_index::projection::Projection::is_expiry_folded_count(projection), event.group.is_some()) {
        return Err(kept_event_forged("An expiry fold does not carry its projection's contribution"));
    }
    Ok(())
}

fn validate_expiry(
    iid: Iid, identity: &rtdb_index::kept_total::KeptEvent, event: &rtdb_submit::submit::ExpiredEvent, cut: Cut, place: &Vec<u8>,
) -> Result<()> {
    if iid.0 != event.version.iid || identity.ending(cut.system_time.0) != rtdb_index::kept_total::Ending::Expiry
        || !rtdb_storage_encoding::row_key::split_key(&event.key).is_some_and(|(name, _)| &name == place)
    {
        return Err(kept_event_forged("An expiry fold names a different place, row, or expiry than its ending permits"));
    }
    Ok(())
}

fn fold_census(
    meta: &mut DbHead, keys: &LineageKeys, cut: Cut, metadata: &super::Metadata, renewed: &BTreeSet<TableRef>,
    reindexed: IndexRows<'_>, write: &StagedWrite, masked: &MaskedRows<'_>,
) -> Result<()> {
    for table in renewed.iter().chain(ended_tables(cut, metadata)) {
        meta.census_fold_mut().drop_table(census::table_id(keys, table))?;
    }
    census_reindexed(meta, keys, cut, reindexed)?;
    census_tables(meta, keys, cut, write)?;
    census_masked(meta, keys, masked)
}

fn census_reindexed(meta: &mut DbHead, keys: &LineageKeys, cut: Cut, reindexed: IndexRows<'_>) -> Result<()> {
    for (table, rows) in reindexed {
        if !writer_step::census_table_applies(census::includes(table), is_dropped(meta, table)) { continue; }
        let table_id = census::table_id(keys, table);
        let census = meta.census_fold_mut();
        for (iid, segments) in rows { census.update_index_bytes((table_id, *iid), cut.system_time, segments)?; }
    }
    Ok(())
}

fn census_masked(meta: &mut DbHead, keys: &LineageKeys, masked: &MaskedRows<'_>) -> Result<()> {
    for &(table, iid, versions) in masked {
        if census::includes(table) { meta.census_fold_mut().erase_versions(census::table_id(keys, table), iid, versions)?; }
    }
    Ok(())
}

fn is_dropped(meta: &DbHead, table: &TableRef) -> bool { meta.table(table).is_some_and(|definition| definition.dropped) }

fn census_tables(meta: &mut DbHead, keys: &LineageKeys, cut: Cut, write: &StagedWrite) -> Result<()> {
    for (table, written) in write.tables().iter().filter(|(table, _)| census::includes(table)) {
        let table_id = census::table_id(keys, table);
        if is_dropped(meta, table) {
            meta.census_fold_mut().drop_table(table_id)?;
        } else if let Some(batch) = written.batch() {
            census_batch(meta, table, table_id, cut, batch)?;
        }
    }
    Ok(())
}

fn census_batch(meta: &mut DbHead, table: &TableRef, table_id: Iid, cut: Cut, batch: &rtdb_fold_persisted::live::IndexBatch) -> Result<()> {
    let (definition, census) = meta.table_and_census_mut(table);
    for row in 0..batch.len() { census.apply_index_batch_row(table, definition, table_id, cut.system_time, batch, row)?; }
    Ok(())
}

fn stage_indexes(
    base: &HeadState, record: RecordBody<'_>, cut: Cut, histories: &dyn RowHistories, write: &StagedWrite, meta: &mut DbHead,
    masked: &MaskedRows<'_>, due: &mut DueRoom, sections: &mut super::MetadataSections,
) -> Result<StagedIndexes> {
    let RecordBody { effects, text_writes, text_erase, .. } = record;
    let before = &**base.meta;
    let mut authored = TextWriteProjections::new();
    let mut sql = SqlTextWriteProjections::new();
    let mut retiring = TextEraseSources::new();
    let authors_local_writes = authors_text(before);
    let publication = plan_publication(base, write, effects, text_writes, authors_local_writes, &mut authored, &mut sql, &mut retiring, due)?;
    // The owner's own append stages the changes of its expiry deadlines under that append's reservation (SHARD-v2 R69), so only
    // the author derives them. No record carries them, and a replay does not prefetch the rows that lose versions.
    let mut automatic_expiries = BTreeMap::new();
    let expiries = matches!(text_writes, RecordTextWrites::Author)
        .then(|| crate::typed::derive::ExpiryChanges::beside(&mut automatic_expiries, masked));
    let index = crate::index_settlement::settle_write(write, cut.basis.position(), histories, base, meta, text_erase, publication, expiries)?;
    sections.text_writes = recorded_text(text_writes, cut, authored, sql)?;
    Ok(StagedIndexes { index, automatic_expiries, retiring, authors_local_writes })
}

fn authors_text(before: &DbHead) -> bool {
    before.admitted_schemas().schemas()
        .any(|(family, id)| family == TextWriteUpdates::NAME && id == TextWriteUpdates::ID)
}

fn plan_publication<'a>(
    base: &HeadState, write: &StagedWrite, effects: &[Effect], text_writes: RecordTextWrites<'a>, authors_local_writes: bool,
    authored: &'a mut TextWriteProjections, sql: &'a mut SqlTextWriteProjections, retiring: &'a mut TextEraseSources, due: &'a mut DueRoom,
) -> Result<crate::typed::derive::TextPublication<'a>> {
    use crate::typed::derive::TextPublication;
    Ok(match text_writes {
        RecordTextWrites::Author if authors_local_writes => {
            plan_erases(base, write, effects, retiring)?;
            TextPublication::Author { writes: authored, sql, erases: retiring, due }
        }
        RecordTextWrites::Carried(Some(updates)) => TextPublication::Replay(updates),
        RecordTextWrites::Author | RecordTextWrites::Carried(None) => TextPublication::Derived,
    })
}

fn plan_erases(base: &HeadState, write: &StagedWrite, effects: &[Effect], retiring: &mut TextEraseSources) -> Result<()> {
    if writer_step::author_text_erases_planned(admits_text_erase(&base.meta), effects.iter().any(Effect::is_erase)) {
        *retiring = crate::text_erase::plan(base, write, effects)?;
    }
    Ok(())
}

fn recorded_text(
    text_writes: RecordTextWrites<'_>, cut: Cut, authored: TextWriteProjections, sql: SqlTextWriteProjections,
) -> Result<Option<TextWriteUpdates>> {
    Ok(match text_writes {
        RecordTextWrites::Carried(updates) => updates.cloned(),
        RecordTextWrites::Author if !authored.is_empty() || !sql.is_empty() => Some(TextWriteUpdates::new(cut, authored, sql)?),
        RecordTextWrites::Author => None,
    })
}

fn restage_counts(due: &DueRoom, sections: &super::MetadataSections, write: &StagedWrite) -> Result<bool> {
    if due.counted() && let Some(updates) = &sections.text_writes
        && writer_step::text_writes_restage_needed(true, true, crate::index_settlement::leaves_room(write, updates)?)
    {
        return Ok(true);
    }
    Ok(false)
}

fn require_counts(
    text_writes: RecordTextWrites<'_>, authors_local_writes: bool, metadata: &super::Metadata, write: &StagedWrite,
    histories: &dyn RowHistories, base: &HeadState, meta: &DbHead, sections: &super::MetadataSections,
) -> Result<()> {
    // The definition is judged first. The other refusal tells the caller to drop an index that was there before.
    if matches!(text_writes, RecordTextWrites::Author) && authors_local_writes {
        crate::index_settlement::require_definitions_countable(metadata.defines(), write, histories, base, meta)?;
        crate::index_settlement::require_later_counts_fit(write, histories, base, meta)?;
    }
    if let (RecordTextWrites::Author, Some(updates)) = (text_writes, &sections.text_writes) {
        crate::index_settlement::require_counts_fit(updates, write, histories, meta)?;
    }
    Ok(())
}

fn record_addresses(
    keys: &LineageKeys, effects: &[Effect], cut: Cut, address_admitted: bool, address_source: RecordRowAddresses<'_>,
    mut row_slots: Vec<RowSlot>, mut keyed_rows: Vec<KeyedRowAddress>, sections: &mut super::MetadataSections, meta: &mut DbHead,
) -> Result<()> {
    if address_admitted {
        for (table, routes) in keyed_exact_erase_addresses(keys, effects)? {
            for route in routes {
                row_slots.push(RowSlot { table: table.clone(), writer_receipt: route.writer_receipt });
                keyed_rows.push(route);
            }
        }
        row_slots.sort_unstable_by_key(|slot| slot.writer_receipt);
    }
    publish_addresses(cut, address_source, row_slots, keyed_rows, sections, meta)
}

fn publish_addresses(
    cut: Cut, address_source: RecordRowAddresses<'_>, row_slots: Vec<RowSlot>, keyed_rows: Vec<KeyedRowAddress>,
    sections: &mut super::MetadataSections, meta: &mut DbHead,
) -> Result<()> {
    if !row_slots.is_empty() {
        let (database, version) = (cut.basis.database_id(), cut.basis.version());
        sections.row_addresses = Some(RowAddresses::from_local_slots(database, version, row_slots)?.with_keyed_rows(keyed_rows)?);
    }
    let signed = match address_source {
        RecordRowAddresses::Author => sections.row_addresses.as_ref(),
        RecordRowAddresses::Replay(carried) => carried,
    };
    if let Some(addresses) = signed { meta.record_row_addresses(addresses.clone())?; }
    Ok(())
}

fn correct_text(
    base: &HeadState, cut: Cut, mut meta: DbHead, text_erase: Option<&TextEraseCorrections>, mut retiring: TextEraseSources,
    write: &StagedWrite, effects: &[Effect], histories: &dyn RowHistories, sections: &mut super::MetadataSections,
) -> Result<DbHead> {
    crate::text_erase::retain_held(&meta, &mut retiring);
    let authored_erase = authored_corrections(&base.meta, cut, retiring)?;
    let foldable = text_erase.map(|evidence| crate::typed::derive::foldable_corrections(write, histories, &mut meta, evidence)).transpose()?;
    let evidence = text_erase.or(authored_erase.as_ref());
    if let Some(folded) = foldable.as_ref().or(evidence) {
        check_carried_sources(base, &meta, write, effects, text_erase, folded)?;
        meta = meta.with_text_erase_corrections(folded.clone())?;
    }
    if evidence.is_none_or(TextEraseCorrections::has_sources) {
        crate::index_settlement::republish_erased_corpora(write, effects, histories, base, &mut meta, evidence)?;
    }
    sections.text_erase = evidence.cloned();
    meta.retire_resting_text();
    Ok(meta)
}

/// The corrections of an author's own erases, where it retires any source.
fn authored_corrections(before: &DbHead, cut: Cut, retiring: TextEraseSources) -> Result<Option<TextEraseCorrections>> {
    if retiring.is_empty() { return Ok(None); }
    before.prepare_text_erase(cut, retiring).map(Some)
}

/// Only evidence that a record carries is checked against the planned sources.
fn check_carried_sources(
    base: &HeadState, meta: &DbHead, write: &StagedWrite, effects: &[Effect], carried: Option<&TextEraseCorrections>,
    folded: &TextEraseCorrections,
) -> Result<()> {
    if !carried.is_some_and(TextEraseCorrections::has_sources) { return Ok(()); }
    check_sources(base, meta, write, effects, folded)
}

fn check_sources(base: &HeadState, meta: &DbHead, write: &StagedWrite, effects: &[Effect], evidence: &TextEraseCorrections) -> Result<()> {
    let planned = crate::text_erase::plan_held(base, meta, write, effects)?;
    if evidence.source_transitions().len() != planned.len() || evidence.source_transitions().iter().any(|(place, edit)| {
        planned.get(place).is_none_or(|expected| expected.retired != edit.retired)
    }) {
        return Err(crate::errors::invalid_record());
    }
    Ok(())
}

pub(super) fn application_event_table(effect: &Effect) -> Option<&TableRef> {
    if !effect.row_change().is_some_and(RowChange::stages_event) { return None; }
    let table = effect.written_table()?;
    (!rtdb_domain::typed_tables::engine_table(&table.schema, &table.table)
        && !is_receipts_table(table)).then_some(table)
}

/// The count of staged events at the last one of `table`.
fn table_end<S: TransactionBase, P: PutDocument>(buffer: &TransactionBuffer<S, P>, table: &TableRef) -> Option<u64> {
    buffer.last_buffered_event(table)?.position?.ordinal.checked_add(1)
}

/// [`table_end`] of the table in which `effect` stages its row.
fn effect_table_end<S: TransactionBase, P: PutDocument>(buffer: &TransactionBuffer<S, P>, effect: &Effect) -> Option<u64> {
    match effect {
        Effect::CountGroup { .. } => table_end(buffer, &group_counts_table()),
        _ => table_end(buffer, effect.written_table()?),
    }
}

/// What the row effect just staged takes from the readers of the stored row it names.
fn taken_rows<'a, S: TransactionBase, P: PutDocument>(
    buffer: &TransactionBuffer<S, P>, effect: &'a Effect,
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
        | Effect::FoldExpired { .. } | Effect::Place { .. } => None,
    })
}

/// The payload-free address and original writer identity of the row event just staged by this effect.
/// The identity is derived from the buffer's assigned header, which already accounts for writes with no address.
fn addressed_event<'a, S: TransactionBase, P: PutDocument>(
    buffer: &TransactionBuffer<S, P>, effect: &'a Effect,
) -> Result<Option<(&'a TableRef, rtdb_storage_encoding::time::EventHeader)>> {
    let Some((table, _)) = keyed_slice(effect) else { return Ok(None) };
    if rtdb_domain::typed_tables::engine_table(&table.schema, &table.table) {
        return Ok(None);
    }
    let header = buffer.last_buffered_event(table).ok_or_else(crate::errors::invalid_record)?;
    Ok(Some((table, header)))
}

/// History readers find row changes by their signed addresses.
/// An exact erase stages no event and signs its ledger entry instead ([`keyed_exact_erase_addresses`]).
fn owes_an_address(effect: &Effect) -> bool {
    effect.row_change().zip(effect.changed_row()).is_some_and(|(change, (table, key))|
        change.owes_an_address(typed_data_table(table), skip_ordered_component(key).is_some()))
}

fn erases_typed_row_whole(effect: &Effect) -> bool {
    effect.row_change().zip(effect.written_table()).is_some_and(|(change, table)| change.is_unsigned(typed_data_table(table)))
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
    let Some((place, _)) = split_ordered_component_cow(key) else { return Ok(None); };
    let row_hash = keys.row_coordinate(table, key);
    Ok(Some(KeyedRowAddress {
        writer_receipt, iid, place_digest: keys.change_place(table, &place), row_hash,
    }))
}

/// Exact erasures have no buffered writer event. Sign their ledger position and the position of a possible
/// survivor repair while the effect still holds the typed storage key. Projection decides whether a survivor exists.
fn keyed_exact_erase_addresses<'a>(
    keys: &LineageKeys, effects: &'a [Effect],
) -> Result<Vec<(&'a TableRef, [KeyedRowAddress; 2])>> {
    let mut seen = BTreeSet::new();
    let mut addresses = Vec::new();
    for (table, key, iid) in effects.iter().filter_map(exactly_erased) {
        // Two effects on one row are one erase with one address.
        if seen.contains(&(table, iid)) { continue; }
        let Some(route) = exact_addresses(keys, table, key, iid)? else { continue; };
        seen.insert((table, iid));
        addresses.push((table, route));
    }
    Ok(addresses)
}

/// The keyed row of which `effect` erases exact versions.
fn exactly_erased(effect: &Effect) -> Option<(&TableRef, &[u8], Iid)> {
    match effect {
        Effect::EraseVersions { table, id: EntityId::Binary(key), iid, versions, .. } if !versions.is_empty() => Some((table, key.as_slice(), *iid)),
        _ => None,
    }
}

/// The ledger address and the repair address of an exact erase. A table without typed rows has neither.
fn exact_addresses(keys: &LineageKeys, table: &TableRef, key: &[u8], iid: Iid) -> Result<Option<[KeyedRowAddress; 2]>> {
    let [ledger, repair] = [ChangeEventOrder::Ledger, ChangeEventOrder::ExactImage]
        .map(|order| change_event_key(table, order, &[&iid.0]));
    let Some(ledger) = keyed_address_for_key(keys, table, key, iid, ledger)? else { return Ok(None); };
    let repair = KeyedRowAddress { writer_receipt: repair, ..ledger.clone() };
    Ok(Some([ledger, repair]))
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
/// Its `decision` column holds what the commitment in the decision's frame binds besides the outcome, and a redaction removes it too.
pub(crate) struct ReceiptRow<'a> {
    pub(crate) namespace: Option<[u8; 32]>,
    pub(crate) key: &'a rtdb_domain::retry_identity::RetryIdentity,
    pub(crate) encoded: Vec<u8>,
    pub(crate) anchor: Place,
    pub(crate) units: &'a BTreeSet<Vec<u8>>,
    pub(crate) decision: Option<rtdb_submit::submit::decision::Binding>,
}

impl<'a> ReceiptRow<'a> {
    pub(crate) fn read_key(namespace: Option<[u8; 32]>, key: &rtdb_domain::retry_identity::RetryIdentity) -> ReadKey {
        Self::read_key_at(Place::Home, namespace, key)
    }

    pub(crate) fn read_key_at(anchor: Place, namespace: Option<[u8; 32]>, key: &rtdb_domain::retry_identity::RetryIdentity) -> ReadKey {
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

    /// The row's decision column: absent or null for a decision that signed no commitment.
    pub(super) fn decision(cells: &StructFields<Value>) -> Result<Option<rtdb_submit::submit::decision::Binding>> {
        let invalid = || Anomaly::from_code(crate::errors::RECEIPT_ROW, "A receipt row's decision binding is not 64 bytes");
        match cells.get(RECEIPT_DECISION) {
            Some(Value::FixedSizeBinary(bytes)) => bytes.as_slice().try_into()
                .map(|bytes| Some(rtdb_submit::submit::decision::Binding::from_bytes(bytes))).map_err(|_| invalid()),
            Some(Value::Null) | None => Ok(None),
            Some(_) => Err(invalid()),
        }
    }

    pub(super) fn cells(self, id: EntityId) -> Result<StructFields<Value>> {
        let EntityId::Binary(bytes) = id else { return Err(crate::errors::invalid_record()); };
        Ok(StructFields::from([
            ("_id".into(), Value::Binary(bytes)),
            (RECEIPT_NAMESPACE.into(), self.namespace.map_or(Value::Null, |namespace| Value::FixedSizeBinary(namespace.to_vec()))),
            (RECEIPT_KEY.into(), Value::Binary(self.key.as_bytes().to_vec())),
            (RECEIPT_BODY.into(), Value::Binary(self.encoded)),
            (RECEIPT_UNITS.into(), Value::List(rtdb_storage_encoding::list_value::ListValue::from_binary_slices(self.units.iter().map(Vec::as_slice)))),
            (RECEIPT_DECISION.into(), self.decision.map_or(Value::Null, |binding| Value::FixedSizeBinary(binding.to_bytes().to_vec()))),
        ]))
    }

    /// Catalog and count retries use the same anchored receipt in every staging.
    pub(super) fn prepare(self, keys: &LineageKeys) -> Result<PreparedReceipt> {
        let table = receipts_table_ref();
        let id = self.id();
        let iid = keys.row_iid_at(table, self.anchor, &id);
        Ok(PreparedReceipt { iid, cells: self.cells(id)? })
    }
}

pub(super) struct PreparedReceipt {
    iid: Iid,
    cells: StructFields<Value>,
}

impl PreparedReceipt {
    /// `rtdb$receipts` was seeded with only `_id`, so every receipt write declares its columns.
    pub(super) fn append<'a>(
        &'a self, buffer: &mut TransactionBuffer<Snapshot, std::borrow::Cow<'a, StructFields<Value>>>,
    ) -> Result<()> {
        let table = receipts_table_ref();
        buffer.put_borrowed_at_iid(table, self.iid, &self.cells, Interval::ALL)?;
        buffer.declare_static_document_types(table, receipts_columns_ref())
    }
}

pub(crate) use rtdb_fold_persisted::meta::index_key;

#[cfg(test)]
mod tests;
