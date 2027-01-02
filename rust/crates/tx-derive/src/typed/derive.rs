//! The index entries typed rows derive (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! Each maintained index of a typed table is a [`Projection`]. A staged write derives, for every index of every
//! typed table it writes, the signed entries of its events ([`derive_write`]).
//! An event retracts the entries it supersedes and asserts the resulting slices.
//! The versions a write starts from are read from the row's history at the write's basis
//! ([`RowHistories`]): the leader reads them in the decision's read set, a follower and a replay prefetch them for the
//! entry they apply, so nothing derived is logged.
//!
//! A version an erase by unit named exactly is read as a delete over its own slice, as every read takes it: its entries
//! were asserted when it was put and are hidden by the erase from then on, never retracted.
//! A version written before its table's generation belongs to an earlier table, whose entries a reader never reads.

use rtdb_read::summary_witness::SummaryWitness;
use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_index::occupancy;
use rtdb_index::derive::{Asserted, Edit, IndexTarget, Timeline, carries_valid_slices, signed};
use rtdb_typed_index::index_projection::{Image, index_targets, maintained_keys, router_target};
use rtdb_text_epochs::{epochs::{PartitionDelta, PlaceEpochs, SourceDeltas, TextLabel}, signed_corpus_delta};
use rtdb_fold_core::erasure::{EraseMark, LineageErasures, Slot};
use rtdb_index::{projection::{Kind, Projection, VersionId}, section::{Section, SectionKey, Sign, SignedEntry, ValidSlice}};
use rtdb_fold_persisted::{head::HeadState, index::{SectionDerivation, derive::{derive_events, derive_file, version_of}}, live::StagedWrite, snapshot::Snapshot};
use rtdb_fold_persisted::persisted::{Shown, ShownRead};
use rtdb_fold_persisted::sections::{SqlTextWriteProjections, TextEraseCorrections, TextEraseSources, TextWriteEdit, TextWriteProjections, TextWriteUpdates};
use rtdb_fold_persisted::expiry_entries::ExpiryDeadline;
use rtdb_index::section::IndexDelta;
use rtdb_fold_persisted::expiry_entries::RowAddress;
use rtdb_storage_encoding::index_key::split_ordered_component_cow;
use rtdb_storage_encoding::read_token::TokenPayload;
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use {
    rtdb_storage_encoding::{coord::TimedCut, id::Iid, time::EventOp, key_id::KeyId},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{id::TableRef, value::Value as Stored},
    rtdb_domain::scope::{RowAccess, ScopeTagColumn},
};

use crate::text_name_step::{Correction, Said, Unheld, forgets, unheld_correction};
use crate::text_place_step::{self, Held, PlaceStep, Written, fits};
use super::derive_step::{self, AssertedEventAction, ReplayTextAction, UnheldNameKind};
use super::cells;
use rtdb_index::router::CommittedRouter;
use rtdb_domain::row_ends::{self, Ending, VersionName};
use rtdb_schema::model::{ColumnDef, Defined, ID, Row, TableName, Value};

/// Where a write's derivation reads the versions it starts from.
pub trait RowHistories {
    /// The versions of the entity `iid` of `table` that stand at the write's basis from `from` on, newest first: down to those
    /// that settle that time, or to its newest erase. A put or a delete at or after `from` changes the entries of these alone.
    fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]>;

    /// As [`Self::believed`] for a row that the write erases. A cell that no reader decodes is left out of its put, so it
    /// keeps no row from its erase.
    fn standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> { self.believed(table, iid, from) }

    /// Every event of the entity `iid` of `table` at the write's basis, newest first.
    fn history(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]>;

    /// As [`Self::history`] for a row that the write erases. A cell that no reader decodes is left out of its put.
    fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.history(table, iid) }

    /// The columns that one of `events`, versions of rows of `table` read here, lacks because no reader decodes them.
    fn aside_of(&self, _table: &TableRef, _events: &[StoredEvent]) -> BTreeSet<String> { BTreeSet::new() }

    /// What the versions of a row ever showed in the columns of `read`, for an erase of the whole row.
    fn shown(&self, read: &ShownRead) -> Result<&Shown>;

    /// The newest-first histories under one logical place's storage prefix.
    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[StoredEvent]>>;

    /// Each row of a catalog table at the write's basis, its events newest first.
    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[StoredEvent]>>;

}

fn least_read(table: &TableRef, from: Timestamp) -> Timestamp {
    let bound = rtdb_bounds::bound::is_bound_table_parts(&table.schema, &table.table);
    let typed = rtdb_domain::typed_tables::typed_table(&table.schema, &table.table);
    if crate::derive_step::reads_every_version(typed, bound) { Timestamp::MIN } else { from }
}

/// A follower's or a replay's prefetch of the reads a record derives its entries from:
/// a history it does not hold refuses `rtdb/read-set-miss`.
impl RowHistories for rtdb_fold_persisted::persisted::ReadSet {
    fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.believed(table, iid, least_read(table, from))
    }

    fn standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.standing(table, iid, least_read(table, from))
    }

    fn history(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.point(table, iid) }

    fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.retained(table, iid) }

    fn aside_of(&self, table: &TableRef, events: &[StoredEvent]) -> BTreeSet<String> { self.aside_of(table, events) }

    fn shown(&self, read: &ShownRead) -> Result<&Shown> { self.shown(read) }

    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[StoredEvent]>> {
        let (lo, hi) = epoch_place_range(place);
        Ok(self.range(table, &lo, &hi)?.iter().map(|(_, events)| events.as_slice()).collect())
    }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[StoredEvent]>> {
        Ok(self.range(table, &[], &[])?.iter().map(|(_, events)| events.as_slice()).collect())
    }

}

/// The image of a stored put of `defined`'s table.
fn image(defined: &Defined, event: &StoredEvent, cells: &rtdb_storage_encoding::ordered::StructFields<Stored>) -> Result<Image> {
    let Some(Stored::Binary(key)) = cells.get(ID) else {
        return Err(Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table)));
    };
    let row = cells::row(defined, key, event.valid_time, cells)?;
    Ok(Image { row, version: version_of(event) })
}

/// The image of a put, selecting typed columns directly from its event page.
fn columnar_image(defined: &Defined, event: &EventRef<'_>) -> Result<Image> {
    let key = cells::event_binary(event, ID).ok_or_else(|| {
        Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table))
    })?;
    let row = cells::event_row(defined, event, key)?;
    Ok(Image { row, version: event.header().version().into() })
}

/// Borrow one validated staged event in its existing storage form.
enum StagedEvent<'a> {
    Arrow(EventRef<'a>),
    Compact {
        batch: &'a rtdb_fold_persisted::live::IndexBatch,
        row: usize,
        header: rtdb_storage_encoding::time::EventHeader,
    },
}

impl<'a> StagedEvent<'a> {
    fn at(batch: &'a rtdb_fold_persisted::live::IndexBatch, row: usize) -> Result<Self> {
        if batch.is_compact() {
            Ok(Self::Compact { batch, row, header: batch.header(row)? })
        } else {
            Ok(Self::Arrow(batch.view().event_ref(row, batch.put_field_types())?))
        }
    }

    fn header(&self) -> rtdb_storage_encoding::time::EventHeader {
        match self {
            Self::Arrow(event) => event.header(),
            Self::Compact { header, .. } => *header,
        }
    }

    fn definition(&self) -> Result<Arc<Defined>> {
        let body = match self {
            Self::Arrow(event) => cells::event_binary(event, cells::DEFINITION_CELL),
            Self::Compact { batch, row, .. } => cells::compact_binary(batch, *row, cells::DEFINITION_CELL),
        };
        cells::decode_definition_bytes_shared(body)
    }

    fn image(&self, defined: &Defined) -> Result<Image> {
        match self {
            Self::Arrow(event) => columnar_image(defined, event),
            Self::Compact { batch, row, header } => {
                let key = cells::compact_binary(batch, *row, ID).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table))
                })?;
                Ok(Image { row: cells::compact_batch_row(defined, batch, *row, key)?, version: header.version().into() })
            }
        }
    }

    fn label(&self, column: &str) -> Option<&[u8]> {
        match self {
            Self::Arrow(event) => cells::event_scope_label(event, column),
            Self::Compact { batch, row, .. } => cells::compact_binary(batch, *row, column),
        }
    }
}

/// The versions of one row whose entries are asserted at the head of `history` (newest first), as every read takes it:
/// a version hidden by the lineage's erase ledgers is gone and one named exactly is a delete over its own slice, a put
/// before the table's `generation` belongs to an earlier table, and nothing before an erase stays.
fn classify_history_event<'e>(
    table: &TableRef, generation: u64, event: &'e StoredEvent, erasures: &LineageErasures,
) -> (AssertedEventAction, Option<&'e rtdb_storage_encoding::ordered::StructFields<Stored>>, bool) {
    let erases = matches!(event.operation, StoredOperation::Erase);
    let slot = erasures.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal());
    let (stored_put, predates_gen) = match &event.operation {
        StoredOperation::Put(stored) => (Some(stored), rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored))),
        _ => (None, false),
    };
    let action = derive_step::classify_asserted_event(erases, slot == Some(Slot::Erased), slot.is_none(), stored_put.is_some(), predates_gen);
    (action, stored_put, erases)
}

/// The cells that an event shows, if any, and whether it erases. None where the event takes nothing of its row.
fn taking_event<'e>(
    table: &TableRef, generation: u64, event: &'e StoredEvent, erasures: &LineageErasures,
) -> Option<(Option<&'e rtdb_storage_encoding::ordered::StructFields<Stored>>, bool)> {
    let (action, stored_put, erases) = classify_history_event(table, generation, event, erasures);
    match action {
        AssertedEventAction::SkipErased | AssertedEventAction::SkipPriorGeneration => None,
        AssertedEventAction::ShowPut => Some((stored_put, erases)),
        AssertedEventAction::HideOther => Some((None, erases)),
    }
}

/// The version that a put asserts over `remaining`, and none where nothing remains of it.
fn asserted_version(
    defined: &Defined, event: &StoredEvent, stored: Option<&rtdb_storage_encoding::ordered::StructFields<Stored>>,
    remaining: Vec<(i64, i64)>,
) -> Result<Option<Asserted<Image>>> {
    let Some(stored) = stored else { return Ok(None) };
    if remaining.is_empty() { return Ok(None); }
    Ok(Some(Asserted { image: image(defined, event, stored)?, remaining }))
}

fn asserted(
    defined: &Defined, table: &TableRef, generation: u64, history: &[StoredEvent], erasures: &LineageErasures,
) -> Result<Vec<Asserted<Image>>> {
    let mut timeline = Timeline::new();
    let mut asserted = Vec::new();
    for event in history {
        let Some((stored, erases)) = taking_event(table, generation, event, erasures) else { continue };
        let remaining = timeline.take(Edit {
            lo: event.valid_time.lower().0, hi: event.valid_time.upper().0, shows: stored.is_some(), erases,
        });
        asserted.extend(asserted_version(defined, event, stored, remaining)?);
        if timeline.settled(i64::MIN, i64::MAX) { break; }
    }
    Ok(asserted)
}

fn apply_written_definitions(
    batch: &rtdb_fold_persisted::live::IndexBatch, definitions: &mut BTreeMap<TableName, Arc<Defined>>, named: &mut BTreeMap<Iid, TableName>,
) -> Result<()> {
    for row in 0..batch.len() {
        let event = StagedEvent::at(batch, row)?;
        let header = event.header();
        match header.op {
            EventOp::Put => {
                let defined = event.definition()?;
                named.insert(header.iid, defined.def.table.clone());
                definitions.insert(defined.def.table.clone(), defined);
            }
            EventOp::Delete | EventOp::Erase | EventOp::Redacted => {
                if let Some(table) = named.remove(&header.iid) { definitions.remove(&table); }
            }
        }
    }
    Ok(())
}

type DefinitionsLookup = std::collections::HashMap<TableName, Defined, std::hash::BuildHasherDefault<rtdb_storage_encoding::ordered::FastHasher>>;

fn ledger_definitions_fast() -> &'static DefinitionsLookup {
    static LEDGER_FAST: std::sync::OnceLock<DefinitionsLookup> = std::sync::OnceLock::new();
    LEDGER_FAST.get_or_init(|| {
        let base = ledger_definitions_base();
        let mut map = DefinitionsLookup::with_capacity_and_hasher(base.len(), Default::default());
        for (name, defined) in base {
            map.insert(name.clone(), defined.clone());
        }
        map
    })
}

#[derive(Debug, Default)]
struct DefinitionsIndex {
    probes: std::sync::atomic::AtomicUsize,
    map: std::sync::OnceLock<DefinitionsLookup>,
}

/// Shared table definitions view combining decoded user `sys.definitions` rows with the
/// static intrinsic bound ledger tables without cloning ledger definitions on every decode.
#[derive(Clone, Debug, Default)]
pub struct DefinitionsMap {
    user: Arc<BTreeMap<TableName, Defined>>,
    /// Lazily built O(1) lookup index over `user` once hot enough to amortize cloning `Defined` values.
    lookup: Arc<DefinitionsIndex>,
}

impl DefinitionsMap {
    pub fn from_user(user: Arc<BTreeMap<TableName, Defined>>) -> Self {
        Self { user, lookup: Arc::new(DefinitionsIndex::default()) }
    }

    pub fn get(&self, name: &TableName) -> Option<&Defined> {
        if self.user.is_empty() {
            return ledger_definitions_fast().get(name);
        }
        if let Some(map) = self.lookup.map.get() {
            return map.get(name).or_else(|| ledger_definitions_fast().get(name));
        }
        if self.user.len() > 8
            && self.lookup.probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 8
        {
            let map = self.lookup.map.get_or_init(|| {
                let mut map = DefinitionsLookup::with_capacity_and_hasher(self.user.len(), Default::default());
                for (k, v) in self.user.iter() {
                    map.insert(k.clone(), v.clone());
                }
                map
            });
            return map.get(name).or_else(|| ledger_definitions_fast().get(name));
        }
        self.user.get(name).or_else(|| ledger_definitions_fast().get(name))
    }

    pub fn contains_key(&self, name: &TableName) -> bool {
        self.get(name).is_some()
    }

    pub fn user(&self) -> &Arc<BTreeMap<TableName, Defined>> { &self.user }

    pub fn iter(&self) -> impl Iterator<Item = (&TableName, &Defined)> {
        self.user.iter().chain(
            ledger_definitions_base().iter().filter_map(|(name, defined)| {
                derive_step::visible_ledger_entry(self.user.contains_key(name), (name, defined))
            }),
        )
    }

    pub fn to_btreemap(&self) -> BTreeMap<TableName, Defined> {
        self.iter().map(|(name, defined)| (name.clone(), defined.clone())).collect()
    }
}

/// Decoded `sys.definitions` registry shared across commits while `sys.definitions` is unchanged.
#[derive(Clone)]
pub struct CachedRegistry {
    /// Registry definitions overlaid on [`ledger_definitions_base`] without cloning ledger tables.
    pub definitions: DefinitionsMap,
    /// Maximum event version across all rows in `sys.definitions` when decoded.
    pub max_version: u64,
    /// Maximum event system time across all rows in `sys.definitions` when decoded.
    pub max_system_time: Timestamp,
}

impl CachedRegistry {
    /// Registry definitions without built-in ledger tables (used by `epoch_definitions_with_tx_puts`).
    pub fn registry_only(&self) -> Arc<BTreeMap<TableName, Defined>> {
        Arc::clone(self.definitions.user())
    }
}

/// Static cached map of the 5 intrinsic bound ledger definitions.
pub fn ledger_definitions_base() -> &'static BTreeMap<TableName, Defined> {
    static LEDGER: std::sync::OnceLock<BTreeMap<TableName, Defined>> = std::sync::OnceLock::new();
    LEDGER.get_or_init(|| {
        rtdb_bounds::bound::ledger_tables()
            .into_iter()
            .map(|def| (def.table.clone(), Defined::fresh(def)))
            .collect()
    })
}

enum DefinitionsView {
    Owned(BTreeMap<TableName, Arc<Defined>>),
    Shared(DefinitionsMap),
}

/// Probe either registry with storage names in the schema-then-name order of `TableName`.
trait RegistryName {
    fn schema_and_name(&self) -> (&str, &str);
}
impl RegistryName for TableName {
    fn schema_and_name(&self) -> (&str, &str) { (&self.schema, &self.name) }
}
impl RegistryName for TableRef {
    fn schema_and_name(&self) -> (&str, &str) { (&self.schema, &self.table) }
}
impl PartialEq for dyn RegistryName + '_ {
    fn eq(&self, other: &Self) -> bool { self.schema_and_name() == other.schema_and_name() }
}
impl Eq for dyn RegistryName + '_ {}
impl PartialOrd for dyn RegistryName + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}
impl Ord for dyn RegistryName + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.schema_and_name().cmp(&other.schema_and_name()) }
}
impl<'a> Borrow<dyn RegistryName + 'a> for TableName {
    fn borrow(&self) -> &(dyn RegistryName + 'a) { self }
}

fn typed_table_key(table: &TableRef) -> Option<&dyn RegistryName> {
    derive_step::typed_key(rtdb_schema::model::typed_table(&table.schema, &table.table), Some(table as &dyn RegistryName))
}

/// Look up a storage name in the supplied typed registry, borrowing both the name and its definition.
pub fn typed_registry_entry<'d, D>(
    definitions: &'d BTreeMap<TableName, D>, table: &TableRef,
) -> Option<(&'d TableName, &'d D)> {
    definitions.get_key_value(typed_table_key(table)?)
}

/// The generation of `table`, and zero before its first definition.
fn generation_of(meta: &rtdb_fold_persisted::history::DbHead, table: &TableRef) -> u64 {
    meta.table(table).map_or(0, |definition| definition.generation)
}

/// The name and the definition of a typed table that `definitions` holds.
fn typed_definition<'d>(definitions: &'d DefinitionsView, table: &TableRef) -> Option<(&'d TableName, &'d Defined)> {
    match definitions {
        DefinitionsView::Owned(map) => typed_registry_entry(map, table).map(|(name, defined)| (name, defined.as_ref())),
        DefinitionsView::Shared(map) => {
            let key = typed_table_key(table)?;
            map.user.get_key_value(key).or_else(|| ledger_definitions_base().get_key_value(key))
        }
    }
}

fn staged_batch<'w>(write: &'w StagedWrite, table: &TableRef) -> Option<&'w rtdb_fold_persisted::live::IndexBatch> {
    write.tables().get(table).and_then(|written| written.batch()).map(Arc::as_ref)
}

fn stored_put(event: &StoredEvent) -> Option<&rtdb_storage_encoding::ordered::StructFields<Stored>> {
    match &event.operation {
        StoredOperation::Put(stored) => Some(stored),
        StoredOperation::Delete(_) | StoredOperation::Redacted | StoredOperation::Erase => None,
    }
}

/// The cells of a row whose newest event is a put.
fn newest_put(events: &[StoredEvent]) -> Option<(Iid, &rtdb_storage_encoding::ordered::StructFields<Stored>)> {
    let event = events.first()?;
    Some((event.iid, stored_put(event)?))
}

/// The definitions that the registry held before the write.
fn registry_before(histories: &dyn RowHistories) -> Result<BTreeMap<TableName, Arc<Defined>>> {
    registry_definitions_shared(histories.catalog_rows(cells::definitions_table_ref())?.into_iter().filter_map(|events| events.first()))
}

#[derive(Clone)]
struct CrossCommitRegistryMemo {
    database_id: [u8; 16],
    generation: u64,
    identity: rtdb_fold_persisted::snapshot::TableIdentity,
    cached: CachedRegistry,
}

/// Returns the cross-commit cached `sys.definitions` maps when `meta` + `snapshot`
/// still have the exact same live segments, flushed tries, lineage erasures, and generation.
pub fn cached_registry_parts(
    meta: &rtdb_fold_persisted::history::DbHead,
    snapshot: &Snapshot,
) -> Option<CachedRegistry> {
    let registry = cells::definitions_table_ref();
    let generation = generation_of(meta, registry);
    let database_id = meta.head().basis.database_id();
    let guard = meta.registry_memo_slot().lock();
    let memo = guard.as_deref()?.downcast_ref::<CrossCommitRegistryMemo>()?;
    if derive_step::registry_memo_current(
        memo.database_id == database_id, memo.generation, generation, memo.identity.matches(snapshot, registry),
    ) {
        return Some(memo.cached.clone());
    }
    None
}

/// Convenience wrapper over [`cached_registry_parts`] for a [`HeadState`].
pub fn cached_registry(base: &HeadState) -> Option<CachedRegistry> {
    cached_registry_parts(&base.meta, base.snapshot())
}

/// Stores decoded `sys.definitions` maps in the head's cross-commit memo slot if `snapshot` is clean.
pub fn store_cached_registry(
    meta: &rtdb_fold_persisted::history::DbHead,
    snapshot: &Snapshot,
    max_version: u64,
    max_system_time: Timestamp,
    registry_only: Arc<BTreeMap<TableName, Defined>>,
) -> CachedRegistry {
    let cached = CachedRegistry {
        definitions: DefinitionsMap::from_user(registry_only),
        max_version,
        max_system_time,
    };
    let registry = cells::definitions_table_ref();
    if let Some(identity) = snapshot.table_identity(registry) {
        let generation = generation_of(meta, registry);
        let entry = CrossCommitRegistryMemo {
            database_id: meta.head().basis.database_id(),
            generation,
            identity,
            cached: cached.clone(),
        };
        *meta.registry_memo_slot().lock() = Some(Box::new(entry));
    }
    cached
}

/// The typed definitions at the write's basis, with those the write itself puts or deletes in the registry.
fn definitions(write: &StagedWrite, histories: &dyn RowHistories) -> Result<BTreeMap<TableName, Arc<Defined>>> {
    let mut definitions = BTreeMap::new();
    let mut named: BTreeMap<Iid, TableName> = BTreeMap::new();
    for events in histories.catalog_rows(cells::definitions_table_ref())? {
        if let Some((iid, stored)) = newest_put(events) {
            let defined = cells::decode_definition_shared(stored)?;
            named.insert(iid, defined.def.table.clone());
            definitions.insert(defined.def.table.clone(), defined);
        }
    }
    if let Some(batch) = staged_batch(write, cells::definitions_table_ref()) {
        apply_written_definitions(batch, &mut definitions, &mut named)?;
    }
    Ok(definitions)
}

/// Shared cross-commit cached variant of [`definitions`] for writes that do not touch `sys.definitions`.
fn definitions_shared(
    base: &HeadState,
    write: &StagedWrite,
    histories: &dyn RowHistories,
) -> Result<DefinitionsView> {
    let registry = cells::definitions_table_ref();
    if staged_batch(write, registry).is_some() {
        return definitions(write, histories).map(DefinitionsView::Owned);
    }
    if let Some(cached) = cached_registry(base) {
        return Ok(DefinitionsView::Shared(cached.definitions));
    }
    let decoded = decode_registry(histories, registry)?;
    let stored = store_cached_registry(
        &base.meta, base.snapshot(), decoded.max_version, decoded.max_system_time, Arc::new(decoded.user),
    );
    Ok(DefinitionsView::Shared(stored.definitions))
}

/// The registry as its rows hold it, with the newest version and time among all their events.
struct DecodedRegistry {
    user: BTreeMap<TableName, Defined>,
    max_version: u64,
    max_system_time: Timestamp,
}

fn decode_registry(histories: &dyn RowHistories, registry: &TableRef) -> Result<DecodedRegistry> {
    let mut decoded = DecodedRegistry {
        user: BTreeMap::new(), max_version: 0, max_system_time: Timestamp::MIN,
    };
    for events in histories.catalog_rows(registry)? {
        for event in events {
            decoded.max_version = crate::record_effect::newest_version(decoded.max_version, event);
            decoded.max_system_time = decoded.max_system_time.max(event.system_from);
        }
        if let Some((_, stored)) = newest_put(events) {
            let defined = cells::decode_definition(stored)?;
            decoded.user.insert(defined.def.table.clone(), defined);
        }
    }
    Ok(decoded)
}

/// Only an active or live staged text declaration can produce a maintained text projection.
pub fn declares_text(defined: &Defined, time: i64) -> bool {
    let active = defined.def.indexes.iter().any(|index| matches!(index.kind, rtdb_schema::model::IndexKind::Text { .. }));
    let staged = defined.live_staged(time).any(|stage| matches!(stage.index.kind, rtdb_schema::model::IndexKind::Text { .. }));
    derive_step::maintains_text(active, staged)
}

/// The text projections `next` maintains at `time` under `generation` and `previous`, the definition it replaces, did not.
/// Its files may still hold sections of one maintained earlier, which name exactly the rows they cover. The statistics
/// held of it name no such thing: they stopped at the last write that maintained it.
pub fn begun_text_sections(previous: Option<&Defined>, next: &Defined, generation: u64, time: i64) -> BTreeSet<SectionKey> {
    if !declares_text(next, time) || previous == Some(next) { return BTreeSet::new(); }
    let held: BTreeSet<_> = previous.into_iter().flat_map(|previous| maintained_keys(previous, generation, time))
        .map(|(.., key)| key.identity).collect();
    text_keys(next, generation, time).filter(|(_, key)| !held.contains(&key.identity))
        .flat_map(|(projection, key)| statistics_names(&key, &projection))
        .filter(|name| !held.contains(&name.identity)).collect()
}

/// The text projections that `defined` maintains at `time` under `generation`, each with its key.
fn text_keys(defined: &Defined, generation: u64, time: i64) -> impl Iterator<Item = (Projection, SectionKey)> + '_ {
    maintained_keys(defined, generation, time).filter(|(_, projection, ..)| matches!(projection.kind, Kind::Text { .. }))
        .map(|(_, projection, _, key)| (projection, key))
}

/// The names of the text projections that `defined` declares under `generation`, also of a stage whose lease ended.
fn declared_text_names(defined: &Defined, generation: u64) -> impl Iterator<Item = SectionKey> + '_ {
    declares_text(defined, i64::MIN).then(|| text_keys(defined, generation, i64::MIN)).into_iter().flatten()
        .flat_map(|(projection, key)| statistics_names(&key, &projection))
}

/// The names under which builds hold and record the statistics of one text index, this build's first.
fn statistics_names(key: &SectionKey, projection: &Projection) -> Vec<SectionKey> {
    std::iter::once(key.clone()).chain(other_statistics_names(key, projection)).collect()
}

fn other_statistics_names<'k>(key: &'k SectionKey, projection: &Projection) -> impl Iterator<Item = SectionKey> + use<'k> {
    projection.other_identities().into_iter().map(move |identity| SectionKey { identity, ..key.clone() })
}

/// The name under which a record carries the statistics of one text index: that of the build that wrote it. A record is of
/// one build, so an index that it carries under two names leaves the second for nobody, and its replay refuses it.
pub fn recorded_name<T>(key: &SectionKey, projection: &Projection, recorded: &BTreeMap<SectionKey, T>) -> Option<SectionKey> {
    if recorded.contains_key(key) { return Some(key.clone()); }
    other_statistics_names(key, projection).find(|name| recorded.contains_key(name))
}

/// The refusal of a record that carries text statistics which no index of this build took. `unnamed` holds the table and
/// generation of each written text index that found none of its names in the record.
///
/// Statistics under a name that no known build gave are those of a build with another analyzer, whose record is whole. One
/// that is `consumed` in part, or names nothing that it writes, is no record of any build.
pub fn unread_statistics<T>(
    recorded: &BTreeMap<SectionKey, T>, consumed: &BTreeSet<SectionKey>, unnamed: &BTreeSet<(TableRef, u64)>,
) -> Anomaly {
    let foreign = recorded.keys().filter(|name| !consumed.contains(*name))
        .find(|name| unnamed.contains(&(name.table.clone(), name.generation)));
    match foreign {
        Some(name) => Anomaly::from_code(rtdb_value::errors::BEHIND_SCHEMA,
            "The log holds text statistics of a build with a text analyzer that this build does not know. \
             Open the database with that build or a later one; this build opens it once that build has published a root over these records")
            .with_context("table", name.table.to_string().into()),
        None => crate::errors::invalid_record(),
    }
}

/// Forgets what is held of one text index under every name but `name`, under which a record moves its statistics. The others
/// miss that record, and a build that reads by one of them has to count the rows again.
pub fn keep_only_name(
    meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey, projection: &Projection, name: &SectionKey,
) {
    if key != name { meta.begin_text_statistics(key); }
    for other in other_statistics_names(key, projection) {
        if other != *name { meta.begin_text_statistics(&other); }
    }
}

/// Forgets what is held of a text index under this build's name where another name counts one of its places too, and the
/// record does not go on with this build's name ([`author_forgot`]).
///
/// A build ends every other name that it knows when it moves the numbers of an index. So two names at one place come from a
/// root of an older build that did not know this one: it counted its own writes and left this name behind.
pub fn forget_name_left_behind(meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey, projection: &Projection) {
    if name_left_behind(meta, key, projection) { meta.begin_text_statistics(key); }
}

/// Whether [`forget_name_left_behind`] forgets the name, so that the next writer counts the rows of each place.
pub fn name_left_behind(meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey, projection: &Projection) -> bool {
    other_statistics_names(key, projection).any(|other| meta.counts_text_place_under_both(&other, key))
}

/// Whether the author of a record forgot this build's name `key`. Then the record moves and corrects nothing under it.
pub fn author_forgot(key: &SectionKey, only_seeds: bool, evidence: Option<&TextEraseCorrections>) -> bool {
    let corrects = evidence.is_some_and(|evidence| evidence.source_transitions().keys().any(|(corrected, _)| corrected == key));
    forgets(true, Said { moves: !only_seeds, corrects })
}

/// The places whose text statistics `evidence` corrects and `meta` does not hold.
pub fn unheld_corrections<'a>(
    meta: &'a rtdb_fold_persisted::history::DbHead, evidence: &'a TextEraseCorrections,
) -> impl Iterator<Item = &'a (SectionKey, Vec<u8>)> {
    evidence.source_transitions().keys()
        .filter(move |(key, place)| meta.text_epochs(key, place).is_none() && !meta.holds_text_partials(key, place))
}

/// The targets that an SQL table maintains, and none where its definition does not yield them.
fn sql_targets(
    table: &TableRef, definition: &rtdb_fold_persisted::meta::BranchTable, time: i64,
) -> Vec<rtdb_index::derive::IndexTarget<'static>> {
    match rtdb_fold_persisted::index::sql::maintained_targets(table, definition, time) {
        Ok(targets) => targets,
        Err(_) => Vec::new(),
    }
}

/// The text indexes that a cut maintains, each by all its names, this build's first.
#[derive(Clone, Default)]
pub struct TextIndexes {
    /// The tables of the typed indexes.
    tables: BTreeSet<TableRef>,
    typed: Vec<Vec<SectionKey>>,
    sql: Vec<Vec<SectionKey>>,
}

impl TextIndexes {
    fn add_typed_indexes<D: Borrow<Defined>>(&mut self, definitions: &BTreeMap<TableName, D>, meta: &rtdb_fold_persisted::history::DbHead, time: i64) {
        for (name, defined) in definitions {
            let table = name.table_ref();
            let defined: &Defined = defined.borrow();
            if declares_text(defined, time) {
                let generation = generation_of(meta, &table);
                self.typed.extend(text_keys(defined, generation, time)
                    .map(|(projection, key)| statistics_names(&key, &projection)));
            }
            self.tables.insert(table);
        }
    }

    fn add_sql_indexes(&mut self, meta: &rtdb_fold_persisted::history::DbHead, time: i64) {
        for (table, definition) in meta.tables(meta.head().basis) {
            self.sql.extend(sql_targets(table, definition, time).iter()
                .filter(|target| matches!(target.projection.kind, Kind::SqlText { .. }))
                .map(|target| statistics_names(&target.key, &target.projection)));
        }
    }

    pub fn of<D: Borrow<Defined>>(
        definitions: &BTreeMap<TableName, D>, meta: &rtdb_fold_persisted::history::DbHead, time: i64,
    ) -> Self {
        let mut indexes = Self::default();
        indexes.add_typed_indexes(definitions, meta, time);
        indexes.add_sql_indexes(meta, time);
        indexes
    }

    fn typed_names(&self, key: &SectionKey) -> Option<&[SectionKey]> {
        self.typed.iter().find(|names| names.contains(key)).map(Vec::as_slice)
    }

    fn other_name_counts(own: Option<&Vec<SectionKey>>, meta: &rtdb_fold_persisted::history::DbHead) -> bool {
        own.is_some_and(|names| names.iter().skip(1).any(|other| meta.counts_text_place_under_both(other, other)))
    }

    fn knows_or_dropped(&self, meta: &rtdb_fold_persisted::history::DbHead, table: &TableRef) -> bool {
        self.tables.contains(table) || meta.table(table).is_none_or(|definition| definition.dropped)
    }

    /// Which name `key` is, for a correction of numbers that `meta` does not hold, and what is to be done with it.
    fn unheld(&self, meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey) -> Correction {
        let own = self.typed.iter().chain(&self.sql).find(|names| names.first() == Some(key));
        let known_or_dropped = self.knows_or_dropped(meta, &key.table);
        let name = match derive_step::classify_unheld_name(own.is_some(), self.typed_names(key).is_some(), known_or_dropped) {
            UnheldNameKind::Own => Unheld::Own,
            UnheldNameKind::Other => Unheld::Other,
            UnheldNameKind::Undeclared => Unheld::Undeclared,
            UnheldNameKind::Unexplained => Unheld::Unexplained,
        };
        unheld_correction(name, Self::other_name_counts(own, meta))
    }

    fn forgotten_for_correction(
        &self, meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey, place: &[u8], correction: Correction,
    ) -> Option<Vec<SectionKey>> {
        match (correction, self.typed_names(key)) {
            (Correction::Refuse, _) => None,
            (Correction::LeaveOut, _) => Some(Vec::new()),
            (Correction::Forget, Some(names)) => Some(names.iter().filter(|name| *name != key).cloned().collect()),
            (Correction::Forget, None) => Some(self.undeclared_checkpoints(meta, &key.table, place)),
        }
    }

    fn undeclared_checkpoints(
        &self, meta: &rtdb_fold_persisted::history::DbHead, table: &TableRef, place: &[u8],
    ) -> Vec<SectionKey> {
        meta.text_checkpoints_at(table, place).map(|(held, _)| held).filter(|held| self.typed_names(held).is_none()).cloned().collect()
    }

    /// Forgets what the unheld corrections of `evidence` ask for, and names the sections whose corrections are left out.
    fn forget_foreign(
        &self, meta: &mut rtdb_fold_persisted::history::DbHead, evidence: &TextEraseCorrections,
    ) -> BTreeSet<SectionKey> {
        let unheld: BTreeSet<_> = unheld_corrections(meta, evidence).cloned().collect();
        // Each is judged by what the record found, before anything is forgotten.
        let judged: Vec<_> = unheld.iter().map(|(key, place)| (key, place, self.unheld(meta, key))).collect();
        let mut foreign = BTreeSet::new();
        for (key, place, correction) in judged {
            let Some(forgotten) = self.forgotten_for_correction(meta, key, place, correction) else { continue };
            for name in &forgotten { meta.begin_text_statistics(name); }
            // The record can correct a forgotten name too, and that has nothing to correct any more.
            foreign.extend(forgotten);
            foreign.insert(key.clone());
        }
        foreign
    }

    pub fn foldable(
        &self, meta: &mut rtdb_fold_persisted::history::DbHead, evidence: &TextEraseCorrections,
    ) -> Result<TextEraseCorrections> {
        let foreign = self.forget_foreign(meta, evidence);
        if foreign.is_empty() { return Ok(evidence.clone()); }
        let unheld: BTreeSet<_> = unheld_corrections(meta, evidence).cloned().collect();
        evidence.without(|key, place| foreign.contains(key) && unheld.contains(&(key.clone(), place.to_vec())))
    }
}

/// The part of the `evidence` of the record that `write` replays which `meta` can fold ([`TextIndexes::foldable`]).
pub fn foldable_corrections(
    write: &StagedWrite, histories: &dyn RowHistories, meta: &mut rtdb_fold_persisted::history::DbHead,
    evidence: &TextEraseCorrections,
) -> Result<TextEraseCorrections> {
    if unheld_corrections(meta, evidence).next().is_none() { return Ok(evidence.clone()); }
    TextIndexes::of(&definitions(write, histories)?, meta, write.tx_key().system_time.0).foldable(meta, evidence)
}

/// The name of the typed index that `write` maintains under `key`.
pub fn index_name(
    write: &StagedWrite, histories: &dyn RowHistories, key: &SectionKey, time: i64,
) -> Result<Option<String>> {
    let definitions = definitions(write, histories)?;
    let Some((_, defined)) = typed_registry_entry(&definitions, &key.table) else { return Ok(None) };
    Ok(maintained_keys(defined, key.generation, time)
        .find(|(.., maintained)| maintained == key).map(|(name, ..)| name.to_owned()))
}

/// Forgets the statistics of every text projection a definition of `write` begins to maintain, before a row of the same
/// write folds into them ([`rtdb_fold_persisted::history::DbHead::begin_text_statistics`]), and those of every one that the
/// registry of `write` no longer declares.
fn forget_dropped_text_statistics(
    previous: &BTreeMap<TableName, Arc<Defined>>, definitions: &BTreeMap<TableName, Arc<Defined>>,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
) {
    for (name, defined) in previous {
        let table = name.table_ref();
        let held = generation_of(&base.meta, &table);
        let generation = generation_of(meta, &table);
        let next = definitions.get(name);
        if derive_step::table_definition_unchanged(next == Some(defined), generation, held) { continue; }
        let kept: BTreeSet<_> = next.into_iter().flat_map(|next| declared_text_names(next, generation)).collect();
        for key in declared_text_names(defined, held).filter(|key| !kept.contains(key)) { meta.begin_text_statistics(&key); }
    }
}

fn begin_text_statistics(
    write: &StagedWrite, definitions: &DefinitionsView, histories: &dyn RowHistories, time: i64,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
) -> Result<()> {
    // Only a write with a registry batch has definitions of its own.
    let DefinitionsView::Owned(definitions) = definitions else { return Ok(()); };
    let previous = registry_before(histories)?;
    forget_dropped_text_statistics(&previous, definitions, base, meta);
    for (name, next) in definitions {
        let generation = generation_of(meta, &name.table_ref());
        for key in begun_text_sections(previous.get(name).map(Arc::as_ref), next, generation, time) { meta.begin_text_statistics(&key); }
    }
    Ok(())
}

/// The typed tables for which a definition of `write` begins to maintain a text projection.
pub fn begun_text_tables(
    write: &StagedWrite, histories: &dyn RowHistories, meta: &rtdb_fold_persisted::history::DbHead, time: i64,
) -> Result<Vec<Defined>> {
    if staged_batch(write, cells::definitions_table_ref()).is_none() { return Ok(Vec::new()); }
    let previous = registry_before(histories)?;
    Ok(definitions(write, histories)?.into_iter().filter(|(name, next)| {
        let generation = generation_of(meta, &name.table_ref());
        let begun = begun_text_sections(previous.get(name).map(Arc::as_ref), next, generation, time);
        derive_step::begun_text_table_eligible(next.def.valid_time(), begun.is_empty())
    }).map(|(_, next)| (*next).clone()).collect())
}

pub use crate::due_room::DueRoom;

pub type PlaceSourceDeltas = BTreeMap<Vec<u8>, SourceDeltas>;

/// The counts of rows that no record has counted yet, by index and place.
pub type UncountedRows = BTreeMap<SectionKey, PlaceSourceDeltas>;

/// The bytes of a record that an author gives to waiting rows: those that a passed valid-time boundary left to count.
const DUE_BYTES: usize = 1024 * 1024;

impl DueRoom {
    /// An erase leaves every waiting row to later writes. Nothing but its own rows can make it too large.
    pub fn beside(effects: &[crate::record_effect::Effect]) -> Self {
        if effects.iter().any(crate::record_effect::Effect::is_erase) { Self::none() } else { Self::of(DUE_BYTES) }
    }
}

/// Gives the changes of a place to the erase of the same decision that corrects it.
pub fn join_erase(publication: &mut TextPublication<'_>, key: &SectionKey, place: &[u8], changes: SourceDeltas) {
    if let TextPublication::Author { erases, .. } = publication
        && let Some(edit) = erases.get_mut(&(key.clone(), place.to_vec()))
    {
        edit.changes = changes;
    }
}

/// Whether `meta` holds counts of `place`, so that no later write counts all its rows.
pub fn counts_held(meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey, place: &[u8], visibility: Option<&str>) -> bool {
    meta.current_text_checkpoint(key, place, visibility).is_some() || meta.holds_text_partials(key, place)
}

/// Adds the counts `sources` of one row. Of two counts of one version it keeps the larger.
pub fn add_uncounted(
    uncounted: &mut UncountedRows, key: &SectionKey, place: Vec<u8>, sources: SourceDeltas, room: &mut crate::record_codec::RecordRoom,
) -> Result<()> {
    let held = uncounted.entry(key.clone()).or_default().entry(place).or_default();
    for (version, counted) in sources {
        let terms = counted.1.corpus.frequencies.len();
        if crate::derive_step::keeps_held(held.get(&version).map(|(_, held)| held.corpus.frequencies.len()), terms) { continue; }
        room.take(crate::derive_step::term_bytes(terms))?;
        held.insert(version, counted);
    }
    Ok(())
}

fn add_uncounted_places(
    key: &SectionKey, places: BTreeMap<Vec<u8>, SourceDeltas>, meta: &rtdb_fold_persisted::history::DbHead,
    column: Option<&str>, uncounted: &mut UncountedRows, room: &mut crate::record_codec::RecordRoom,
) -> Result<()> {
    for (place, sources) in places {
        if !counts_held(meta, key, &place, column) {
            add_uncounted(uncounted, key, place, sources, room)?;
        }
    }
    Ok(())
}

fn collect_uncounted_history(
    defined: &Defined, table: &TableRef, generation: u64, history: &[StoredEvent],
    targets: &[IndexTarget<'_, ColumnDef>], visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot,
    meta: &rtdb_fold_persisted::history::DbHead, at: TimedCut,
    uncounted: &mut UncountedRows, room: &mut crate::record_codec::RecordRoom,
) -> Result<()> {
    let column = visibility.map(|held| held.column.as_str());
    let position = at.basis.position();
    let labels = source_labels(history, visibility, snapshot);
    let held = asserted(defined, table, generation, history, snapshot.lineage_erasures())?;
    let mut entries = Vec::new();
    for target in targets {
        sign_standing(target, (position, at.system_time.0), &held, &mut entries);
        let places = text_source_deltas(position, at.system_time.0, &entries, &labels, snapshot, &target.key)?;
        add_uncounted_places(&target.key, places, meta, column, uncounted, room)?;
        entries.clear();
    }
    Ok(())
}

/// The counts that later writes record of the rows that the table of `defined` has now, for each place and text index
/// without counts.
pub fn uncounted_rows(
    defined: &Defined, histories: &dyn RowHistories, base: &HeadState, meta: &rtdb_fold_persisted::history::DbHead, time: i64,
    room: &mut crate::record_codec::RecordRoom,
) -> Result<UncountedRows> {
    let (snapshot, table, at) = (base.snapshot(), defined.def.table.table_ref(), base.cut());
    let mut uncounted = UncountedRows::new();
    if !snapshot.contains_table(&table) { return Ok(uncounted); }
    let generation = generation_of(meta, &table);
    let visibility = meta.visibility(&table).cloned();
    let targets = text_targets(defined, generation, time);
    for history in histories.catalog_rows(&table)? {
        collect_uncounted_history(defined, &table, generation, history, &targets, visibility.as_ref(), snapshot, meta, at, &mut uncounted, room)?;
    }
    Ok(uncounted)
}

pub fn epoch_place_range(place: &[u8]) -> rtdb_storage_encoding::index_key::KeyRange {
    rtdb_storage_encoding::index_key::prefix_range(rtdb_storage_encoding::row_key::row_key(place, &[]))
}

fn place_corpus(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, place: &[u8], at: TimedCut,
    histories: impl IntoIterator<Item = impl AsRef<[StoredEvent]>>, erasures: &LineageErasures, snapshot: &Snapshot,
    visibility: Option<&ScopeTagColumn>,
) -> Result<PlaceEpochs> {
    let sources = place_sources(defined, target, place, at, histories, erasures, snapshot, visibility)?;
    PlaceEpochs::from_sources(at, visibility.map(|held| held.column.as_str()), sources)
}

fn place_sources(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, place: &[u8], at: TimedCut,
    histories: impl IntoIterator<Item = impl AsRef<[StoredEvent]>>, erasures: &LineageErasures, snapshot: &Snapshot,
    visibility: Option<&ScopeTagColumn>,
) -> Result<SourceDeltas> {
    let position = at.basis.position();
    let mut sources = SourceDeltas::new();
    let mut entries = Vec::new();
    for history in histories {
        let history = history.as_ref();
        let labels = source_labels(history, visibility, snapshot);
        let held = asserted(defined, &target.key.table, target.key.generation, history, erasures)?;
        sign_standing(target, (position, at.system_time.0), &held, &mut entries);
        let mut places = text_source_deltas(position, at.system_time.0, &entries, &labels, snapshot, &target.key)?;
        entries.clear();
        if let Some(rows) = places.remove(place) {
            sources.extend(rows);
        }
    }
    Ok(sources)
}

pub fn statistics_label(event: &StoredEvent, visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot) -> Option<(VersionId, TextLabel)> {
    let StoredOperation::Put(cells) = &event.operation else { return None };
    let label = visibility.and_then(|visibility| visibility.label(cells))
        .map(|label| snapshot.lineage_keys().text_statistics_label(label));
    Some((version_of(event), label))
}

fn source_labels(
    history: &[StoredEvent], visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot,
) -> BTreeMap<VersionId, TextLabel> {
    history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)).collect()
}

/// The entries that the versions of one row which stand at `stamp` assert under `target`.
fn sign_standing(
    target: &IndexTarget<'_, ColumnDef>, stamp: (u64, i64), held: &[Asserted<Image>], entries: &mut Vec<SignedEntry>,
) {
    for version in held {
        signed(target, stamp, &version.image, Sign::Plus, &version.remaining, true, entries);
    }
}

pub type LabelDeltas = BTreeMap<Vec<u8>, BTreeMap<TextLabel, PartitionDelta>>;

fn text_source_deltas(
    at: u64, time: i64, entries: &[SignedEntry], labels: &BTreeMap<VersionId, TextLabel>,
    snapshot: &Snapshot, key: &SectionKey,
) -> Result<BTreeMap<Vec<u8>, SourceDeltas>> {
    let mut versions = BTreeMap::<VersionId, Vec<_>>::new();
    for entry in entries {
        versions.entry(entry.version).or_default().push(entry);
    }
    let mut places = BTreeMap::<_, SourceDeltas>::new();
    for (version, entries) in versions {
        let label = labels.get(&version).ok_or_else(|| Anomaly::from_code(
            crate::errors::STORED_ROW, "A text section entry has no source version for visibility",
        ))?;
        for (place, mut delta) in signed_corpus_delta(at, time, entries)? {
            key_terms(&mut delta.corpus, snapshot, key, &place);
            places.entry(place).or_default().insert(version, (*label, delta));
        }
    }
    Ok(places)
}

pub fn labelled_corpus_deltas<'a>(
    at: u64, time: i64, entries: impl IntoIterator<Item = &'a SignedEntry>, labels: &BTreeMap<VersionId, TextLabel>,
) -> Result<LabelDeltas> {
    let mut partitions = BTreeMap::<_, Vec<_>>::new();
    for entry in entries {
        let label = labels.get(&entry.version).ok_or_else(|| Anomaly::from_code(
            crate::errors::STORED_ROW, "A text section entry has no source version for visibility",
        ))?;
        partitions.entry(*label).or_default().push(entry);
    }
    let mut places = LabelDeltas::new();
    for (label, entries) in partitions {
        for (place, corpus) in signed_corpus_delta(at, time, entries)? {
            places.entry(place).or_default().insert(label, corpus);
        }
    }
    Ok(places)
}

pub fn key_terms(corpus: &mut rtdb_text_epochs::epochs::CorpusDelta, snapshot: &Snapshot, key: &SectionKey, place: &[u8]) {
    corpus.frequencies = std::mem::take(&mut corpus.frequencies).into_iter().map(|(term, count)| {
        (snapshot.lineage_keys().text_statistics_term(&key.identity, place, &term).to_vec(), count)
    }).collect();
}

pub enum TextPublication<'a> {
    Author {
        writes: &'a mut TextWriteProjections,
        sql: &'a mut SqlTextWriteProjections,
        erases: &'a mut TextEraseSources,
        /// What the record gives to waiting rows of SQL tables.
        due: &'a mut DueRoom,
    },
    Replay(&'a TextWriteUpdates),
    Derived,
}

fn retiring_places_of(publication: &TextPublication<'_>) -> BTreeSet<(TableRef, Vec<u8>)> {
    match publication {
        TextPublication::Author { erases, .. } => erases.keys().map(|(key, place)| (key.table.clone(), place.clone())).collect(),
        TextPublication::Replay(_) | TextPublication::Derived => BTreeSet::new(),
    }
}

fn text_targets(defined: &Defined, generation: u64, time: i64) -> Vec<IndexTarget<'_, ColumnDef>> {
    if !declares_text(defined, time) { return Vec::new(); }
    index_targets(defined, generation, time).filter(|target| matches!(target.projection.kind, Kind::Text { .. })).collect()
}

fn table_index_targets<'d>(
    defined: &'d Defined, table: &TableRef, generation: u64, time: i64, routers: &'d [CommittedRouter],
) -> Result<Vec<IndexTarget<'d, ColumnDef>>> {
    let mut indexes: Vec<_> = index_targets(defined, generation, time).collect();
    for router in routers.iter().filter(|router| {
        derive_step::router_matches_table_generation(router.key.generation, generation, router.key.table == *table)
    }) {
        indexes.extend(router_target(defined, router, time)?);
    }
    Ok(indexes)
}

/// The evolving images and, only for an expiring table, the ends before its first edit.
struct RowDerivation {
    held: Vec<Asserted<Image>>,
    before: Option<RowEnds>,
}

#[allow(clippy::too_many_arguments)]
fn derive_table_batch(
    defined: &Defined, table: &TableRef, generation: u64, at: u64, time: i64,
    batch: &rtdb_fold_persisted::live::IndexBatch, histories: &dyn RowHistories,
    snapshot: &Snapshot, visibility: Option<&ScopeTagColumn>, collect_labels: bool, track_expiry: bool,
    indexes: &[IndexTarget<'_, ColumnDef>], delta: &mut IndexDelta,
    automatic_expiries: &mut Option<ExpiryChanges<'_>>,
) -> Result<BTreeMap<VersionId, TextLabel>> {
    add_occupancies(defined, table, at, batch, delta)?;
    if !derive_step::derives_images(indexes.len(), track_expiry) { return Ok(BTreeMap::new()); }
    let (mut single, mut rows, mut labels) = (None, BTreeMap::new(), BTreeMap::new());
    for (row, &header) in batch.headers().iter().enumerate() {
        let mut load = || -> Result<RowDerivation> {
            let history = histories.believed(table, header.iid, Timestamp::MIN)?;
            if collect_labels {
                labels.extend(history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)));
            }
            let held = asserted(defined, table, generation, history, snapshot.lineage_erasures())?;
            Ok(RowDerivation { before: track_expiry.then(|| RowEnds::of(&held)), held })
        };
        let current = if batch.len() == 1 {
            &mut single.insert((header.iid, load()?)).1
        } else {
            match rows.entry(header.iid) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => entry.insert(load()?),
            }
        };
        let event = StagedEvent::at(batch, row)?;
        let put = staged_put_image(defined, &event, collect_labels, visibility, snapshot, &mut labels)?;
        rtdb_index::derive::derive_event(&mut current.held, event_derive_span(&header), put, Some((at, time)), indexes, delta);
    }
    // A target that received no sign still publishes an empty section.
    for target in indexes {
        if !delta.contains_key(&target.key) { delta.insert(target.key.clone(), Vec::new()); }
    }
    if track_expiry && let Some(changes) = automatic_expiries {
        for (iid, row) in single.into_iter().chain(rows) {
            let mut before = row.before.ok_or_else(crate::errors::invalid_record)?;
            let after = endings(&row.held, &mut before.row_key);
            changes.move_row(table, iid, before, &after);
        }
    }
    Ok(labels)
}

/// The place of every put of the batch, also of a table that declares no index.
fn add_occupancies(
    defined: &Defined, table: &TableRef, at: u64, batch: &rtdb_fold_persisted::live::IndexBatch, delta: &mut IndexDelta,
) -> Result<()> {
    let mut occupied = Vec::with_capacity(batch.len());
    for row in 0..batch.len() {
        if batch.header(row)?.op == EventOp::Put {
            occupied.push(staged_occupancy(defined, batch, row, Some(at))?);
        }
    }
    match delta.entry(occupancy::key(table.clone())) {
        std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(occupied); }
        std::collections::btree_map::Entry::Occupied(mut slot) => { slot.get_mut().extend(occupied); }
    }
    Ok(())
}

fn staged_occupancy(
    defined: &Defined, batch: &rtdb_fold_persisted::live::IndexBatch, row: usize, at: Option<u64>,
) -> Result<SignedEntry> {
    if batch.is_compact() {
        compact_occupancy(batch, row, at)
    } else {
        columnar_occupancy(defined, &batch.view().borrow_event(row)?, at)
    }
}

fn staged_put_image(
    defined: &Defined, event: &StagedEvent<'_>, epoch_eligible: bool, visibility: Option<&ScopeTagColumn>,
    snapshot: &Snapshot, labels: &mut BTreeMap<VersionId, TextLabel>,
) -> Result<Option<Image>> {
    let Some(add_label) = derive_step::put_image_label(event.header().op == EventOp::Put, epoch_eligible) else {
        return Ok(None);
    };
    let image = event.image(defined)?;
    if add_label {
        let label = visibility.and_then(|vis| event.label(&vis.column))
            .map(|label| snapshot.lineage_keys().text_statistics_label(label));
        labels.insert(image.version, label);
    }
    Ok(Some(image))
}

fn event_derive_span(header: &rtdb_storage_encoding::time::EventHeader) -> (i64, i64) {
    match header.op {
        EventOp::Erase => (i64::MIN, i64::MAX),
        _ => (header.valid_time.lower().0, header.valid_time.upper().0),
    }
}

fn replay_only_seeds(
    recorded: &BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>, key: &SectionKey,
) -> bool {
    recorded.get(key).is_none_or(|places| places.values().all(|edit| matches!(edit, TextWriteEdit::Seed { .. })))
}

fn replayed_edit_action(
    meta: &rtdb_fold_persisted::history::DbHead, target_key: &SectionKey, name: &SectionKey, place: &[u8],
    edit: &TextWriteEdit, text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> ReplayTextAction {
    derive_step::replay_text_edit_action(
        text_erase.is_some_and(|evidence| evidence.covers(name, place)),
        name == target_key,
        matches!(edit, TextWriteEdit::Advance(_)),
        meta.text_epochs(name, place).is_some(),
    )
}

fn replay_publishable_places<'p>(
    meta: &rtdb_fold_persisted::history::DbHead, target_key: &SectionKey, name: &SectionKey,
    places: &'p BTreeMap<Vec<u8>, TextWriteEdit>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<Vec<(&'p Vec<u8>, &'p TextWriteEdit)>> {
    let mut out = Vec::new();
    for (place, edit) in places {
        match replayed_edit_action(meta, target_key, name, place, edit, text_erase) {
            ReplayTextAction::RefuseConflict => return Err(crate::errors::invalid_record()),
            ReplayTextAction::SkipOtherBuildUncounted => continue,
            ReplayTextAction::Publish => out.push((place, edit)),
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn seed_text_edit(
    defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>, place: &[u8],
    changes: SourceDeltas, histories: &dyn RowHistories, base: &HeadState,
    visibility: Option<&ScopeTagColumn>,
) -> Result<TextWriteEdit> {
    let snapshot = base.snapshot();
    let previous = if snapshot.contains_table(table) { histories.place_rows(table, place)? } else { Vec::new() };
    let baseline = base.cut();
    let sources = place_sources(defined, target, place, baseline, previous, snapshot.lineage_erasures(), snapshot, visibility)?;
    Ok(TextWriteEdit::Seed { baseline, sources, changes })
}

/// Whether the record of this write also corrects `key` at `place` for its erases.
fn joins_erase(text_publication: &TextPublication<'_>, key: &SectionKey, place: &[u8]) -> bool {
    match text_publication {
        TextPublication::Author { erases, .. } => !erases.is_empty() && erases.contains_key(&(key.clone(), place.to_vec())),
        TextPublication::Replay(_) | TextPublication::Derived => false,
    }
}

fn author_text_written(
    meta: &rtdb_fold_persisted::history::DbHead, table: &TableRef, key: &SectionKey, place: &[u8],
    visibility_column: Option<&str>, text_publication: &TextPublication<'_>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Written {
    let held = typed_held(meta.current_text_checkpoint(key, place, visibility_column));
    let joins = joins_erase(text_publication, key, place);
    let retiring = (!retiring_places.is_empty() && retiring_places.contains(&(table.clone(), place.to_vec())))
        || text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, place));
    Written { held, shared: meta.holds_text_partials(key, place), joins, retiring }
}

fn record_author_text_write(
    text_publication: &mut TextPublication<'_>, key: &SectionKey, place: &[u8], edit: &TextWriteEdit,
) {
    if let TextPublication::Author { writes, .. } = text_publication {
        writes.entry(key.clone()).or_default().insert(place.to_vec(), edit.clone());
    }
}

#[allow(clippy::too_many_arguments)]
fn derive_table_text_epochs(
    defined: &Defined, table: &TableRef, indexes: &[IndexTarget<'_, ColumnDef>], at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
    consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    if replay.is_some() {
        derive_replay_text_epochs(indexes, meta, visibility, replay, text_erase, consumed, unnamed)
    } else {
        derive_author_text_epochs(
            defined, table, indexes, at, time, delta, labels, base, meta, visibility,
            retiring_places, text_erase, text_publication, histories,
        )
    }
}

fn derive_replay_text_epochs(
    indexes: &[IndexTarget<'_, ColumnDef>],
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    let visibility_column = visibility.map(|held| held.column.as_str());
    let text_targets = indexes.iter().filter(|target| matches!(target.projection.kind, Kind::Text { .. }));
    let Some(recorded) = replay else { return Ok(()) };
    for target in text_targets {
        let only_seeds = replay_only_seeds(recorded, &target.key);
        if author_forgot(&target.key, only_seeds, text_erase) { forget_name_left_behind(meta, &target.key, &target.projection); }
        replay_text_target(target, recorded, meta, visibility_column, text_erase, consumed, unnamed)?;
    }
    Ok(())
}

/// Publishes what the record carries of one text index, under the name that the record gives it.
fn replay_text_target(
    target: &IndexTarget<'_, ColumnDef>, recorded: &BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility_column: Option<&str>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    let Some(name) = recorded_name(&target.key, &target.projection, recorded) else {
        unnamed.insert((target.key.table.clone(), target.key.generation));
        return Ok(());
    };
    let Some(places) = recorded.get(&name) else { return Ok(()) };
    keep_only_name(meta, &target.key, &target.projection, &name);
    for (place, edit) in replay_publishable_places(meta, &target.key, &name, places, text_erase)? {
        publish_text_edit(meta, &name, place, visibility_column, edit.clone())?;
    }
    consumed.insert(name);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn derive_author_text_epochs(
    defined: &Defined, table: &TableRef, indexes: &[IndexTarget<'_, ColumnDef>], at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
) -> Result<()> {
    for target in indexes.iter().filter(|target| matches!(target.projection.kind, Kind::Text { .. })) {
        author_text_target(
            defined, table, target, at, time, delta, labels, base, meta, visibility,
            retiring_places, text_erase, text_publication, histories,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn author_text_non_join_edit(
    step: PlaceStep, defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>,
    at: u64, place: &[u8], changes: SourceDeltas, histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
) -> Result<Option<TextWriteEdit>> {
    match step {
        PlaceStep::Partial => { meta.fold_text_partial(&target.key, place, rtdb_storage_encoding::coord::Version(at), &changes)?; Ok(None) }
        PlaceStep::Advance | PlaceStep::Reconcile => Ok(Some(TextWriteEdit::Advance(changes))),
        PlaceStep::Count => seed_text_edit(defined, table, target, place, changes, histories, base, visibility).map(Some),
        PlaceStep::Leave | PlaceStep::Join => Ok(None),
    }
}

fn keep_authored_text_name(
    text_publication: &TextPublication<'_>, meta: &mut rtdb_fold_persisted::history::DbHead,
    target: &IndexTarget<'_, ColumnDef>,
) {
    if let TextPublication::Author { writes, .. } = text_publication && writes.contains_key(&target.key) {
        keep_only_name(meta, &target.key, &target.projection, &target.key);
    }
}

/// The edit that the author records of one changed place, and none where the erase, the partial or nothing takes the changes.
#[allow(clippy::too_many_arguments)]
fn author_text_edit(
    defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>, at: u64, place: &[u8], changes: SourceDeltas,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
) -> Result<Option<TextWriteEdit>> {
    let visibility_column = visibility.map(|held| held.column.as_str());
    let written = author_text_written(meta, table, &target.key, place, visibility_column, text_publication, retiring_places, text_erase);
    match text_place_step::step(written) {
        PlaceStep::Join => {
            join_erase(text_publication, &target.key, place, changes);
            Ok(None)
        }
        step => author_text_non_join_edit(step, defined, table, target, at, place, changes, histories, base, meta, visibility),
    }
}

/// Publishes the changes of every place of one text index that the evidence of the record does not cover.
#[allow(clippy::too_many_arguments)]
fn author_text_places(
    defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>, at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
) -> Result<()> {
    let (snapshot, visibility_column) = (base.snapshot(), visibility.map(|held| held.column.as_str()));
    let entries = delta.get(&target.key).ok_or_else(crate::errors::invalid_record)?;
    for (place, changes) in text_source_deltas(at, time, entries, &labels, snapshot, &target.key)? {
        if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }
        let Some(edit) = author_text_edit(
            defined, table, target, at, &place, changes, base, meta, visibility, retiring_places, text_erase, text_publication, histories,
        )? else { continue };
        record_author_text_write(text_publication, &target.key, &place, &edit);
        publish_text_edit(meta, &target.key, &place, visibility_column, edit)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn author_text_target(
    defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>, at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
) -> Result<()> {
    if author_forgot(&target.key, true, text_erase) { forget_name_left_behind(meta, &target.key, &target.projection); }
    author_text_places(
        defined, table, target, at, time, delta, labels, base, meta, visibility,
        retiring_places, text_erase, text_publication, histories,
    )?;
    keep_authored_text_name(text_publication, meta, target);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn derive_one_typed_table(
    table: &TableRef, definitions: &DefinitionsView, write: &StagedWrite, at: u64, time: i64,
    histories: &dyn RowHistories, base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    routers: &[CommittedRouter], retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, automatic_expiries: &mut Option<ExpiryChanges<'_>>,
    delta: &mut IndexDelta, consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    let Some((_, defined)) = typed_definition(definitions, table) else { return Ok(()); };
    let Some(batch) = staged_batch(write, table) else { return Ok(()); };
    let generation = generation_of(meta, table);
    let epoch_eligible = !defined.def.valid_time();
    let track_expiry = derive_step::expiry_tracking_enabled(defined.def.expires, automatic_expiries.is_some());
    let indexes = table_index_targets(defined, table, generation, time, routers)?;
    let publishes_text = epoch_eligible && indexes.iter().any(|target| matches!(target.projection.kind, Kind::Text { .. }));
    let visibility = if publishes_text { meta.visibility(table).cloned() } else { None };
    let labels = derive_table_batch(
        defined, table, generation, at, time, batch, histories, base.snapshot(), visibility.as_ref(),
        publishes_text && replay.is_none(), track_expiry, &indexes, delta, automatic_expiries,
    )?;
    if publishes_text {
        derive_table_text_epochs(
            defined, table, &indexes, at, time, delta, &labels, base, meta, visibility.as_ref(),
            retiring_places, replay, text_erase, text_publication, histories, consumed, unnamed,
        )?;
    }
    Ok(())
}

fn finish_empty_typed_write(
    write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    automatic_expiries: Option<ExpiryChanges<'_>>,
) -> Result<()> {
    if !derive_step::empty_typed_replay_valid(replay.is_some(), replay.is_none_or(BTreeMap::is_empty)) {
        return Err(crate::errors::invalid_record());
    }
    match automatic_expiries {
        Some(expiries) => end_rows_without_typed_write(expiries, write, histories, base, meta),
        None => Ok(()),
    }
}

/// Whether the registry has rows, at the base or from this write.
fn holds_registry(write: &StagedWrite, base: &HeadState) -> bool {
    let registry = cells::definitions_table_ref();
    base.snapshot().contains_table(registry) || write.tables().contains_key(registry)
}

fn end_rows_without_typed_write(
    expiries: ExpiryChanges<'_>, write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState,
    meta: &rtdb_fold_persisted::history::DbHead,
) -> Result<()> {
    if !derive_step::ends_rows_without_write(expiries.erases_typed_rows(), holds_registry(write, base)) { return Ok(()); }
    expiries.end_unwritten_rows(&definitions_shared(base, write, histories)?, histories, base, meta)
}

fn replay_projections<'a>(publication: &TextPublication<'a>) -> Option<&'a BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>> {
    match publication {
        TextPublication::Replay(updates) => Some(updates.projections()),
        TextPublication::Author { .. } | TextPublication::Derived => None,
    }
}

/// The signed entries `write`, committed at position `at`, derives for every index of every typed table it writes,
/// keyed by section under each table's generation (`generation`). Each table's events apply in their order over the
/// versions `histories` holds at the write's basis.
pub fn derive_write(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    routers: &[CommittedRouter],
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    mut text_publication: TextPublication<'_>,
    mut automatic_expiries: Option<ExpiryChanges<'_>>,
) -> Result<IndexDelta> {
    let mut typed = written_typed_tables(write).peekable();
    let (mut delta, mut consumed, mut unnamed) = (IndexDelta::new(), BTreeSet::new(), BTreeSet::new());
    let replay = replay_projections(&text_publication);
    if typed.peek().is_none() {
        return finish_empty_typed_write(write, histories, base, meta, replay, automatic_expiries).map(|()| delta);
    }
    let retiring_places = retiring_places_of(&text_publication);
    let definitions = definitions_shared(base, write, histories)?;
    let time = write.tx_key().system_time.0;
    begin_text_statistics(write, &definitions, histories, time, base, meta)?;
    for table in typed {
        derive_one_typed_table(
            table, &definitions, write, at, time, histories, base, meta, routers, &retiring_places,
            replay, text_erase, &mut text_publication, &mut automatic_expiries, &mut delta, &mut consumed, &mut unnamed,
        )?;
    }
    check_recorded_consumed(replay, &consumed, &unnamed)?;
    if let Some(expiries) = automatic_expiries { expiries.end_unwritten_rows(&definitions, histories, base, meta)?; }
    Ok(delta)
}

fn written_typed_tables(write: &StagedWrite) -> impl Iterator<Item = &TableRef> {
    write.tables().keys().filter(|table| rtdb_schema::model::typed_table(&table.schema, &table.table))
}

/// Refuses a record that carries statistics which no index of this build took.
fn check_recorded_consumed(
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    consumed: &BTreeSet<SectionKey>, unnamed: &BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    if let Some(recorded) = replay && recorded.len() != consumed.len() {
        return Err(unread_statistics(recorded, consumed, unnamed));
    }
    Ok(())
}

/// The changes of the expiry deadlines that a decision derives, beside the versions that its own effects erase
/// ([`rtdb_domain::row_ends`]).
pub struct ExpiryChanges<'a> {
    changes: &'a mut BTreeMap<ExpiryDeadline, bool>,
    /// By row, and without the rows whose changes are derived already.
    erased: BTreeMap<&'a TableRef, BTreeMap<Iid, Vec<VersionName>>>,
}

impl<'a> ExpiryChanges<'a> {
    pub fn beside(
        changes: &'a mut BTreeMap<ExpiryDeadline, bool>, masked: &[(&'a TableRef, Iid, &[EraseMark])],
    ) -> Self {
        let mut erased: BTreeMap<&TableRef, BTreeMap<Iid, Vec<VersionName>>> = BTreeMap::new();
        for (table, iid, versions) in masked {
            erased.entry(*table).or_default().entry(*iid).or_default().extend(versions.iter().map(|mark| {
                VersionName { time: mark.time.0, version: mark.version, ordinal: mark.ordinal }
            }));
        }
        Self { changes, erased }
    }

    fn erases_typed_rows(&self) -> bool {
        self.erased.keys().any(|table| typed_table_key(table).is_some())
    }

    fn move_row(&mut self, table: &TableRef, iid: Iid, before: RowEnds, after: &[Ending]) {
        let erased = self.erased.get_mut(table).and_then(|rows| rows.remove(&iid)).unwrap_or_default();
        record_deadlines(self.changes, table, before.row_key, &before.ends, after, &erased);
    }

    /// Moves the rows that lose versions and of which the record writes none. No table of the staged write names them.
    fn end_unwritten_rows(
        self, definitions: &DefinitionsView, histories: &dyn RowHistories, base: &HeadState,
        meta: &rtdb_fold_persisted::history::DbHead,
    ) -> Result<()> {
        let Self { changes, erased } = self;
        let mut result = Ok(());
        for (table, rows) in erased {
            if rows.is_empty() { continue; }
            let Some((_, defined)) = typed_definition(definitions, table) else { continue };
            if !defined.def.expires { continue; }
            let generation = generation_of(meta, table);
            for (iid, erased) in rows {
                // Ask for every missing history in this round, keeping the first error in table and row order.
                let history = histories.standing(table, iid, Timestamp::MIN);
                if result.is_err() { continue; }
                result = history.and_then(|events| {
                    let held = asserted(defined, table, generation, events, base.snapshot().lineage_erasures())?;
                    let RowEnds { row_key, ends } = RowEnds::of(&held);
                    record_deadlines(changes, table, row_key, &ends, &ends, &erased);
                    Ok(())
                });
            }
        }
        result
    }
}

fn record_deadlines(
    changes: &mut BTreeMap<ExpiryDeadline, bool>, table: &TableRef, row_key: Option<Vec<u8>>,
    before: &[Ending], after: &[Ending], erased: &[VersionName],
) {
    let Some(row_key) = row_key else { return };
    let mut edits = row_ends::end_changes(before, after, erased);
    let Some(last) = edits.pop() else { return };
    for edit in edits {
        let row = RowAddress { table: table.clone(), row_key: row_key.clone() };
        changes.insert(ExpiryDeadline::row(row, edit.at), edit.armed);
    }
    let row = RowAddress { table: table.clone(), row_key };
    changes.insert(ExpiryDeadline::row(row, last.at), last.armed);
}

/// The ends that stand before a write, and the key shared by both sides of the change.
struct RowEnds {
    row_key: Option<Vec<u8>>,
    ends: Vec<Ending>,
}

impl RowEnds {
    fn of(held: &[Asserted<Image>]) -> Self {
        let mut row_key = None;
        let ends = endings(held, &mut row_key);
        Self { row_key, ends }
    }
}

fn endings(held: &[Asserted<Image>], row_key: &mut Option<Vec<u8>>) -> Vec<Ending> {
    held.iter().filter_map(|Asserted { image: Image { row, version }, .. }| {
        let at = row.expires?;
        row_key.get_or_insert_with(|| row.key());
        Some(Ending { name: VersionName { time: version.system_from, version: version.version, ordinal: version.ordinal }, at })
    }).collect()
}

/// The definition that a registry event writes, or the newest that its row held where it writes none.
fn changed_definition(
    registry: &TableRef, event: &StagedEvent<'_>, histories: &dyn RowHistories,
) -> Result<Option<Arc<Defined>>> {
    let header = event.header();
    if header.op == EventOp::Put {
        return event.definition().map(Some);
    }
    histories.catalog_rows(registry)?.into_iter().flatten().filter(|prior| prior.iid == header.iid)
        .find_map(stored_put).map(cells::decode_definition_shared).transpose()
}

fn record_wholesale_definition_changes(
    write: &StagedWrite, at_version: rtdb_storage_encoding::coord::Version, histories: &dyn RowHistories,
    changes: &mut BTreeMap<TableName, rtdb_submit::submit::TableChanges>,
) -> Result<()> {
    let registry = cells::definitions_table_ref();
    let Some(batch) = staged_batch(write, registry) else { return Ok(()); };
    for row in 0..batch.len() {
        if let Some(defined) = changed_definition(registry, &StagedEvent::at(batch, row)?, histories)? {
            changes.entry(defined.def.table.clone()).or_default().wholesale = Some(at_version);
        }
    }
    Ok(())
}

fn collect_table_candidate_images(
    defined: &Defined, table: &TableRef, generation: u64, batch: &rtdb_fold_persisted::live::IndexBatch,
    at_version: rtdb_storage_encoding::coord::Version, histories: &dyn RowHistories, erasures: &LineageErasures,
    change: &mut rtdb_submit::submit::TableChanges,
) -> Result<()> {
    let mut seen = BTreeSet::new();
    for row in 0..batch.len() {
        let event = StagedEvent::at(batch, row)?;
        let header = event.header();
        if batch.len() == 1 || seen.insert(header.iid) {
            let prior = asserted(defined, table, generation, histories.believed(table, header.iid, Timestamp::MIN)?, erasures)?;
            if row == 0 {
                let puts = batch.headers().iter().filter(|header| header.op == EventOp::Put).count();
                change.images.reserve_exact(prior.len().saturating_add(puts));
            }
            change.images.extend(prior.into_iter().map(|version| (at_version, version.image.row)));
        }
        if header.op == EventOp::Put {
            change.images.push((at_version, event.image(defined)?.row));
        }
    }
    Ok(())
}

/// The candidate changes of `write`, decided at `at` over the read set `histories` at its basis `base` (SHARD-v2 R40): for every
/// typed table it writes, the image of each version of a written row that was asserted at the basis and the image each put
/// writes, all at `at`; and every table it defines or drops, changed as a whole. With the write's index delta, they are what a
/// reservation's footprint is judged against (`Check::defer`), as the embedded owner judges the
/// effects of its own decision. A version an erase hid at the basis is no image, as every read takes it.
pub fn candidate_changes(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, base: &HeadState,
) -> Result<BTreeMap<TableName, rtdb_submit::submit::TableChanges>> {
    let at_version = rtdb_storage_encoding::coord::Version(at);
    let mut changes: BTreeMap<TableName, rtdb_submit::submit::TableChanges> = BTreeMap::new();
    record_wholesale_definition_changes(write, at_version, histories, &mut changes)?;
    let definitions = definitions_shared(base, write, histories)?;
    let erasures = base.snapshot().lineage_erasures();
    for (table, written) in write.tables() {
        let Some((name, defined)) = typed_definition(&definitions, table) else { continue };
        let Some(batch) = written.batch() else { continue };
        let generation = generation_of(&base.meta, table);
        let change = changes.entry(name.clone()).or_default();
        collect_table_candidate_images(defined, table, generation, batch, at_version, histories, erasures, change)?;
    }
    Ok(changes)
}

/// A typed index moves whatever counts it holds by the changes of single rows.
pub fn typed_held(held: Option<&PlaceEpochs>) -> Held {
    if held.is_some() { Held::Rows } else { Held::Nothing }
}

/// Refuses the recorded `edit` of counts that it does not fit: an advance of none, or a seed beside others.
fn require_fit(edit: text_place_step::Edit, held: Option<&PlaceEpochs>) -> Result<()> {
    if fits(edit, typed_held(held)) { Ok(()) } else { Err(crate::errors::invalid_record()) }
}

/// The counts that a seed installs at `place`, as the successor of what was counted there under the same visibility.
fn seeded_epochs(
    meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey, place: &[u8], visibility: Option<&str>,
    baseline: TimedCut, sources: SourceDeltas, changes: SourceDeltas,
) -> Result<PlaceEpochs> {
    let baseline = PlaceEpochs::from_sources(baseline, visibility, sources)?;
    let baseline = match meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility)) {
        Some(previous) => previous.with_restored_successor(baseline),
        None => baseline,
    };
    baseline.apply_sources(meta.head(), changes, meta.floor_version())
}

fn publish_text_edit(
    meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey,
    place: &[u8], visibility: Option<&str>, edit: TextWriteEdit,
) -> Result<()> {
    let current = meta.current_text_checkpoint(key, place, visibility);
    match edit {
        TextWriteEdit::Advance(changes) => {
            require_fit(text_place_step::Edit::Advance, current)?;
            meta.advance_text_epochs(key, place, changes)
        }
        TextWriteEdit::Seed { baseline, sources, changes } => {
            require_fit(text_place_step::Edit::Count, current)?;
            let next = seeded_epochs(meta, key, place, visibility, baseline, sources, changes)?;
            meta.install_text_epochs(key.clone(), place.to_vec(), next);
            Ok(())
        }
    }
}

/// A masked payload is absent from both the replacement corpus and its retained epoch history.
/// Rebuild at the erase cut from the same before-image and staged writes on writer and replay.
pub fn republish_erased_corpora(
    write: &StagedWrite, effects: &[crate::record_effect::Effect], histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<()> {
    let (places, held) = collect_erased_places(effects, meta, corrected);
    if places.is_empty() { return Ok(()); }
    let snapshot = base.snapshot();
    let cut = meta.head();
    let erasures = erased_lineage_overlay(write, effects, snapshot, cut)?;
    let definitions = definitions_shared(base, write, histories)?;
    republish_erased_places(&places, &held, &definitions, write, snapshot, histories, &erasures, cut, meta)
}

/// The place whose counts an erase leaves to be rebuilt: none where the evidence of the record or a partial retires its sources.
fn place_to_rebuild<'e>(
    effect: &'e crate::record_effect::Effect, meta: &rtdb_fold_persisted::history::DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Option<(&'e TableRef, Vec<u8>)> {
    let (table, place) = crate::text_erase::erased_epoch_place(effect)?;
    let corrected = corrected.is_some_and(|evidence| evidence.covers_place(table, &place));
    derive_step::rebuilds_erased_place(corrected, meta.holds_text_place_partials(table, &place)).then_some((table, place))
}

fn collect_erased_places<'e>(
    effects: &'e [crate::record_effect::Effect], meta: &mut rtdb_fold_persisted::history::DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> (BTreeSet<(&'e TableRef, Vec<u8>)>, BTreeSet<(&'e TableRef, Vec<u8>)>) {
    let (mut places, mut held) = (BTreeSet::new(), BTreeSet::new());
    for effect in effects.iter().filter(|effect| effect.is_erase()) {
        let Some((table, place)) = place_to_rebuild(effect, meta, corrected) else { continue };
        if meta.text_checkpoints_at(table, &place).next().is_some() { held.insert((table, place.clone())); }
        meta.clear_text_place_epochs(table, &place);
        places.insert((table, place));
    }
    (places, held)
}

/// The versions that the effects erase one by one.
fn erased_versions(effects: &[crate::record_effect::Effect]) -> impl Iterator<Item = (&TableRef, Iid, EraseMark)> {
    use crate::record_effect::Effect;
    effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, iid, versions, .. } => Some(versions.iter().map(move |version| (table, *iid, *version))),
        _ => None,
    }).flatten()
}

fn erased_lineage_overlay(
    write: &StagedWrite, effects: &[crate::record_effect::Effect], snapshot: &Snapshot, cut: TimedCut,
) -> Result<LineageErasures> {
    let mut erasures = snapshot.lineage_erasures().as_ref().clone();
    for (table, iid, ordinal) in write.erases()? {
        erasures.erase_through(&table, iid, EraseMark { time: cut.system_time, version: cut.basis.position(), ordinal });
    }
    for (table, iid, version) in erased_versions(effects) {
        erasures.erase_version(table, iid, version, (cut.system_time, cut.basis.position()));
    }
    Ok(erasures)
}

fn republish_place_targets<'d>(
    table: &TableRef, definitions: &'d DefinitionsView, meta: &rtdb_fold_persisted::history::DbHead, cut: TimedCut,
) -> Option<(&'d Defined, Vec<IndexTarget<'d, ColumnDef>>, Option<ScopeTagColumn>)> {
    let (_, defined) = typed_definition(definitions, table)?;
    if defined.def.valid_time() { return None; }
    let generation = generation_of(meta, table);
    let targets = text_targets(defined, generation, cut.system_time.0);
    (!targets.is_empty()).then(|| (defined, targets, meta.visibility(table).cloned()))
}

/// The rows that an erase left at a place, and none where the owner leaves the place uncounted.
fn rows_to_recount<'a>(
    table: &TableRef, place: &[u8], held: &BTreeSet<(&TableRef, Vec<u8>)>, write: &StagedWrite, snapshot: &Snapshot,
    histories: &'a dyn RowHistories, meta: &rtdb_fold_persisted::history::DbHead,
) -> Result<Option<BTreeMap<Iid, std::borrow::Cow<'a, [StoredEvent]>>>> {
    let rows = place_after_erase(table, place, write, snapshot, histories)?;
    let held = held.contains(&(table, place.to_vec()));
    if derive_step::leaves_unheld_place(meta.placed(), rows.is_empty(), held) { return Ok(None); }
    Ok(Some(rows))
}

#[allow(clippy::too_many_arguments)]
fn republish_erased_places(
    places: &BTreeSet<(&TableRef, Vec<u8>)>, held: &BTreeSet<(&TableRef, Vec<u8>)>,
    definitions: &DefinitionsView, write: &StagedWrite, snapshot: &Snapshot,
    histories: &dyn RowHistories, erasures: &LineageErasures, cut: TimedCut,
    meta: &mut rtdb_fold_persisted::history::DbHead,
) -> Result<()> {
    for (table, place) in places {
        let Some((defined, targets, visibility)) = republish_place_targets(table, definitions, meta, cut) else { continue };
        let Some(rows) = rows_to_recount(table, place, held, write, snapshot, histories, meta)? else { continue };
        for target in targets {
            let epoch = place_corpus(defined, &target, &place, cut, rows.values().cloned(), &erasures, snapshot, visibility.as_ref())?;
            meta.install_text_epochs(target.key, place.clone(), epoch);
        }
    }
    Ok(())
}

fn load_base_place_rows<'a>(
    table: &TableRef, place: &[u8], snapshot: &Snapshot, histories: &'a dyn RowHistories,
) -> Result<BTreeMap<Iid, std::borrow::Cow<'a, [StoredEvent]>>> {
    let mut rows = BTreeMap::new();
    if snapshot.contains_table(table) {
        for history in histories.place_rows(table, place)? {
            if let Some(first) = history.first() {
                rows.insert(first.iid, std::borrow::Cow::Borrowed(history));
            }
        }
    }
    Ok(rows)
}

fn is_put_at_place(event: &StoredEvent, place: &[u8]) -> bool {
    let Some(Stored::Binary(key)) = stored_put(event).and_then(|cells| cells.get(ID)) else { return false };
    split_ordered_component_cow(key).is_some_and(|(here, _)| here.as_ref() == place)
}

fn place_after_erase<'a>(
    table: &TableRef, place: &[u8], write: &StagedWrite, snapshot: &Snapshot, histories: &'a dyn RowHistories,
) -> Result<BTreeMap<Iid, std::borrow::Cow<'a, [StoredEvent]>>> {
    let mut rows = load_base_place_rows(table, place, snapshot, histories)?;
    if let Some(batch) = staged_batch(write, table) {
        for ordinal in 0..batch.len() {
            let event = batch.read_event(ordinal)?;
            if derive_step::place_after_erase_takes_event(is_put_at_place(&event, place), rows.contains_key(&event.iid)) {
                rows.entry(event.iid).or_default().to_mut().push(event);
            }
        }
    }
    sort_newest_first(&mut rows);
    Ok(rows)
}

fn sort_newest_first(rows: &mut BTreeMap<Iid, std::borrow::Cow<'_, [StoredEvent]>>) {
    let order = |event: &StoredEvent| std::cmp::Reverse(event.header().precedence());
    for history in rows.values_mut() {
        if !history.is_sorted_by_key(order) { history.to_mut().sort_unstable_by_key(order); }
    }
}

fn live_event_refs(live: &rtdb_fold_persisted::live::LiveTable) -> impl Iterator<Item = Result<EventRef<'_>>> {
    live.batches().flat_map(|batch| (0..batch.len()).map(move |row| batch.view().borrow_event(row)))
}

/// The newest retained put of each registry row defines the typed table at this cut.
pub fn registry_definitions<'a>(events: impl IntoIterator<Item = &'a StoredEvent>) -> Result<BTreeMap<TableName, Defined>> {
    registry_from_events(events.into_iter().map(Ok), |event| event.header(), |event| {
        let StoredOperation::Put(stored) = &event.operation else { return Err(crate::errors::invalid_record()) };
        cells::decode_definition(stored)
    })
}

fn registry_definitions_shared<'a>(events: impl IntoIterator<Item = &'a StoredEvent>) -> Result<BTreeMap<TableName, Arc<Defined>>> {
    registry_from_events(events.into_iter().map(Ok), |event| event.header(), |event| {
        let StoredOperation::Put(stored) = &event.operation else { return Err(crate::errors::invalid_record()) };
        cells::decode_definition_shared(stored)
    })
}

/// The newest put of each row, decoded by `decode`, under the name that it defines.
fn registry_from_events<E, D: Borrow<Defined>>(
    events: impl Iterator<Item = Result<E>>,
    header: impl Fn(&E) -> rtdb_storage_encoding::time::EventHeader,
    decode: impl Fn(&E) -> Result<D>,
) -> Result<BTreeMap<TableName, D>> {
    newest_events(events, &header)?.into_values().filter(|event| header(event).op == EventOp::Put).map(|event| {
        let defined = decode(&event)?;
        let name = Borrow::<Defined>::borrow(&defined).def.table.clone();
        Ok((name, defined))
    }).collect()
}

fn newest_events<E>(
    events: impl Iterator<Item = Result<E>>, header: impl Fn(&E) -> rtdb_storage_encoding::time::EventHeader,
) -> Result<BTreeMap<Iid, E>> {
    let mut newest: BTreeMap<Iid, E> = BTreeMap::new();
    for event in events {
        let event = event?;
        let candidate = header(&event);
        let existing = newest.get(&candidate.iid);
        if derive_step::event_replaces_newest(existing.is_some(), existing.is_some_and(|held| header(held).precedence() < candidate.precedence())) {
            newest.insert(candidate.iid, event);
        }
    }
    Ok(newest)
}

/// The typed registry read directly from the fork's retained pages without materializing compact batches into Arrow.
pub fn registry_live_definitions(live: &rtdb_fold_persisted::live::LiveTable) -> Result<BTreeMap<TableName, Defined>> {
    let mut newest: BTreeMap<Iid, (rtdb_storage_encoding::time::EventHeader, &rtdb_fold_persisted::live::IndexBatch, usize)> = BTreeMap::new();
    for batch in live.batches() {
        for (row, &candidate) in batch.headers().iter().enumerate() {
            let existing = newest.get(&candidate.iid);
            if derive_step::event_replaces_newest(
                existing.is_some(),
                existing.is_some_and(|(held, _, _)| held.precedence() < candidate.precedence()),
            ) {
                newest.insert(candidate.iid, (candidate, batch, row));
            }
        }
    }
    let mut defs = BTreeMap::new();
    for (header, batch, row) in newest.into_values() {
        if header.op != EventOp::Put {
            continue;
        }
        let bytes = batch.put_binary_cell(row, cells::DEFINITION_CELL)?;
        let defined = cells::decode_definition_bytes(bytes)?;
        defs.insert(defined.def.table.clone(), defined);
    }
    Ok(defs)
}

fn registry_from_pages<'a>(events: impl Iterator<Item = Result<EventRef<'a>>>) -> Result<BTreeMap<TableName, Defined>> {
    registry_from_events(events, EventRef::header, |event| {
        cells::decode_definition_bytes(cells::event_binary(event, cells::DEFINITION_CELL))
    })
}

/// Reads only the place and erasure identity of a stored put. The physical version coordinates are preserved by
/// compaction and fork births, while apply supplies the just-assigned version explicitly.
fn occupancy_posting(event: &StoredEvent, applied_at: Option<u64>) -> Result<Option<SignedEntry>> {
    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let Some(Stored::Binary(key)) = stored.get(ID) else { return Err(malformed_put()); };
    let (place, _) = split_ordered_component_cow(key).ok_or_else(malformed_put)?;
    let units = match stored.get(rtdb_schema::model::UNITS) {
        None => None,
        Some(Stored::List(units)) => Some(units.view()),
        Some(_) => return Err(malformed_put()),
    };
    let at = applied_at
        .or_else(|| derive_step::occupancy_position(cells::written_position(stored), header_transaction(&event.header())));
    let units = units.into_iter().flat_map(|units| (0..units.len()).map(move |i| units.binary(i).ok_or_else(malformed_put)));
    occupancy_with_units(&place, version_of(event), at, event.valid_time.lower().0, units).map(Some)
}

/// Stream every digest into the posting, refusing the entire posting at the first unreadable unit.
fn occupancy_with_units<'a>(
    place: &[u8], version: VersionId, at: Option<u64>, valid_from: i64,
    units: impl Iterator<Item = Result<&'a [u8]>>,
) -> Result<SignedEntry> {
    let mut unit_error = None;
    let readable = units.map_while(|unit| match unit {
        Ok(bytes) => Some(bytes),
        Err(error) => { unit_error = Some(error); None }
    });
    let posting = match at {
        Some(at) => Some(occupancy::posting(place, version, at, valid_from, readable.map(KeyId::of))),
        None => {
            readable.for_each(|_| {});
            None
        }
    };
    derive_step::checked_posting(posting, unit_error)?.ok_or_else(malformed_put)
}

fn malformed_put() -> Anomaly {
    Anomaly::from_code(crate::errors::STORED_ROW, "A typed put has malformed place or attachment metadata")
}

/// The transaction that an event's header names, and none where it names none or a negative one.
fn header_transaction(header: &rtdb_storage_encoding::time::EventHeader) -> Option<u64> {
    header.position.and_then(|position| u64::try_from(position.transaction.0).ok())
}

/// The entries of one segment's rows alone (`events`, each committed at its own position and system time, applied in
/// commit order), as a filtered fork's birth file holds them: every put asserts its version and every later event of
/// its row retracts what it leaves with no visible valid time.
#[cfg(test)]
fn derive_rows(defined: &Defined, generation: u64, cut_time: Timestamp, events: Vec<StoredEvent>) -> Result<IndexDelta> {
    let indexes: Vec<_> = index_targets(defined, generation, cut_time.0).collect();
    derive_events(&indexes, &events, |_| Ok(true), |event| retained_image(defined, generation, event))
}

/// A filtered birth materializes the inherited sections from the exact retained events it copies.
pub fn derive_fork_rows(
    defined: &Defined, generation: u64, cut_time: Timestamp, live: &rtdb_fold_persisted::live::LiveTable,
) -> Result<IndexDelta> {
    derive_fork_events(defined, generation, cut_time, live_event_refs(live))
}

fn compact_occupancy(
    batch: &rtdb_fold_persisted::live::IndexBatch,
    row: usize,
    at: Option<u64>,
) -> Result<SignedEntry> {
    let header = batch.header(row)?;
    let key = batch.compact_binary_id(row).ok_or_else(malformed_put)?;
    let (place, _) = split_ordered_component_cow(key).ok_or_else(malformed_put)?;
    let units = cells::compact_units(batch, row, malformed_put)?;
    let at = at
        .or_else(|| derive_step::occupancy_position(cells::compact_written_position(batch, row), header_transaction(&header)))
        .ok_or_else(malformed_put)?;
    let digests = units.iter().flat_map(|units| units.iter().map(KeyId::of));
    Ok(occupancy::posting(&place, header.version().into(), at, header.valid_time.lower().0, digests))
}

fn columnar_occupancy(defined: &Defined, event: &EventRef<'_>, at: Option<u64>) -> Result<SignedEntry> {
    let header = event.header();
    let key = cells::event_binary(event, ID).ok_or_else(malformed_put)?;
    let (place, _) = split_ordered_component_cow(key).ok_or_else(malformed_put)?;
    let units = cells::event_units(event, &defined.def.table)?;
    let at = at.or_else(|| derive_step::occupancy_position(cells::event_written_position(event), header_transaction(&header)));
    occupancy_with_units(&place, header.version().into(), at, header.valid_time.lower().0, units)
}

fn derive_fork_events<'a>(
    defined: &Defined, generation: u64, cut_time: Timestamp, events: impl Iterator<Item = Result<EventRef<'a>>>,
) -> Result<IndexDelta> {
    let events = events.collect::<Result<Vec<_>>>()?;
    let indexes: Vec<_> = index_targets(defined, generation, cut_time.0).collect();
    let postings = events.iter().filter(|event| event.header().op == EventOp::Put)
        .map(|event| columnar_occupancy(defined, event, None)).collect::<Result<Vec<_>>>()?;
    let mut sections = derive_events(&indexes, &events, |_| Ok(true), |event| {
        let in_generation = !rtdb_fold_persisted::census::predates_generation(generation, cells::event_written_position(event));
        if event.header().op == EventOp::Put && in_generation { columnar_image(defined, event).map(Some) } else { Ok(None) }
    })?;
    sections.insert(occupancy::key(defined.def.table.table_ref()), postings);
    Ok(sections)
}

fn occupancy_section(events: &[StoredEvent]) -> Result<Section> {
    let postings = events.iter().filter_map(|event| occupancy_posting(event, None).transpose()).collect::<Result<Vec<_>>>()?;
    Ok(Section::new(postings))
}

/// Reconstruct both signs of each retained commit from the same derivation as apply.
/// The caller supplies complete changed-row histories and reports wholesale
/// invalidations before deriving them. Visibility is applied to an entry's
/// source version even when an invisible replacement caused its retraction.
/// A bounded aggregate observes every signed prefix in its range, including
/// prefixes outside the answer's validity and expiry clocks, and passes no window.
fn witness_event_position_valid(event: &StoredEvent, after_pos: u64) -> bool {
    let (has_pos, nonneg, at) = match event.position {
        Some(pos) => match u64::try_from(pos.transaction.0) {
            Ok(at) => (true, true, at),
            Err(_) => (true, false, 0),
        },
        None => (false, false, 0),
    };
    derive_step::witness_event_after_valid(has_pos, nonneg, at, after_pos)
}

/// Whether the target is the text of a table without valid time, whose slices are sampled at the commit.
fn reads_current_text(defined: &Defined, target: &IndexTarget<'_, ColumnDef>) -> bool {
    matches!(target.projection.kind, Kind::Text { .. }) && !defined.def.valid_time()
}

fn admitted_entries<'e>(
    delta: &'e IndexDelta, section: &SectionKey, admitted: &'e BTreeSet<VersionId>,
) -> impl Iterator<Item = &'e SignedEntry> + use<'e> {
    delta.get(section).into_iter().flatten().filter(|entry| admitted.contains(&entry.version))
}

fn collect_witness_target_commits(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, delta: &IndexDelta,
    admitted: &BTreeSet<VersionId>, window: Option<ValidSlice>, live_at: Timestamp,
    commits: &mut BTreeMap<u64, IndexDelta>,
) {
    let window = if carries_valid_slices(&target.projection) { window } else { None };
    let current_text = reads_current_text(defined, target);
    for entry in admitted_entries(delta, &target.key, admitted) {
        if window.is_some_and(|window| witness_entry_slice_excluded(entry, current_text, window, live_at)) { continue; }
        commits.entry(entry.at).or_default().entry(target.key.clone()).or_default().push(entry.clone());
    }
}

fn witness_entry_slice_excluded(entry: &SignedEntry, current_text: bool, window: ValidSlice, live_at: Timestamp) -> bool {
    let (has_expiry, expiry) = match entry.payload.last_chunk::<8>() {
        Some(bytes) => (true, i64::from_be_bytes(*bytes)),
        None => (false, 0),
    };
    !ValidSlice::split(&entry.key).is_some_and(|(_, slice)| {
        derive_step::witness_slice_matches(current_text, entry.time, slice.from, slice.to, window.from, window.to)
    }) || derive_step::witness_entry_expired(has_expiry, expiry, live_at.0)
}

fn witness_section_window(
    valid: Option<rtdb_read::filter::ValidSelect>, moving_valid_time: bool,
) -> Option<ValidSlice> {
    valid.map(|valid| if moving_valid_time { rtdb_read::filter::ValidSelect::All } else { valid }.section_window())
}

fn witness_index_targets<'d>(
    defined: &'d Defined, generation: u64, after: TimedCut,
    footprint: &rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>,
) -> Vec<IndexTarget<'d, ColumnDef>> {
    let sections: BTreeSet<_> = footprint.sections().collect();
    index_targets(defined, generation, after.system_time.0).filter(|target| sections.contains(&target.key)).collect()
}

fn check_witness_committed_positions(events: &[&StoredEvent], after: TimedCut) -> Result<()> {
    if events.iter().filter(|event| crate::record_effect::event_after(event, after))
        .any(|event| !witness_event_position_valid(event, after.basis.position()))
    {
        return Err(rtdb_storage_encoding::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn witness_admitted_versions(events: &[&StoredEvent], access: RowAccess, label_column: Option<&str>) -> BTreeSet<VersionId> {
    events.iter().filter_map(|event| {
        let StoredOperation::Put(stored) = &event.operation else { return None };
        access.is_allowed().then(|| version_of(event))
    }).collect()
}

/// The instant at which a section of the footprint was read, `live_at` where it names none of its own.
fn witness_live_at(
    footprint: &rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>, section: &SectionKey, live_at: Timestamp,
) -> Timestamp {
    match footprint.live_at(section) {
        Some(at) => at,
        None => live_at,
    }
}

pub fn witness_commits(
    defined: &Defined, generation: u64, events: Vec<impl std::borrow::Borrow<StoredEvent>>, after: TimedCut,
    valid: Option<rtdb_read::filter::ValidSelect>, access: RowAccess, label_column: Option<&str>, footprint: &rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>,
) -> Result<BTreeMap<u64, IndexDelta>> {
    let events = events.iter().map(std::borrow::Borrow::borrow).collect::<Vec<_>>();
    let time = footprint.total_time();
    let live_at = time.map_or(after.system_time, |time| time.frame.live_at);
    let window = witness_section_window(valid, time.is_some_and(|time| time.frame.moving_valid_time));
    let committed = |event: &StoredEvent| crate::record_effect::event_after(event, after);
    check_witness_committed_positions(&events, after)?;
    let indexes = witness_index_targets(defined, generation, after, footprint);
    let admitted = witness_admitted_versions(&events, access, label_column);
    let delta = derive_events(&indexes, events.iter().copied(), |event| Ok(committed(event)), |event| retained_image(defined, generation, event))?;
    let mut commits = BTreeMap::<u64, IndexDelta>::new();
    for target in indexes {
        let target_live_at = witness_live_at(footprint, &target.key, live_at);
        collect_witness_target_commits(defined, &target, &delta, &admitted, window, target_live_at, &mut commits);
    }
    Ok(commits)
}

/// The retained put as the typed projection reads it, excluding rows from an earlier table generation.
fn retained_image(defined: &Defined, generation: u64, event: &StoredEvent) -> Result<Option<Image>> {
    match &event.operation {
        StoredOperation::Put(stored)
            if derive_step::retained_put_in_generation(true, rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored))) =>
        {
            image(defined, event, stored).map(Some)
        }
        _ => Ok(None),
    }
}

/// The typed store's [`SectionDerivation`] over the tables `definitions` defines at the read: what derives a file's
/// section of one of their indexes again where its stored one is missing or damaged, or where a staged
/// generation has none yet.
pub struct TypedDerivation {
    pub cut_time: Timestamp,
    pub definitions: std::sync::Arc<BTreeMap<TableName, Defined>>,
}

impl TypedDerivation {
    /// The sections maintained at this cut, including stages whose leases are still live.
    pub fn maintained_sections<'a>(&'a self, generation: impl Fn(&TableRef) -> u64 + 'a) -> impl Iterator<Item = SectionKey> + 'a {
        self.definitions.values().flat_map(move |defined| {
            let generation = generation(&defined.def.table.table_ref());
            maintained_keys(defined, generation, self.cut_time.0).map(|(.., key)| key)
        })
    }
}

impl SectionDerivation for TypedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        if occupancy::is_occupancy(key) { return occupancy_section(file); }
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let (_, defined) = typed_registry_entry(&self.definitions, &key.table).ok_or_else(missing)?;
        let target = index_targets(defined, key.generation, self.cut_time.0).find(|held| held.key == *key).ok_or_else(missing)?;
        derive_file(&target, file, histories, |event| retained_image(defined, key.generation, event))
    }
}

/// The generation models are held with the definition at the cut for repair and backfill.
pub struct RoutedDerivation {
    pub base: TypedDerivation,
    pub routers: Vec<CommittedRouter>,
}

impl SectionDerivation for RoutedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let Some(router) = self.routers.iter().find(|router| router.key == *key) else {
            return self.base.derive(key, file, histories);
        };
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let (_, defined) = typed_registry_entry(&self.base.definitions, &key.table).ok_or_else(missing)?;
        let target = router_target(defined, router, self.base.cut_time.0)?.ok_or_else(missing)?;
        derive_file(&target, file, histories, |event| retained_image(defined, key.generation, event))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_fold_persisted::index::derive::derive_event;
    use rtdb_index::derive::entry_row;
    use rtdb_text_epochs::epochs::CorpusDelta;
    use rtdb_index::ranked_sections::RankedSectionsAtPlace;
    use rtdb_index::section::{EraseMask, IndexRead, Section};
    use rtdb_read::query::Staged;
    use rtdb_typed_index::index_projection::{projection, section_key, section_keys};
    use rtdb_query::sections::text::{ScoredText, TextRead};
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    use rtdb_value::{time::Interval, timestamp::Timestamp};

    use super::*;
    use rtdb_schema::model::{ColumnDef, ColumnType, F64, IndexDef, IndexKind, TableDef, ValidTime, Value};
    use rtdb_read::filter::ordered_key::ordered_prefix;

    fn rank_text<'r>(
        text: &TextRead<'_>, partitions: &[(&BTreeSet<Vec<u8>>, IndexRead<'_>)],
        staged: &Staged, additions: impl Iterator<Item = &'r Row>,
    ) -> ScoredText<'r> {
        let sources: Vec<_> = partitions.iter().enumerate().flat_map(|(partition, (places, sections))| {
            places.iter().map(move |place| (partition, RankedSectionsAtPlace { place, sections: *sections }))
        }).collect();
        let corpus = text.combine_statistics(
            sources.iter().map(|(_, source)| text.statistics(source, staged)), additions, "part",
        );
        let mut hits = Vec::new();
        for (partition, source) in sources {
            hits.extend(text.score(&source, &corpus, staged, partition).unwrap());
        }
        text.finish(corpus, hits)
    }

    fn test_page(events: &[StoredEvent]) -> Arc<rtdb_fold_persisted::live::IndexBatch> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::live::IndexBatch;
        IndexBatch::copy_events(events, &Default::default(), &MemoryBudget::new(1 << 24)).unwrap()
    }

    fn parts() -> Defined {
        Defined::fresh(TableDef {
            table: TableName::new("app", "parts").unwrap(),
            columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        })
    }

    #[test]
    fn storage_names_borrow_registry_keys_in_typed_table_order() {
        let names = [("a", "z"), ("aa", "a"), ("aa", "b"), ("app", "parts"), ("rtdb", "bounds")];
        let user: Arc<BTreeMap<_, _>> = Arc::new(names.into_iter().map(|(schema, name)| {
            let mut def = parts();
            def.def.table = TableName::new(schema, name).unwrap();
            (def.def.table.clone(), def)
        }).collect());
        let owned = DefinitionsView::Owned(user.iter().map(|(name, def)| (name.clone(), Arc::new(def.clone()))).collect());
        let shared = DefinitionsView::Shared(DefinitionsMap::from_user(Arc::clone(&user)));
        for (name, def) in user.iter() {
            let table = name.table_ref();
            let (found, held) = typed_definition(&shared, &table).unwrap();
            assert!(std::ptr::eq(found, name));
            assert!(std::ptr::eq(held, def));
            let (registry_name, registry_def) = typed_registry_entry(&user, &table).unwrap();
            assert!(std::ptr::eq(registry_name, name));
            assert!(std::ptr::eq(registry_def, def));
            assert_eq!(typed_definition(&owned, &table), Some((name, def)));
        }
        let intrinsic = TableRef::new("rtdb", "bound_blocks");
        assert!(typed_definition(&shared, &intrinsic).is_some());
        assert!(typed_definition(&owned, &intrinsic).is_none());
        assert!(typed_table_key(cells::definitions_table_ref()).is_none());
        assert!(typed_table_key(&TableRef::new("public", "parts")).is_none());
        assert!(typed_definition(&shared, &TableRef::new("aa", "z")).is_none());
    }

    #[test]
    fn maintained_sections_use_the_generation_of_each_table() {
        let first = parts();
        let mut second = parts();
        second.def.table = TableName::new("app", "spares").unwrap();
        let expected = [section_key(&first.def, "by_part", 3).unwrap(), section_key(&second.def, "by_part", 7).unwrap()];
        let definitions = [first, second].into_iter().map(|defined| (defined.def.table.clone(), defined)).collect();
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: std::sync::Arc::new(definitions) };
        let keys = derivation.maintained_sections(|table| if table.table == "parts" { 3 } else { 7 });
        assert_eq!(keys.collect::<Vec<_>>(), expected);
    }

    /// An erase of versions writes no row, and its record is the only one that can take their ends out of the deadline index.
    #[test]
    fn an_erase_gives_up_the_ends_that_no_version_left_has() {
        let table = TableRef::new("app", "parts");
        let iid = Iid([1; 16]);
        let name = |version| VersionName { time: 10, version, ordinal: 0 };
        let mark = |version| EraseMark { time: Timestamp(10), version, ordinal: 0 };
        let ends = |held: &[(u64, i64)]| RowEnds {
            row_key: (!held.is_empty()).then(|| b"home/a".to_vec()),
            ends: held.iter().map(|&(version, at)| Ending { name: name(version), at }).collect(),
        };
        let changed = |erased: &[u64], before: &[(u64, i64)], after: &[(u64, i64)]| {
            let marks: Vec<_> = erased.iter().map(|&version| mark(version)).collect();
            let mut changes = BTreeMap::new();
            let (mut before, after) = (ends(before), ends(after));
            before.row_key = before.row_key.or(after.row_key);
            ExpiryChanges::beside(&mut changes, &[(&table, iid, marks.as_slice())]).move_row(&table, iid, before, &after.ends);
            changes.into_iter().map(|(deadline, armed)| (deadline.at_micros, armed)).collect::<Vec<_>>()
        };
        assert_eq!(changed(&[1], &[(1, 50)], &[(1, 50)]), [(50, false)], "the last version of the row");
        assert!(changed(&[1], &[(1, 50), (2, 50)], &[(1, 50), (2, 50)]).is_empty(), "another version has the same end");
        assert_eq!(changed(&[1], &[(1, 50), (2, 60)], &[(2, 60), (3, 70)]), [(50, false), (70, true)], "beside a change of the row");
        assert_eq!(changed(&[], &[], &[(1, 70)]), [(70, true)]);
        let before = ends(&[(1, 50)]);
        let address = before.row_key.as_ref().unwrap().as_ptr();
        let mut changes = BTreeMap::new();
        ExpiryChanges::beside(&mut changes, &[]).move_row(&table, iid, before, &[]);
        assert_eq!(changes.keys().next().unwrap().row.row_key.as_ptr(), address);
    }

    #[test]
    fn erased_rows_borrow_the_table_and_request_all_missing_histories_in_one_round() {
        struct Missing(std::cell::RefCell<Vec<Iid>>);
        impl RowHistories for Missing {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> { unreachable!() }
            fn standing(&self, _: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
                assert_eq!(from, Timestamp::MIN);
                self.0.borrow_mut().push(iid);
                if iid == Iid([1; 16]) {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::READ_SET_MISS, "Missing first history"));
                }
                Err(crate::errors::invalid_record())
            }
            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { unreachable!() }
            fn shown(&self, _: &ShownRead) -> Result<&Shown> { unreachable!() }
            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> { unreachable!() }
            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> { unreachable!() }
        }
        let store = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut defined = parts();
        defined.def.expires = true;
        let table = defined.def.table.table_ref();
        let definitions = DefinitionsView::Owned([(defined.def.table.clone(), Arc::new(defined))].into());
        let marks = [EraseMark { time: Timestamp(10), version: 1, ordinal: 0 }];
        let mut changed = BTreeMap::new();
        let mut expiries = ExpiryChanges::beside(&mut changed, &[
            (&table, Iid([3; 16]), &marks), (&table, Iid([1; 16]), &marks),
            (&table, Iid([2; 16]), &marks), (&table, Iid([3; 16]), &marks),
        ]);
        assert!(std::ptr::eq(*expiries.erased.keys().next().unwrap(), &table));
        expiries.move_row(&table, Iid([2; 16]), RowEnds::of(&[]), &[]);
        let histories = Missing(Default::default());
        let error = expiries.end_unwritten_rows(&definitions, &histories, &head, &head.meta).unwrap_err();
        assert!(error.code.is(&rtdb_fold_persisted::errors::READ_SET_MISS));
        assert_eq!(histories.0.into_inner(), [Iid([1; 16]), Iid([3; 16])]);
        assert!(changed.is_empty());
    }

    fn row(id: &[u8], part: &[u8]) -> Row {
        Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: id.to_vec() }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: [("part".to_owned(), Value::Binary(part.to_vec()))].into(),
        }
    }

    fn event(iid: u8, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), origin: None, entity_key: None,
            iid: Iid([iid; 16]), system_from: Timestamp(at * 10), commit_position: 0, valid_time: Interval::ALL, operation,
            recency: None,
        }
    }

    fn put(iid: u8, at: i64, version: &Row) -> StoredEvent {
        let mut stored = cells::cells(version).unwrap();
        stored.insert(ID.to_owned(), Stored::Binary(version.key()));
        event(iid, at, StoredOperation::Put(stored))
    }

    /// (Unrun.) The build of a vector index names the row that it cannot hold, and goes on once the row was put right.
    #[test]
    fn the_build_of_a_vector_index_stops_at_the_row_of_a_zero_vector() {
        use rtdb_schema::model::F32;
        let table = TableName::new("app", "docs").unwrap();
        let defined = Defined::fresh(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "vector".to_owned(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_vector".to_owned(), kind: IndexKind::Vector {
                column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default(),
            } }],
            valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        let derivation = TypedDerivation { cut_time: Timestamp(100), definitions: std::sync::Arc::new([(table, defined.clone())].into()) };
        let (_, _, key) = section_keys(&defined.def, 0).next().unwrap();
        let vector = |id: &[u8], components: Option<[f32; 2]>| Row {
            columns: components.map(|components| ("vector".to_owned(), Value::Vector(components.map(F32).to_vec()))).into_iter().collect(),
            ..row(id, b"")
        };
        let good = put(1, 1, &vector(b"a", Some([1.0, 0.0])));
        let zero = put(2, 2, &vector(b"b", Some([0.0, -0.0])));
        let none = put(3, 3, &vector(b"c", None));
        let mut histories: BTreeMap<Iid, Vec<StoredEvent>> =
            [&good, &zero, &none].into_iter().map(|event| (event.iid, vec![event.clone()])).collect();
        let file = [good.clone(), zero.clone(), none.clone()];
        let error = derivation.derive(&key, &file, &histories).unwrap_err();
        assert_eq!(error.code.name, rtdb_value::errors::VECTOR_ZERO_NORM.name);
        assert!(derivation.derive(&key, &[good], &histories).is_ok(), "only the rows of the file are to blame");
        assert!(derivation.derive(&key, &[none], &histories).is_ok(), "a row without a vector is no answer of a search");
        assert!(derivation.derive(&key, &[zero.clone()], &histories).is_err());
        histories.insert(zero.iid, vec![put(2, 4, &vector(b"b", Some([0.0, 1.0]))), zero]);
        assert!(derivation.derive(&key, &file, &histories).is_ok(), "a later version put the row right");
    }

    fn hits(sections: &[Section], cut: u64, part: &[u8]) -> Vec<Vec<u8>> {
        let mask = EraseMask::default();
        let range = ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap();
        IndexRead::new(sections, cut, &mask).scan(&range).into_iter()
            .map(|entry| entry_row(&entry.key, 1).unwrap()).collect()
    }

    #[test]
    fn retained_occupancy_keeps_the_same_start_at_apply_and_rebuild() {
        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        let mut stored = put(1, 1, &row(b"prior", b"p"));
        stored.valid_time = Interval::from_micros(17, 25).unwrap();
        let batch = test_page(std::slice::from_ref(&stored));
        let view = batch.view();
        let event = view.borrow_event(0).unwrap();
        let applied = columnar_occupancy(&defined, &event, Some(1)).unwrap();
        assert_eq!(occupancy::valid_from(&applied).unwrap(), 17);
        assert_eq!(occupancy_section(&[stored]).unwrap().entries(), &[applied]);
    }

    #[test]
    fn a_bad_unit_refuses_the_whole_posting_before_position_validation() {
        let version = version_of(&put(1, 1, &row(b"id", b"part")));
        for at in [Some(1), None] {
            let units = [Ok(b"u".as_slice()), Err(crate::errors::invalid_record()), Ok(b"v".as_slice())];
            let error = occupancy_with_units(b"p", version, at, 0, units.into_iter()).unwrap_err();
            assert_eq!(error.code, crate::errors::invalid_record().code);
        }
    }

    #[test]
    fn ordered_batches_keep_all_postings_and_only_the_final_deadline() -> Result<()> {
        struct Empty(std::cell::Cell<usize>);
        impl RowHistories for Empty {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> {
                self.0.set(self.0.get() + 1);
                Ok(&[])
            }
            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { unreachable!() }
            fn shown(&self, _: &ShownRead) -> Result<&Shown> { unreachable!() }
            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> { unreachable!() }
            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> { unreachable!() }
        }
        let store = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut defined = parts();
        defined.def.expires = true;
        let table = defined.def.table.table_ref();
        let targets = table_index_targets(&defined, &table, 0, 30, &[])?;
        let mut first = row(b"a", b"old");
        first.key.prefix = b"p\0q".to_vec();
        first.units = [b"u".to_vec(), b"v".to_vec()].into();
        first.expires = Some(60);
        let mut last = first.clone();
        last.columns.insert("part".into(), Value::Binary(b"new".to_vec()));
        last.expires = Some(90);
        let mut second = put(1, 3, &last);
        second.position.as_mut().unwrap().ordinal = 1;
        let deadline = |time| ExpiryDeadline::row(RowAddress { table: table.clone(), row_key: first.key() }, time);
        for (events, expected) in [
            (vec![put(1, 3, &first)], Some(60)),
            (vec![put(1, 3, &first), second], Some(90)),
            (vec![event(1, 3, StoredOperation::DELETE)], None),
        ] {
            let histories = Empty(std::cell::Cell::new(0));
            let (mut delta, mut changes) = (IndexDelta::new(), BTreeMap::new());
            let labels = derive_table_batch(
                &defined, &table, 0, 3, 30, &test_page(&events), &histories, head.snapshot(), None,
                false, true, &targets, &mut delta, &mut Some(ExpiryChanges::beside(&mut changes, &[])),
            )?;
            assert!(labels.is_empty());
            assert_eq!(histories.0.get(), 1);
            assert_eq!(changes, expected.into_iter().map(|time| (deadline(time), true)).collect::<BTreeMap<_, _>>());
            let postings = delta.remove(&occupancy::key(table.clone())).unwrap();
            let retained = events.iter().filter_map(|event| occupancy_posting(event, None).transpose()).collect::<Result<Vec<_>>>()?;
            assert_eq!(postings, retained);
            assert_eq!(delta, derive_rows(&defined, 0, Timestamp(30), events)?);
        }
        Ok(())
    }

    #[test]
    fn reservation_images_read_one_predecessor_and_leave_compact_batches_unexpanded() -> Result<()> {
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_storage_encoding::{coord::{Cut, Version}, ordered::StructFields, position::TransactionKey};

        #[derive(Default)]
        struct Prior {
            definition: Option<StoredEvent>,
            previous: Option<StoredEvent>,
            reads: std::cell::Cell<usize>,
        }
        impl RowHistories for Prior {
            fn believed(&self, _: &TableRef, iid: Iid, _: Timestamp) -> Result<&[StoredEvent]> {
                self.reads.set(self.reads.get() + 1);
                assert!(self.previous.as_ref().is_none_or(|event| event.iid == iid));
                Ok(self.previous.as_slice())
            }
            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { unreachable!() }
            fn shown(&self, _: &ShownRead) -> Result<&Shown> { unreachable!() }
            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> { unreachable!() }
            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> {
                Ok(self.definition.iter().map(std::slice::from_ref).collect())
            }
        }

        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
        let mut base = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]),
            &rtdb_unit_store::memory::writer(), rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let defined = parts();
        let table = defined.def.table.table_ref();
        let registry = cells::definitions_table_ref();
        let mut prior = Prior::default();
        let image = |part: &[u8]| {
            let mut item = row(b"a", part);
            item.key.prefix = b"p\0q".to_vec();
            item.units.insert(b"tenant".to_vec());
            item
        };
        let old = image(b"old");
        let current = image(b"current");
        let last = image(b"last");
        for (at, writes, expected) in [(1, vec![&old], vec![&old]), (2, vec![&current, &last], vec![&old, &current, &last])] {
            let cut = TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(10 * at as i64) };
            let key = TransactionKey { tx_id: TxId(at as i64), system_time: cut.system_time };
            let mut tx = TransactionBuffer::new(base.snapshot().clone(), key, Arc::clone(&memory))?;
            tx.put_byte_key_ref(registry, StructFields::from([
                (ID.into(), Stored::Binary(cells::definition_id(&defined.def.table))),
                (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
            ]), Interval::ALL)?;
            for written in writes {
                let StoredOperation::Put(fields) = put(1, at as i64, written).operation else { unreachable!() };
                tx.put_byte_key_ref(&table, fields, Interval::ALL)?;
            }
            let write = tx.stage()?;
            let changes = candidate_changes(&write, at, &prior, &base)?;
            let changed = changes.get(&defined.def.table).unwrap();
            assert_eq!(changed.wholesale, Some(Version(at)));
            assert_eq!(prior.reads.take(), 1);
            assert_eq!(changed.images.iter().map(|(at, row)| (*at, row)).collect::<Vec<_>>(),
                expected.into_iter().map(|row| (Version(at), row)).collect::<Vec<_>>());
            let data = staged_batch(&write, &table).unwrap();
            let definitions = staged_batch(&write, registry).unwrap();
            for batch in [data, definitions] {
                assert_eq!(batch.is_compact(), at == 2);
                assert_eq!(batch.resident_view().is_none(), batch.is_compact());
            }
            prior.previous = Some(data.read_event(0)?);
            prior.definition = Some(definitions.read_event(0)?);
            base = HeadState::new(
                base.snapshot().with_applied_group(&[&write])?, Arc::clone(base.catalog()), Arc::new(base.meta.advance(cut)?),
            );
        }
        Ok(())
    }

    #[test]
    fn retained_occupancy_materializes_the_filtered_fork_including_deleted_places() {
        let defined = parts();
        let key = occupancy::key(defined.def.table.table_ref());
        let mut ancestor = row(b"prior", b"p");
        ancestor.key.prefix = b"inherited".to_vec();
        let batch = test_page(&[put(1, 1, &ancestor), event(1, 2, StoredOperation::DELETE)]);
        let events = (0..batch.len()).map(|row| batch.view().borrow_event(row));
        let inherited = derive_fork_events(&defined, 0, Timestamp(20), events).unwrap().remove(&key).unwrap();
        let mut child = row(b"next", b"p");
        child.key.prefix = b"own".to_vec();
        let sections = [Section::new(inherited), occupancy_section(&[put(2, 4, &child)]).unwrap()];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 4, &mask);
        let places = occupancy::extents(&read, &occupancy::after(None), 0).map(|extent| extent.unwrap().place).collect::<Vec<_>>();
        assert_eq!(places, [b"inherited".to_vec(), b"own".to_vec()]);
    }

    #[test]
    fn a_row_s_versions_assert_their_entries_and_each_retracts_the_one_it_ends() {
        let defined = parts();
        let (first, second) = (row(b"r", b"a"), row(b"r", b"b"));
        let events = vec![put(1, 2, &second), put(1, 1, &first), put(2, 3, &row(b"s", b"a")), event(2, 4, StoredOperation::DELETE)];
        let derived = derive_rows(&defined, 0, Timestamp(10), events).unwrap();
        let (key, entries) = derived.into_iter().next().unwrap();
        assert_eq!(key, section_key(&defined.def, "by_part", 0).unwrap());
        let sections = [Section::new(entries)];
        assert_eq!(hits(&sections, 1, b"a"), [first.key()]);
        assert!(hits(&sections, 2, b"a").is_empty(), "the second version retracts the first's entry");
        assert_eq!(hits(&sections, 2, b"b"), [second.key()]);
        assert_eq!(hits(&sections, 3, b"a"), [row(b"s", b"a").key()]);
        assert!(hits(&sections, 4, b"a").is_empty(), "a delete retracts the entry of the version it ends");
    }

    #[test]
    fn a_file_s_section_derived_again_from_its_rows_and_their_histories_equals_the_one_written_at_apply() {
        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let (first, second, other) = (row(b"r", b"a"), row(b"r", b"b"), row(b"s", b"a"));
        let older = vec![put(1, 1, &first), put(2, 3, &other)];
        let newer = vec![put(1, 2, &second), event(2, 4, StoredOperation::DELETE)];
        let written = derive_rows(&defined, 0, Timestamp(10), [older.clone(), newer.clone()].concat()).unwrap().remove(&key).unwrap();
        let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
        for event in [older.clone(), newer.clone()].concat() { histories.entry(event.iid).or_default().insert(0, event); }
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: std::sync::Arc::new(BTreeMap::from([(defined.def.table.clone(), defined.clone())])) };
        let parts = [derivation.derive(&key, &older, &histories).unwrap(), derivation.derive(&key, &newer, &histories).unwrap()];
        assert_eq!(Section::new(parts.iter().flat_map(|part| part.entries().to_vec()).collect()), Section::new(written.clone()));
        assert!(parts[1].entries().iter().any(|entry| entry.sign == rtdb_index::section::Sign::Minus),
            "the newer file retracts the versions its events end, though they lie in the older file");
        for cut in 1..=4 {
            assert_eq!(hits(&parts, cut, b"a"), hits(&[Section::new(written.clone())], cut, b"a"));
        }
        let shortened = Section::new(parts[0].entries().iter()
            .filter(|entry| entry.version != version_of(&older[1])).cloned().collect());
        let readable = Section::decode(&shortened.encode()).unwrap();
        assert!(hits(&[readable, parts[1].clone()], 3, b"a").is_empty());
        assert_eq!(hits(&parts, 3, b"a"), [other.key()]);
        let mut missing = histories.clone();
        missing.remove(&older[1].iid);
        assert!(derivation.derive(&key, &older, &missing).is_err());
        let unknown = SectionKey { identity: [9; 32], ..key };
        assert!(derivation.derive(&unknown, &older, &histories).is_err(), "a key naming no index of the table derives nothing");
    }

    #[test]
    fn file_repair_preserves_slices_retracted_from_a_version_in_another_file() {
        use rtdb_index::section::ScanDirection;
        use rtdb_value::time::TemporalBounds;

        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let mut older = put(1, 1, &row(b"r", b"a"));
        older.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut newer = put(1, 2, &row(b"r", b"b"));
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let histories = BTreeMap::from([(older.iid, vec![newer.clone(), older.clone()])]);
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: std::sync::Arc::new(BTreeMap::from([(defined.def.table.clone(), defined)])) };
        let sections = [
            derivation.derive(&key, std::slice::from_ref(&older), &histories).unwrap(),
            derivation.derive(&key, std::slice::from_ref(&newer), &histories).unwrap(),
        ];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 2, &mask);
        let range = rtdb_storage_encoding::index_key::prefix_range(rtdb_storage_encoding::index_key::ordered_component(b"home"));
        let versions = |system_from, valid_from| {
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system_from, system_from + 1).unwrap(),
                valid_time: Interval::from_micros(valid_from, valid_from + 1).unwrap(),
            };
            read.entries_bitemporal(&range, ScanDirection::Forward, bounds, 20)
                .map(|entry| entry.version).collect::<Vec<_>>()
        };
        assert_eq!(versions(10, 15), [version_of(&older)]);
        assert_eq!(versions(20, 15), [version_of(&newer)]);
        assert_eq!(versions(20, 5), [version_of(&older)]);
        assert_eq!(versions(20, 25), [version_of(&older)]);
    }

    #[test]
    fn the_ordered_and_text_projections_are_maintained_with_distinct_keys() {
        let mut defined = parts();
        defined.def.indexes.push(IndexDef {
            name: "by_text".to_owned(),
            kind: IndexKind::Text { column: "part".to_owned(), analyzer: Default::default(), filter_fields: Vec::new() },
        });
        assert_eq!(section_keys(&defined.def, 7).map(|(name, ..)| name).collect::<Vec<_>>(), ["by_part", "by_text"]);
        assert_ne!(section_key(&defined.def, "by_text", 7), section_key(&defined.def, "by_part", 7));
        assert_eq!(section_key(&defined.def, "by_part", 7).unwrap().generation, 7);
    }

    #[test]
    fn a_staged_text_index_starts_its_epoch_before_activation() {
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        assert!(!declares_text(&defined, 20));
        assert!(text_targets(&defined, 7, 20).is_empty());
        assert!(begun_text_sections(None, &defined, 7, 20).is_empty());
        let mut staged = defined.clone();
        staged.staged.push(rtdb_schema::model::StagedIndex {
            index: IndexDef { name: "by_text".into(), kind: IndexKind::Text {
                column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
            } },
            added_columns: Vec::new(), target_expires: false, definition_digest: [1; 32],
            declared_at_micros: 10, declared_position: 3, ordinal: 1, seed: None,
        });
        assert!(declares_text(&staged, 20));
        let targets = text_targets(&staged, 7, 20);
        assert_eq!(targets.len(), 1);
        let target = &targets[0];
        let begun = begun_text_sections(Some(&defined), &staged, 7, 20);
        assert!(begun.contains(&target.key));
        let names = statistics_names(&target.key, &target.projection);
        let all: BTreeMap<_, _> = names.iter().cloned().map(|name| (name, ())).collect();
        assert_eq!(recorded_name(&target.key, &target.projection, &all).as_ref(), Some(&target.key));
        let others: BTreeMap<_, _> = names.iter().skip(1).cloned().map(|name| (name, ())).collect();
        assert_eq!(recorded_name(&target.key, &target.projection, &others).as_ref(), names.get(1));
        let mut active = defined;
        active.def = staged.activated_definition().unwrap();
        assert!(declares_text(&active, 30));
        assert_eq!(text_targets(&active, 7, 30)[0].key, target.key);
        assert!(begun_text_sections(Some(&staged), &active, 7, 30).is_empty());
    }

    #[test]
    fn total_retractions_preserve_the_valid_fragments_and_respect_expiry_and_erase() {
        use rtdb_read::filter::ValidSelect;
        use rtdb_index::total;

        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        defined.def.expires = true;
        defined.def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Total { group_by: vec!["part".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, };
        let mut original = row(b"a", b"one");
        original.columns.insert("amount".into(), Value::Int64(7));
        let mut overwrite = original.clone();
        overwrite.columns.insert("amount".into(), Value::Int64(11));
        overwrite.expires = Some(25);
        let mut before = put(1, 1, &original);
        before.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut after = put(1, 2, &overwrite);
        after.valid_time = Interval::from_micros(10, 20).unwrap();
        let erased = EraseMask::new([version_of(&before)]);
        let mask = EraseMask::default();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![before, after]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let ranges = [ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()];
        let total = |cut, valid: ValidSelect, now, mask| {
            total::answer(&IndexRead::new(&sections, cut, mask), &ranges, valid.section_window(), now, 1, total::Overflow::Refuse).unwrap()
        };
        assert_eq!(total(1, ValidSelect::All, 10, &mask), total::Total { count: 1, sums: vec![7] });
        assert_eq!(total(2, ValidSelect::All, 20, &mask), total::Total { count: 3, sums: vec![25] });
        assert_eq!(total(2, ValidSelect::At(15), 20, &mask), total::Total { count: 1, sums: vec![11] });
        assert_eq!(total(2, ValidSelect::All, 25, &mask), total::Total { count: 2, sums: vec![14] });
        assert_eq!(total(2, ValidSelect::All, 20, &erased), total::Total { count: 1, sums: vec![11] });
    }

    #[test]
    fn typed_text_replays_the_ordered_source_transition_under_an_ahead_erase_mask() -> Result<()> {
        use rtdb_fold_core::erasure::EraseMark;
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_storage_encoding::{coord::{Cut, Version}, schema::Framed};

        struct Histories { definition: StoredEvent, previous: Option<StoredEvent> }

        impl RowHistories for Histories {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> { Ok(self.previous.as_slice()) }

            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { Ok(self.previous.as_slice()) }

            fn shown(&self, _: &ShownRead) -> Result<&Shown> { panic!("a replay reads no labels") }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> {
                panic!("an already seeded place has no bootstrap read")
            }

            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> {
                Ok(vec![std::slice::from_ref(&self.definition)])
            }

        }

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(2, 20);
        let now = cut(3, 30);
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let target = index_targets(&defined, 0, now.system_time.0).next().unwrap();
        let key = target.key.clone();
        let table = key.table.clone();
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let base = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]).advance(before)?, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let image = |text| {
            let mut row = row(b"a", b"");
            row.columns.insert("part".into(), Value::Utf8(text));
            row
        };
        let mut buf = TransactionBuffer::new(
            base.snapshot().clone(),
            rtdb_storage_encoding::position::TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(now.basis.position() as i64), system_time: now.system_time },
            memory,
        )?;
        let StoredOperation::Put(stored) = put(1, 3, &image("one two three four".into())).operation else { unreachable!() };
        buf.put_byte_key(table.clone(), stored, Interval::ALL)?;
        let write = buf.stage()?;
        let event_now = write.tables()[&table].batch().unwrap().view().read_event(0)?;
        let mut previous = put(1, 1, &image("zero".into()));
        previous.iid = event_now.iid;
        let checkpoint = place_corpus(
            &defined, &target, b"home", before, [vec![previous.clone()]], base.snapshot().lineage_erasures(), base.snapshot(), None,
        )?;
        let mut base_meta = (**base.meta).clone();
        base_meta.install_text_epochs(key.clone(), b"home".to_vec(), checkpoint);
        let base = base.with_meta(Arc::new(base_meta));
        let definition = event(2, 1, StoredOperation::Put(rtdb_storage_encoding::ordered::StructFields::from([
            (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
        ])));
        let histories = Histories { definition: definition.clone(), previous: Some(previous.clone()) };
        let mut captured = TextWriteProjections::new();
        let mut sql = SqlTextWriteProjections::new();
        let mut retiring = TextEraseSources::new();
        let mut decided = base.meta.advance(now)?;
        derive_write(&write, 3, &histories, &base, &mut decided, &[], None, TextPublication::Author {
            writes: &mut captured, sql: &mut sql, erases: &mut retiring, due: &mut DueRoom::beside(&[]),
        }, None)?;
        let encoded = Framed::encode(&TextWriteUpdates::new(now, captured, sql)?)?;
        let evidence = encoded.decode()?;

        let mut masks = LineageErasures::default();
        masks.erase_version(&table, previous.iid, EraseMark { time: previous.system_from, version: previous.header().version().transaction_version().0, ordinal: previous.header().ordinal() }, (Timestamp(40), 0));
        let masked = base.with_lineage_erasures(Arc::new(masks));
        let mut replayed = masked.meta.advance(now)?;
        let missing = Histories { definition, previous: None };
        derive_write(&write, 3, &missing, &masked, &mut replayed, &[], None, TextPublication::Replay(&evidence), None)?;
        let stats = |head: &rtdb_fold_persisted::history::DbHead| {
            head.text_epochs(&key, b"home").unwrap().statistics(Version(3), &[]).unwrap()
        };
        assert_eq!(stats(&decided), stats(&replayed));
        let (_, updated) = stats(&replayed);
        assert_eq!((updated.documents, updated.length), (1, 4));
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, the double count (#2): an owner that holds a partial of a place, and no set, folds a write's deltas
    /// into its partial and never seeds a set from its own rows: `place_rows` is never read. GUESSED fixtures (unrun): the
    /// partial is installed directly, as a receiver of moved rows holds one after a delete of a moved row.
    #[test]
    fn a_shared_place_s_write_folds_into_the_owner_s_partial_and_recounts_nothing() -> Result<()> {
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_storage_encoding::coord::{Cut, Version};

        struct Histories { definition: StoredEvent }

        impl RowHistories for Histories {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> { Ok(&[]) }

            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { Ok(&[]) }

            fn shown(&self, _: &ShownRead) -> Result<&Shown> { panic!("a put takes no row whole") }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> {
                panic!("an owner of a shared place never recounts its rows")
            }

            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> {
                Ok(vec![std::slice::from_ref(&self.definition)])
            }

        }

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(2, 20);
        let now = cut(3, 30);
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let target = index_targets(&defined, 0, now.system_time.0).next().unwrap();
        let key = target.key.clone();
        let table = key.table.clone();
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut genesis = rtdb_fold_persisted::history::DbHead::genesis([1; 16]).advance(before)?;
        // The receiver's partial after a delete of a moved row the giver still counts: one document below zero.
        let moved = rtdb_index::projection::VersionId { iid: [9; 16], system_from: 1, version: 0, ordinal: 1 };
        let retracted = (None, PartitionDelta {
            corpus: CorpusDelta { documents: -1, length: -2, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        genesis.fold_text_partial(&key, b"home", Version(2), &BTreeMap::from([(moved, retracted)]))?;
        let base = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), genesis, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let mut image = row(b"a", b"");
        image.columns.insert("part".into(), Value::Utf8("one two".into()));
        let mut buf = TransactionBuffer::new(
            base.snapshot().clone(),
            rtdb_storage_encoding::position::TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(now.basis.position() as i64), system_time: now.system_time },
            memory,
        )?;
        let StoredOperation::Put(stored) = put(1, 3, &image).operation else { unreachable!() };
        buf.put_byte_key(table.clone(), stored, Interval::ALL)?;
        let write = buf.stage()?;
        let definition = event(2, 1, StoredOperation::Put(rtdb_storage_encoding::ordered::StructFields::from([
            (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
        ])));
        let mut decided = base.meta.advance(now)?;
        derive_write(&write, 3, &Histories { definition }, &base, &mut decided, &[], None, TextPublication::Derived, None)?;
        // Guessed fixture (unrun): the owner's share is read only as the sum of its partials, never one partial on its own.
        assert!(decided.holds_text_partials(&key, b"home"), "the owner keeps the place as partials");
        let sum = decided.text_partial_sum(&key, b"home")?;
        assert_eq!(sum.values().map(|delta| delta.corpus.documents).sum::<i128>(), 0, "the new row's +1 folds into the partial beside the moved row's -1");
        assert!(decided.text_epochs(&key, b"home").is_none(), "no set is seeded from the owner's rows");
        Ok(())
    }

    #[test]
    fn text_epoch_rebuild_excludes_the_erased_version_and_its_terms() {
        use rtdb_storage_encoding::coord::{Cut, Version};
        use rtdb_value::timestamp::Timestamp;

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let row_with = |id: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let erased = put(1, 1, &row_with(b"first", "private"));
        let kept = put(2, 2, &row_with(b"second", "public"));
        let target = index_targets(&defined, 0, 10).next().unwrap();
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(budget), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let snapshot = head.snapshot();
        let terms = [b"private".as_slice(), b"public".as_slice()].map(|term| {
            snapshot.lineage_keys().text_statistics_term(&target.key.identity, b"home", term)
        });
        let mut masks = LineageErasures::default();
        masks.erase_version(&target.key.table, erased.iid, rtdb_fold_core::erasure::EraseMark {
            time: erased.system_from, version: erased.header().version().transaction_version().0, ordinal: erased.header().ordinal(),
        }, (Timestamp(30), 3));
        let histories = [vec![erased], vec![kept]];
        let rebuilt = place_corpus(&defined, &target, b"home", TimedCut {
            basis: Cut::new([1; 16], 3), system_time: Timestamp(30),
        }, histories, &masks, snapshot, None).unwrap();
        assert!(rebuilt.select(Version(2), 0, Some([None]), &terms, 1).unwrap().is_none());
        let selection = rebuilt.select(Version(3), 0, Some([None]), &terms, 1).unwrap().unwrap();
        assert_eq!(selection.statistics.documents, 1);
        assert_eq!(selection.rare, vec![rtdb_text_epochs::epochs::RareTerm::Exact; 2]);
    }

    #[test]
    fn text_retractions_respect_valid_slices_expiry_and_erase_masks() {
        use rtdb_read::{filter::ValidSelect, query::Staged};
        use rtdb_schema::model::TextAnalyzer;
        use rtdb_query::sections::text::{Document, TextRead};

        let mut defined = parts();
        let analyzer = TextAnalyzer::try_from("english_stop".to_owned()).unwrap();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() };
        defined.def.valid_mode = (true).into();
        defined.def.expires = true;
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("The foxes run".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("Owls wait".to_owned()));
        update.expires = Some(25);
        let older = put(1, 1, &original);
        let mut newer = put(1, 2, &update);
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![newer, older.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let places = [b"home".to_vec()].into();
        let staged = Staged::default();
        let hits = |cut, valid, now, query, mask: &EraseMask| {
            let text = TextRead::new(analyzer, query, &ValidSelect::At(valid), now).unwrap();
            rank_text(&text, &[(&places, IndexRead::new(&sections, cut, mask))], &staged, staged.additions(now)).into_ordered()
        };
        let unmasked = EraseMask::default();
        assert!(matches!(hits(1, 15, 20, "FOX", &unmasked)[0].document, Document::Stored { version, partition: 0, .. } if version == version_of(&older)));
        assert!(hits(2, 15, 20, "fox", &unmasked).is_empty());
        assert_eq!(hits(2, 5, 20, "fox", &unmasked).len(), 1);
        assert_eq!(hits(2, 15, 24, "owl", &unmasked).len(), 1);
        assert!(hits(2, 15, 25, "owl", &unmasked).is_empty());
        assert!(hits(2, 5, 25, "fox", &EraseMask::new([version_of(&older)])).is_empty());
    }

    #[test]
    fn text_slice_sections_match_primary_winners_through_repair_and_compaction() {
        use rtdb_index::section::{Sign, ValidSlice};
        use rtdb_storage_encoding::index_key::{ordered_component, prefix_range};
        use rtdb_schema::model::TextAnalyzer;

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer: TextAnalyzer::default(), filter_fields: Vec::new() };
        defined.def.valid_mode = (true).into();
        defined.def.expires = true;
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("fox".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("owl".to_owned()));
        update.expires = Some(40);
        let mut older = put(1, 1, &original);
        older.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut newer = put(1, 2, &update);
        newer.system_from = older.system_from;
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let mut trim = event(1, 3, StoredOperation::DELETE);
        trim.valid_time = Interval::from_micros(5, 15).unwrap();

        let history = vec![trim, newer, older];
        let (first, replacement) = (version_of(&history[2]), version_of(&history[1]));
        let targets = index_targets(&defined, 0, 30).collect::<Vec<_>>();
        let mut held = Vec::new();
        let mut applied = IndexDelta::new();
        for event in history.iter().rev() {
            let source = version_of(event);
            let put = retained_image(&defined, 0, event).unwrap();
            derive_event(&mut held, event, put, Some((source.version, source.system_from)), &targets, &mut applied);
        }
        let applied = Section::new(applied.remove(&key).unwrap());
        let retained = derive_rows(&defined, 0, Timestamp(30), history.clone()).unwrap().remove(&key).unwrap();
        assert_eq!(applied.encode(), Section::new(retained).encode());
        let histories = BTreeMap::from([(history[0].iid, history.clone())]);
        let derivation = TypedDerivation { cut_time: Timestamp(30), definitions: std::sync::Arc::new(BTreeMap::from([(defined.def.table.clone(), defined)])) };
        let repaired = history.iter().map(|event| {
            derivation.derive(&key, std::slice::from_ref(event), &histories).unwrap()
        }).collect::<Vec<_>>();
        let repaired_bytes = Section::new(repaired.iter().flat_map(|run| run.entries().iter().cloned()).collect()).encode();
        assert_eq!(applied.encode(), repaired_bytes);

        let mask = EraseMask::default();
        let first_only = BTreeSet::from([first]);
        let window = ValidSlice { from: 0, to: 30 };
        let mut prefix = ordered_component(b"home");
        prefix.push(rtdb_index::projection::TEXT_DOCUMENT);
        let range = prefix_range(prefix);
        let selected = |sections: &[Section], cut, now, admitted: Option<&BTreeSet<VersionId>>| {
            let read = IndexRead::new(sections, cut, &mask).with_admitted_versions(admitted);
            let mut slices = read.scan_valid_slices(&range, window, now).map(|entry| {
                let (_, slice) = ValidSlice::split(&entry.key).unwrap();
                (slice.from, slice.to, entry.version)
            }).collect::<Vec<_>>();
            slices.sort_unstable();
            slices
        };
        let after_trim = vec![(0, 5, first), (15, 20, replacement), (20, 30, first)];
        for (cut, now, admitted, expected) in [
            (0, 39, None, Vec::new()),
            (1, 39, None, vec![(0, 30, first)]),
            (2, 39, None, vec![(0, 10, first), (10, 20, replacement), (20, 30, first)]),
            (2, 40, None, vec![(0, 10, first), (20, 30, first)]),
            (2, 39, Some(&first_only), vec![(0, 10, first), (20, 30, first)]),
            (3, 39, None, after_trim.clone()),
        ] {
            assert_eq!(selected(std::slice::from_ref(&applied), cut, now, admitted), expected);
            assert_eq!(selected(&repaired, cut, now, admitted), expected);
        }
        let merged = Section::merge(repaired.iter().cloned(), 30).unwrap();
        assert!(merged.entries().iter().all(|entry| entry.sign == Sign::Plus));
        assert_eq!(selected(std::slice::from_ref(&merged), 3, 39, None), after_trim);
    }

    #[test]
    fn repaired_rankings_share_the_split_source_across_gaps_and_hidden_replacements() {
        use rtdb_query::sections::query::RankQuery;
        use rtdb_read::{
            filter::{Predicate, ValidSelect},
            query::{Answer, Nearness, Projection, Query, Shape, SpatialArea},
        };
        use rtdb_budget::workspace::Workspace;
        use rtdb_schema::model::{F32, TextAnalyzer};
        use rtdb_query::sections::query::SpatialProbe;

        let mut defined = parts();
        defined.def.valid_mode = true.into();
        defined.def.expires = true;
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.columns.extend([
            ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None },
            ColumnDef { name: "p".into(), ty: ColumnType::Point, nullable: true, backfill: None },
        ]);
        let analyzer = TextAnalyzer::default();
        defined.def.indexes = vec![
            IndexDef { name: "text".into(), kind: IndexKind::Text { column: "part".into(), analyzer, filter_fields: vec![] } },
            IndexDef { name: "cos".into(), kind: IndexKind::Vector {
                column: "v".into(), filter_fields: vec![], recall: None, model: None,
                router: rtdb_index::projection::RouterScheme::LearnedPerPartition,
            } },
            IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "p".into(), filter_fields: vec![] } },
        ];
        let sample = |id: &[u8], x, lon, expires| {
            let mut row = row(id, b"");
            row.columns.insert("part".into(), Value::Utf8("fox".into()));
            row.columns.insert("v".into(), Value::Vector(vec![F32(x), F32(1.0)]));
            row.columns.insert("p".into(), Value::Point { lon: F64(lon), lat: F64(0.0) });
            row.expires = expires;
            row
        };
        let old = sample(b"a", -1.0, 0.0, None);
        let peer = sample(b"b", 0.0, 179.99, None);
        let new = sample(b"a", 1.0, -179.99, Some(60));
        let mut history = vec![put(1, 1, &old), event(1, 2, StoredOperation::DELETE),
            event(1, 3, StoredOperation::DELETE), put(1, 4, &new)];
        for (event, (lo, hi)) in history.iter_mut().zip([(0, 50), (10, 15), (30, 35), (5, 40)]) {
            event.valid_time = Interval::from_micros(lo, hi).unwrap();
        }
        let other = put(2, 1, &peer);
        let (first, last, second) = (version_of(&history[0]), version_of(&history[3]), version_of(&other));
        history.reverse();
        let histories = BTreeMap::from([(other.iid, vec![other.clone()]), (history[0].iid, history)]);
        let derivation = TypedDerivation { cut_time: Timestamp(50), definitions: std::sync::Arc::new(BTreeMap::from([(defined.def.table.clone(), defined.clone())])) };
        let repair = |name| {
            let key = section_key(&defined.def, name, 0).unwrap();
            histories.values().flatten().map(|event| {
                derivation.derive(&key, std::slice::from_ref(event), &histories).unwrap()
            }).collect::<Vec<_>>()
        };
        let (text, vectors, points) = (repair("text"), repair("cos"), repair("geo"));
        let places = BTreeSet::from([b"home".to_vec()]);
        let restricted = BTreeSet::from([first, second]);
        let clear = EraseMask::default();
        let erased = EraseMask::new([last]);
        for (at, instant, now, mask, admission, winner) in [
            (3, 20, 50, &clear, None, Some(first)),
            (4, 4, 50, &clear, None, Some(first)),
            (4, 5, 50, &clear, None, Some(last)),
            (4, 20, 50, &clear, None, Some(last)),
            (4, 39, 50, &clear, None, Some(last)),
            (4, 40, 50, &clear, None, Some(first)),
            (4, 20, 60, &clear, None, None),
            (4, 20, 50, &clear, Some(&restricted), None),
            (4, 20, 50, &erased, None, None),
        ] {
            let valid = ValidSelect::At(instant);
            let staged = Staged::default();
            let read = TextRead::new(analyzer, "fox", &valid, now).unwrap();
            let hits = rank_text(&read, &[(&places, IndexRead::new(&text, at, mask).with_admitted_versions(admission))],
                &staged, staged.additions(now)).into_ordered();
            let expected = winner.into_iter().chain([second]).collect::<Vec<_>>();
            assert_eq!(hits.iter().map(|hit| match hit.document {
                rtdb_query::sections::text::Document::Stored { version, .. } => version,
                _ => unreachable!(),
            }).collect::<Vec<_>>(), expected);
            assert!(hits.iter().all(|hit| hit.score == hits[0].score));

            let query = |shape| Query {
                predicate: Predicate { table: defined.def.table.clone(), partition_in: places.clone(), partition_prefixes: Default::default(), valid, filter: None },
                shape, staged: Staged::default(), section_after: None,
            };
            let nearest = query(Shape::Vector {
                index: "cos".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
                project: Projection::All, limit: 1, after: None, within: None,
            });
            let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], at), system_time: Timestamp(now) };
            let (plan, mut rank) = nearest.vector_rank::<()>(&defined.def, cut, [0; 32]).unwrap();
            let source = RankedSectionsAtPlace { place: b"home", sections: IndexRead::new(&vectors, at, mask).with_admitted_versions(admission) };
            let mut budget = Workspace::unlimited();
            for candidate in plan.score(&source) {
                let version = candidate.unwrap().version;
                let row = if version == first { &old } else if version == last { &new } else { &peer };
                rank.add(row, &(), None, &mut budget).unwrap();
            }
            let Answer::Nearest { page, .. } = rank.finish().unwrap() else { unreachable!() };
            let best = if winner == Some(last) { &new } else { &peer };
            assert_eq!(page.rows[0].0.0.key.suffix, best.key.suffix);
            assert_eq!(page.resume.is_some(), winner.is_some());

            let region = query(Shape::Spatial {
                index: "geo".into(), project: Projection::All, limit: 1, after: None,
                area: SpatialArea::Within { west: F64(179.9), east: F64(-179.9), south: F64(-0.1), north: F64(0.1) },
            });
            let mut probe = SpatialProbe::new(&defined.def, &region).unwrap();
            probe.cover();
            let sections = IndexRead::new(&points, at, mask).with_admitted_versions(admission);
            let found: BTreeSet<_> = probe.ranges(b"home").flat_map(|range| probe.entries(&sections, &range, now))
                .map(|entry| entry.version).collect();
            assert!(found.contains(&second));
            assert_eq!(found.contains(&last), winner == Some(last));
            assert!(probe.row_score(&old).unwrap().is_none());
        }
    }

    #[test]
    fn text_combines_partition_statistics_before_ranking_any_postings() {
        use rtdb_read::{filter::{Column, Compare, Filter, ValidSelect}, query::Staged};
        use rtdb_schema::model::TextAnalyzer;
        use rtdb_query::sections::text::{Document, TextRead};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        let fields = vec!["part".to_owned()];
        let uncovered = IndexDef {
            name: "by_part".to_owned(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() },
        };
        let covered = IndexDef {
            name: uncovered.name.clone(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: fields.clone() },
        };
        assert_ne!(projection(&defined.def, &uncovered, &[]).unwrap().identity(), projection(&defined.def, &covered, &[]).unwrap().identity());
        defined.def.indexes[0] = covered;
        let doc = |iid, id: &[u8], place: &[u8], text: &str| {
            let mut document = row(id, b"");
            document.key.prefix = place.to_vec();
            document.columns.insert("part".to_owned(), Value::Utf8(text.to_owned()));
            put(iid, 1, &document)
        };
        let left = doc(1, b"a", b"left", "fox");
        let right = doc(2, b"b", b"right", "fox owl");
        let corpus = doc(3, b"c", b"right", "owl owl owl");
        let derive = |events| {
            let entries = derive_rows(&defined, 0, Timestamp(10), events).unwrap().into_values().next().unwrap();
            Section::new(entries)
        };
        let left_sections = [derive(vec![left.clone()])];
        let right_sections = [derive(vec![right.clone(), corpus.clone(), event(3, 2, StoredOperation::DELETE)])];
        let joined = [left_sections[0].clone(), right_sections[0].clone()];
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let left_places = [b"left".to_vec()].into();
        let right_places = [b"right".to_vec()].into();
        let both_places = [b"left".to_vec(), b"right".to_vec()].into();
        let staged = Staged::default();
        let mask = EraseMask::default();
        for cut in [1, 2] {
            use rtdb_index::ranked_sections::RankedSectionsAtPlace;

            let left_source = RankedSectionsAtPlace { place: b"left", sections: IndexRead::new(&left_sections, cut, &mask) };
            let right_source = RankedSectionsAtPlace { place: b"right", sections: IndexRead::new(&right_sections, cut, &mask) };
            let left_statistics = text.statistics(&left_source, &staged);
            let right_statistics = text.statistics(&right_source, &staged);
            assert_eq!(left_statistics.documents, 1);
            assert_eq!(right_statistics.documents, if cut == 1 { 2 } else { 1 });
            assert_eq!(right_statistics.frequencies, [1]);
            let statistics = text.combine_statistics([left_statistics, right_statistics], staged.additions(10), "part");
            let mut scored = text.score(&left_source, &statistics, &staged, 0).unwrap();
            scored.extend(text.score(&right_source, &statistics, &staged, 1).unwrap());
            let hits = text.finish(statistics, scored).into_ordered();
            let single = rank_text(&text, &[(&both_places, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10)).into_ordered();
            assert!(matches!(hits[0].document, Document::Stored { version, partition: 0, .. } if version == version_of(&left)));
            assert!(matches!(hits[1].document, Document::Stored { version, partition: 1, .. } if version == version_of(&right)));
            assert_eq!(hits.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>(),
                single.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>());
            let (n, avg) = if cut == 1 { (3.0_f64, 2.0) } else { (2.0, 1.5) };
            let expected = (1.0 + (n - 2.0 + 0.5) / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / avg));
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
            let filter = Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Utf8("fox".into()) };
            let filtered = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap().with_filter(&fields, Some(&filter));
            let filtered = rank_text(&filtered, &[(&both_places, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10)).into_ordered();
            assert_eq!(filtered.len(), 1);
            assert!(matches!(filtered[0].document, Document::Stored { version, .. } if version == version_of(&left)));
            assert_eq!(filtered[0].score, hits[0].score);
        }
        let admitted = [version_of(&right)].into();
        for valid in [ValidSelect::All, ValidSelect::At(0)] {
            let text = TextRead::new(analyzer, "fox", &valid, 10).unwrap();
            let hits = rank_text(&text, &[
                (&left_places, IndexRead::new(&left_sections, 1, &mask)),
                (&right_places, IndexRead::new(&right_sections, 1, &mask).with_admitted_versions(Some(&admitted))),
            ], &staged, staged.additions(10)).into_ordered();
            let expected = (1.0_f64 + 0.5 / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 1.5));
            assert_eq!(hits.len(), 2);
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
        }
    }

    #[test]
    fn learned_router_sections_share_signed_replay_and_repair_at_one_place() {
        use rtdb_index::{generation::{RouterGeneration, RouterScope, router_section_identity}, router::RouterModel};
        use rtdb_storage_encoding::coord::Version;
        use rtdb_schema::model::F32;

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPartition };
        let projection = section_key(&defined.def, "by_part", 0).unwrap();
        let scope = RouterScope {
            table: projection.table.clone(), projection: projection.identity, table_generation: 0, place: b"home".to_vec(),
        };
        let training: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let model = RouterModel::train(2, &training.iter().map(|point| point.as_slice()).collect::<Vec<_>>()).unwrap().unwrap();
        let key = SectionKey { identity: router_section_identity(Iid([4; 16])), ..projection };
        let router = CommittedRouter { generation: RouterGeneration::staged(scope, Version(8)), model, calibration: None, calibrated_in: None, lifecycle_time: Timestamp(8), key: key.clone() };
        let vector = |id, place: &[u8], side| {
            let mut row = row(id, b"");
            row.key.prefix = place.to_vec();
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(side)]));
            row
        };
        let old = put(1, 1, &vector(b"a", b"home", -40.0));
        let new = put(1, 2, &vector(b"a", b"home", 40.0));
        let elsewhere = put(2, 1, &vector(b"b", b"annex", 50.0));
        let target = router_target(&defined, &router, 10).unwrap().unwrap();
        let events = vec![new.clone(), old.clone(), elsewhere.clone()];
        let signed = derive_events(&[target], &events, |_| Ok(true), |event| retained_image(&defined, 0, event)).unwrap();
        assert_eq!(signed[&key].len(), 3);
        assert!(signed[&key].iter().any(|entry| entry.version == version_of(&old) && entry.sign == Sign::Minus));
        assert!(signed[&key].iter().all(|entry| entry.key.starts_with(&rtdb_index::projection::vector_generation_prefix(b"home", 8))));
        let histories = BTreeMap::from([(old.iid, vec![new, old]), (elsewhere.iid, vec![elsewhere])]);
        let derivation = RoutedDerivation { base: TypedDerivation { cut_time: Timestamp(10), definitions: std::sync::Arc::new(BTreeMap::from([(defined.def.table.clone(), defined)])) }, routers: vec![router] };
        assert_eq!(derivation.derive(&key, &events, &histories).unwrap(), Section::new(signed[&key].clone()));
    }

    #[test]
    fn vector_entries_apply_the_covered_filter_at_each_cut_before_hydration() {
        use rtdb_read::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, query::{Projection, Query, Shape, Staged}};
        use rtdb_schema::model::F32;
        use rtdb_query::sections::query::RankQuery;

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: vec!["part".into()], recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPartition };
        let row_with_vector = |id, part| {
            let mut row = row(id, part);
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(0.0)]));
            row
        };
        let first = put(1, 1, &row_with_vector(b"first", b"match"));
        let moved = put(1, 2, &row_with_vector(b"first", b"other"));
        let second = put(2, 1, &row_with_vector(b"second", b"match"));
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![first.clone(), moved, second.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let query = Query {
            predicate: Predicate {
                table: defined.def.table.clone(), partition_in: [b"home".to_vec()].into(),
                partition_prefixes: Default::default(), valid: ValidSelect::All,
                filter: Some(Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Binary(b"match".to_vec()) }),
            },
            shape: Shape::Vector { index: "by_part".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 0, after: None, within: None },
            staged: Staged::default(),
            section_after: None,
        };
        let cut = rtdb_storage_encoding::coord::TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let (plan, _) = query.vector_rank::<()>(&defined.def, cut, [0; 32]).unwrap();
        let versions = |at, mask: &EraseMask| {
            let source = rtdb_index::ranked_sections::RankedSectionsAtPlace { place: b"home", sections: IndexRead::new(&sections, at, mask) };
            let statistics = plan.statistics(&source).unwrap();
            let versions = plan.score(&source).map(|entry| entry.unwrap().version).collect::<Vec<_>>();
            assert_eq!(statistics.covered_candidates, versions.len());
            versions
        };
        let mut mask = EraseMask::default();
        assert_eq!(versions(1, &mask), [version_of(&first), version_of(&second)]);
        assert_eq!(versions(2, &mask), [version_of(&second)]);
        mask.extend([version_of(&second)]);
        assert!(versions(2, &mask).is_empty());
    }

    #[test]
    fn a_staged_vector_keeps_its_identity_and_backfilled_entries_at_activation() {
        use rtdb_schema::model::{F32, StagedIndex};

        let mut staged = parts();
        staged.def.indexes.clear();
        let index = IndexDef {
            name: "by_embedding".into(),
            kind: IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPartition },
        };
        let column = ColumnDef {
            name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false,
            backfill: Some(Value::Vector(vec![F32(1.0), F32(0.0)])),
        };
        staged.staged.push(StagedIndex { index: index.clone(), added_columns: vec![column.clone()], target_expires: false, definition_digest: [1; 32], ordinal: 0, declared_position: 3, declared_at_micros: 11, seed: None });
        let mut active = staged.clone();
        active.staged.clear();
        active.added.insert(column.name.clone(), 2);
        active.def.columns.push(column);
        active.def.indexes.push(index.clone());
        let before = put(1, 1, &row(b"old", b"part"));
        let staged_entries = derive_rows(&staged, 0, Timestamp(10), vec![before.clone()]).unwrap();
        assert_eq!(staged_entries.values().flatten().count(), 1);
        assert_eq!(staged_entries, derive_rows(&active, 0, Timestamp(10), vec![before]).unwrap());
        let identity = projection(&active.def, &index, &[]).unwrap().identity();

        let mut recall_changed = index.clone();
        if let IndexKind::Vector { recall, .. } = &mut recall_changed.kind { *recall = Some(F64(0.8)); }
        assert_eq!(projection(&active.def, &recall_changed, &[]).unwrap().identity(), identity);
        let mut model_changed = index.clone();
        if let IndexKind::Vector { model, .. } = &mut model_changed.kind { *model = Some("embedding/v2".into()); }
        assert_ne!(projection(&active.def, &model_changed, &[]).unwrap().identity(), identity);
        let embedding = active.def.columns.last_mut().unwrap();
        embedding.ty = ColumnType::Vector { dims: 3 };
        assert_ne!(projection(&active.def, &index, &[]).unwrap().identity(), identity);
    }

    #[test]
    fn text_statistics_include_staged_nonhits_and_exclude_retractions_and_other_places() {
        use rtdb_read::{filter::ValidSelect, query::Staged};
        use rtdb_schema::model::TextAnalyzer;
        use rtdb_query::sections::text::TextRead;

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let document = |id: &[u8], place: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.key.prefix = place.to_vec();
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let events = vec![
            put(1, 1, &document(b"a", b"home", "fox")),
            put(2, 1, &document(b"b", b"home", "fox fox")),
            put(3, 1, &document(b"c", b"outside", "fox")),
        ];
        let entries = derive_rows(&defined, 0, Timestamp(10), events).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let mask = EraseMask::default();
        let added = document(b"d", b"annex", "owl owl owl");
        let staged = Staged::new(vec![added.clone()], vec![(b"home".to_vec(), b"b".to_vec())]).unwrap();
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let home = [b"home".to_vec()].into();
        let annex = [b"annex".to_vec()].into();
        let hits = rank_text(&text, &[
            (&home, IndexRead::new(&sections, 1, &mask)),
            (&annex, IndexRead::new(&sections, 1, &mask)),
        ], &staged, staged.additions(10)).into_ordered();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id.as_slice(), b"a");
        let score = 2.0_f64.ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 2.0));
        assert!((hits[0].score.0 - score).abs() < 1e-12);

        let committed = derive_rows(&defined, 0, Timestamp(10), vec![put(1, 1, &document(b"a", b"home", "fox")), put(4, 1, &added)])
            .unwrap().into_values().next().unwrap();
        let committed = [Section::new(committed)];
        let no_edits = Staged::default();
        let materialized = rank_text(&text, &[
            (&home, IndexRead::new(&committed, 1, &mask)),
            (&annex, IndexRead::new(&committed, 1, &mask)),
        ], &no_edits, no_edits.additions(10)).into_ordered();
        assert_eq!(hits.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>(),
            materialized.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>());
    }

    #[test]
    fn an_empty_text_result_witnesses_later_exact_and_previously_unseen_pattern_terms() {
        use rtdb_read::{filter::ValidSelect, query::Staged};
        use rtdb_schema::model::TextAnalyzer;
        use rtdb_query::sections::text::TextRead;
        use rtdb_index_witness::footprint::{Effect, Use};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let places = [b"home".to_vec()].into();
        let edits = Staged::default();
        let mask = EraseMask::default();
        for (query, token) in [("fox", "fox"), ("fo*", "foxes"), ("boar~1", "boat"), ("NOT blocked", "")] {
            let probe = TextRead::new(analyzer, query, &ValidSelect::All, 10).unwrap();
            let ranges = probe.ranges(&places);
            let ranked = rank_text(&probe, &[(&places, IndexRead::new(&[], 1, &mask))], &edits, edits.additions(10));
            assert!(ranked.candidates().is_empty());
            let footprint = ranked.rank(None).footprint(std::iter::once((&key, ranges)), None);

            let mut added = row(b"a", b"");
            added.columns.insert("part".into(), Value::Utf8(token.into()));
            let writes = derive_rows(&defined, 0, Timestamp(10), vec![put(1, 2, &added)]).unwrap();
            for use_as in [Use::Live, Use::Unchanged] {
                assert_eq!(
                    footprint.matcher(use_as).commit(&writes, |_, _| true),
                    Effect::Recheck,
                    "{query} should depend on {token:?}",
                );
            }
        }
    }

    #[test]
    fn a_rank_correction_or_label_grant_can_enter_an_empty_prefix_and_leave_again() {
        use rtdb_index_witness::{footprint::{Effect, Use}, witness::DerivedFootprint};

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
        let section = section_key(&defined.def, "by_part", 0).unwrap();
        let boundary = |part: &[u8]| ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap().0;
        let footprint = DerivedFootprint::ranges(section, vec![(boundary(b"a"), boundary(b"c"))]);
        let at = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let image = |version, part: &[u8], label: &[u8]| {
            let mut item = row(b"same", part);
            item.columns.insert("label".into(), Value::Binary(label.to_vec()));
            put(1, version, &item)
        };
        for (part, label) in [(b"c", b"open"), (b"b", b"shut")] {
            let changes = witness_commits(
                &defined, 0, vec![image(3, part, label), image(2, b"b", b"open"), image(1, part, label)],
                at, None, RowAccess::All, Some("label"), &footprint,
            ).unwrap();
            let mut matcher = footprint.matcher(Use::Live);
            assert_eq!(matcher.commit(&changes[&2], |_, _| true), Effect::Recheck);
            assert_eq!(matcher.commit(&changes[&3], |_, _| true), Effect::Recheck);
        }
    }

    #[test]
    fn ordered_witnesses_match_committed_valid_slices_at_the_selected_instant() {
        use rtdb_read::filter::ValidSelect;
        use rtdb_index_witness::witness::DerivedFootprint;
        use rtdb_index_witness::footprint::{Effect, Use};

        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        let row = row(b"a", b"one");
        let mut outside = put(1, 2, &row);
        outside.valid_time = Interval::from_micros(20, 30).unwrap();
        let mut inside = put(1, 3, &row);
        inside.valid_time = Interval::from_micros(0, 10).unwrap();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let at = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let prefixes = witness_commits(
            &defined, 0, vec![outside.clone(), inside.clone()], at, None, RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(prefixes.keys().copied().collect::<Vec<_>>(), [2, 3]);
        let writes = witness_commits(
            &defined, 0, vec![outside, inside], at, Some(ValidSelect::At(5)), RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [3]);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit(&writes[&3], |_, _| true), Effect::Recheck);
        }
    }

    /// The row expires at 15 and is withdrawn by commit 2, after the cut at 10.
    #[test]
    fn a_text_witness_ignores_the_withdrawal_of_a_row_expired_when_it_was_read() {
        use rtdb_index_witness::witness::DerivedFootprint;
        use rtdb_read::filter::ValidSelect;
        use rtdb_schema::model::TextAnalyzer;

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer: TextAnalyzer::default(), filter_fields: Vec::new() };
        defined.def.expires = true;
        let mut document = row(b"a", b"");
        document.columns.insert("part".to_owned(), Value::Utf8("fox".to_owned()));
        document.expires = Some(15);
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let at = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let commits = |footprint: &DerivedFootprint<_>| {
            let mut withdrawn = event(1, 2, StoredOperation::DELETE);
            withdrawn.system_from = Timestamp(12);
            witness_commits(&defined, 0, vec![withdrawn, put(1, 1, &document)], at, Some(ValidSelect::All), RowAccess::All, None, footprint)
                .unwrap().into_keys().collect::<Vec<_>>()
        };
        let footprint = DerivedFootprint::ranges(key, vec![rtdb_storage_encoding::index_key::prefix_range(rtdb_storage_encoding::index_key::ordered_component(b"home"))]);
        assert_eq!(commits(&footprint), [2]);
        assert_eq!(commits(&footprint.clone().with_live_at(Timestamp(14))), [2]);
        assert!(commits(&footprint.with_live_at(Timestamp(15))).is_empty());
    }

    #[test]
    fn a_typed_witness_includes_the_next_commit_at_its_system_time() {
        use rtdb_index_witness::witness::DerivedFootprint;

        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let mut next = put(2, 2, &row(b"b", b"one"));
        let earlier = put(1, 1, &row(b"a", b"one"));
        next.system_from = earlier.system_from;
        let at = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: earlier.system_from };

        let writes = witness_commits(&defined, 0, vec![earlier, next], at, None, RowAccess::All, None, &footprint).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [2]);
    }

    #[test]
    fn a_tied_registry_delete_supersedes_the_put_by_version() {
        let defined = parts();
        let mut row = rtdb_storage_encoding::ordered::StructFields::new();
        row.insert(cells::DEFINITION_CELL.to_owned(), cells::encode_definition(&defined).unwrap());
        let mut earlier = event(1, 1, StoredOperation::Put(row));
        earlier.position.as_mut().unwrap().ordinal = 2;
        let mut later = event(1, 2, StoredOperation::DELETE);
        later.system_from = earlier.system_from;

        let batch = test_page(&[earlier, later]);
        assert!(registry_from_pages((0..batch.len()).map(|row| batch.view().borrow_event(row))).unwrap().is_empty());
    }

    #[test]
    fn the_registry_s_newest_put_of_each_row_is_its_definition() {
        let defined = parts();
        let stored = cells::encode_definition(&defined).unwrap();
        let mut registry_row = rtdb_storage_encoding::ordered::StructFields::new();
        registry_row.insert(cells::DEFINITION_CELL.to_owned(), stored);
        let events = vec![event(9, 1, StoredOperation::Put(registry_row)), event(8, 1, StoredOperation::DELETE)];
        let batch = test_page(&events);
        let definitions = registry_from_pages((0..batch.len()).map(|row| batch.view().borrow_event(row))).unwrap();
        assert_eq!(definitions.get(&defined.def.table), Some(&defined));
        assert_eq!(definitions.len(), 1);
    }
}
