pub mod enrollments;
mod lanes;
pub use lanes::{HandedReactionLanes, StagedReactionLanes};
mod reaction_cuts;
pub use reaction_cuts::ReactionBasis;

/// Which rows of one listing a birth takes its deadline slots from (SHARD-v2 R60 P1 §4, seam D). A child born from one parent
/// root at N = 1 takes every row ([`RowSelector::All`]); a child born from several owners' roots at one version `u` takes each
/// row from exactly the listing whose share holds the row's cell, so no slot is lost, doubled or brought back.
#[derive(Clone, Copy)]
pub enum RowSelector<'a> {
    /// Every row of the listing.
    All,
    /// The rows whose cell lies in `ranges`, the listing's share at `u`; with `home`, also the rows at `Cell::Home` (keys
    /// naming no place, and tables placed at `Home`), which home's listing alone holds. `cell_of` is the one placer's cell of
    /// a row (shard's `birth_cell_of` over the child's typed locator, whose lineage keys are the parent's).
    Cells { ranges: &'a rtdb_value::cell::CellMask, home: bool, cell_of: &'a (dyn Fn(&RowAddress) -> rtdb_value::cell::Cell + Sync) },
    /// The rows a predicate holds: a reaction custody address is taken from each holder of its member place at `u`
    /// (`reaction_holders_in_at`), never by a row's cell, since it names no row.
    Rows(&'a (dyn Fn(&RowAddress) -> bool + Sync)),
}

impl RowSelector<'_> {
    /// Whether the listing this selector belongs to holds `row`'s slots at the birth's version.
    pub fn selects(&self, row: &RowAddress) -> bool {
        match self {
            Self::All => true,
            Self::Cells { ranges, home, cell_of } => match cell_of(row) {
                rtdb_value::cell::Cell::Home => *home,
                cell => ranges.holds(cell),
            },
            Self::Rows(holds) => holds(row),
        }
    }
}

use std::{collections::{BTreeMap, BTreeSet}, num::{NonZeroU64, NonZeroUsize}, ops::Range, sync::{Arc, atomic::{AtomicU64, Ordering}}};

use bytes::Bytes;
use rtdb_format::log_record::shard::ShardId;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::object::PhysicalObjectName;
use rtdb_format::cow_page::{PageDescriptor, PageDigest, RootRef, Row, digest};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_history::row_deadline::{Armed, FiredKey, FiredRow, RowAddress, RowRange, Slots, reconcile_restored_slots, row_prefix, table_prefix};
use rtdb_store::register::{Db, Pool, RegisterStore, decode_envelope, encode_envelope};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, index_key::ordered_instant, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cow_tree::{self, AllocatedPageStore, Edit, NoSummary, PageReader};

const ROW_DEADLINE_INDEX_FORMAT: u32 = 4;
const ROW_DEADLINE_SLOT_FORMAT: u32 = 5;
const EXPIRY_DEADLINE_FORMAT: u32 = 6;

// Each key space in the slot tree is disjoint. The fired tree continues to contain only application deadlines.
const AUTOMATIC_BY_TIME: u8 = 2;
const AUTOMATIC_BY_ROW: u8 = 3;
const AUTOMATIC_COVERAGE: u8 = 4;
const ROW_RESTORE_MARKER: u8 = 10;
// Placed escrow work remains indexed even when the application row has been removed.
const ESCROW_BY_ROW: u8 = 12;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct EscrowDeadline {
    pub cell: rtdb_value::cell::Cell,
    pub account: rtdb_typed::escrow::AccountId,
    pub declaration_generation: NonZeroU64,
    pub owner: rtdb_typed::escrow::FenceOwner,
    pub reservation: [u8; 32],
    pub role_bound: [u8; 32],
    pub authored: i64,
    // The BoundGroup, encoded canonically when the ordered reservation is folded.
    pub bound: Vec<u8>,
}

/// One automatic expiry of a typed row. Multiple valid-time slices can share a deadline.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ExpiryDeadline {
    pub row: RowAddress,
    pub at_micros: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escrow: Option<EscrowDeadline>,
}

impl ExpiryDeadline {
    pub fn row(row: RowAddress, at_micros: i64) -> Self {
        Self { row, at_micros, escrow: None }
    }

    pub fn time_key(&self) -> Vec<u8> {
        let mut key = vec![AUTOMATIC_BY_TIME];
        key.extend_from_slice(&ordered_instant(self.at_micros));
        key.extend_from_slice(&row_prefix(&self.row));
        self.append_charge_key(&mut key);
        key
    }

    fn row_key(&self) -> Vec<u8> {
        let mut key = automatic_prefix(row_prefix(&self.row));
        key.extend_from_slice(&ordered_instant(self.at_micros));
        if self.escrow.is_some() {
            key[0] = ESCROW_BY_ROW;
        }
        self.append_charge_key(&mut key);
        key
    }

    fn append_charge_key(&self, key: &mut Vec<u8>) {
        if let Some(escrow) = &self.escrow {
            key.extend_from_slice(&escrow.account.issuer);
            key.extend_from_slice(&escrow.account.account);
            key.extend_from_slice(&escrow.declaration_generation.get().to_be_bytes());
            key.extend_from_slice(&escrow.owner.namespace);
            key.extend_from_slice(&escrow.owner.fence);
            key.extend_from_slice(&escrow.owner.generation.get().to_be_bytes());
            key.extend_from_slice(&escrow.owner.incarnation);
            key.extend_from_slice(&escrow.reservation);
            key.extend_from_slice(&escrow.role_bound);
            key.extend_from_slice(&escrow.authored.to_be_bytes());
        }
    }
}

fn automatic_prefix(mut key: Vec<u8>) -> Vec<u8> {
    key[0] = AUTOMATIC_BY_ROW;
    key
}

fn prefix_keys(prefix: Vec<u8>) -> Range<Vec<u8>> {
    let mut end = prefix.clone();
    *end.last_mut().expect("a deadline prefix has a tag or terminator") += 1;
    prefix..end
}

/// Where the pool routes a row deadline when it fires (SHARD-v2 R4, R11, R12): the database armed it under is always
/// the one the head names, home, and the target says which part of it owns the slot.
///
/// A database of one shard arms `Unsharded`, the absent encoding. A database of shards arms `Shard(giver)`.
/// Both are hints about the arming owner. A fire resolves the row's place at home's current placement, so a
/// split, merge or seat transfer can change where the due lands without changing the due.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DueTarget {
    /// Home armed the slot while it owned every place.
    #[default]
    Unsharded,
    /// The slot was armed by this shard of a database of shards; the owner of the row's place at fire time decides.
    Shard(ShardId),
}

impl DueTarget {
    pub fn is_unsharded(&self) -> bool { matches!(self, Self::Unsharded) }
}

/// One armed row-deadline slot as the due runner arms it (binding Amendment 7): the row's table and
/// key, the deadline role, its Store-microsecond time, and the event id it fires under.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowDeadlineTimer {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
    /// Absent for a database of one shard (SHARD-v2 R4): its timers encode as they always did.
    #[serde(default, skip_serializing_if = "DueTarget::is_unsharded")]
    pub target: DueTarget,
}

/// The folded system table storing per-row deadline edits and the removal markers of rows and tables, so row-deadline
/// slots rewind with their rows on an in-place restore and a decision reads the deadlines a removal cancels.
///
/// Its keys are byte keys in the order of a row's place in the deadline indexes ([`row_prefix`]): a table's marker
/// ([`table_prefix`]), then each row's marker and, after it, each of the row's slots by role. So one row's entries, and
/// one table's, are each one contiguous key range ([`folded_row_ranges`], [`folded_table_range`]).
pub fn row_deadlines_table() -> TableRef {
    TableRef::new(rtdb_fold_core::temporal::time_map::SCHEMA, "row_deadlines")
}

pub const ROW_DEADLINE_COLUMNS: [&str; 2] = ["_id", "v"];
pub const ROW_DEADLINE_VALUE_COLUMN: &str = "v";

/// One entry of the folded row-deadline table.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FoldedRowDeadline {
    /// The slot `role` of `row` armed at the entry's system time; a cancel deletes it.
    Armed { row: RowAddress, role: String, armed: Armed },
    /// `row` was removed at the entry's system time: every slot armed before then is gone.
    Cleared(RowAddress),
    /// `table` was dropped at the entry's system time: every slot of its rows armed before then is gone.
    TableCleared(TableRef),
}

/// The rows a decided write removes (NoDeadlineOutlivesItsRow): each row it deletes or whose visible version it erases,
/// and each table it drops, every row of which it removes. Every row deadline on a removed row ends in the same
/// decision: each index stages its removal before the write's own deadline edits.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowRemovals {
    pub rows: BTreeSet<RowAddress>,
    pub tables: BTreeSet<TableRef>,
}

impl RowRemovals {
    pub fn is_empty(&self) -> bool { self.rows.is_empty() && self.tables.is_empty() }

    /// Whether `row` is removed, alone or with its table.
    pub fn removes(&self, row: &RowAddress) -> bool { self.rows.contains(row) || self.tables.contains(&row.table) }
}

/// The folded-table key of the slot `role` of `row`: after the row's marker, by role.
fn folded_slot_key(row: &RowAddress, role: &str) -> Vec<u8> {
    let mut key = row_prefix(row);
    key.extend_from_slice(role.as_bytes());
    key
}

pub fn row_deadline_slot_id(row: &RowAddress, role: &str) -> EntityId { EntityId::Binary(folded_slot_key(row, role)) }

fn folded_cells(id: Vec<u8>, entry: &FoldedRowDeadline) -> Result<StructFields<Value>> {
    let value = encode_envelope(ROW_DEADLINE_INDEX_FORMAT, entry)?;
    Ok(StructFields::from([
        ("_id".to_owned(), EntityId::Binary(id).as_value()),
        (ROW_DEADLINE_VALUE_COLUMN.to_owned(), Value::Binary(value)),
    ]))
}

pub fn row_deadline_armed_cells(row: &RowAddress, role: &str, armed: Armed) -> Result<StructFields<Value>> {
    folded_cells(folded_slot_key(row, role), &FoldedRowDeadline::Armed { row: row.clone(), role: role.to_owned(), armed })
}

/// The marker of `row`'s removal, keyed ahead of every slot of the row.
pub fn row_deadline_cleared_cells(row: &RowAddress) -> Result<StructFields<Value>> {
    folded_cells(row_prefix(row), &FoldedRowDeadline::Cleared(row.clone()))
}

/// The marker of `table`'s drop, keyed ahead of every row of the table.
pub fn row_deadline_table_cleared_cells(table: &TableRef) -> Result<StructFields<Value>> {
    folded_cells(table_prefix(table), &FoldedRowDeadline::TableCleared(table.clone()))
}

pub fn decode_folded_row_deadline(bytes: &[u8]) -> Result<FoldedRowDeadline> {
    decode_envelope(ROW_DEADLINE_INDEX_FORMAT, bytes)
}

/// The folded-table key ranges holding `row`'s slots and the markers that end them: its table's marker, and the row's
/// marker with every slot of the row.
pub fn folded_row_ranges(table: &TableRef, row_key: &[u8]) -> [(Vec<u8>, Vec<u8>); 2] {
    let marker = table_prefix(table);
    let mut after_marker = marker.clone();
    after_marker.push(0);
    let start = row_prefix(&RowAddress { table: table.clone(), row_key: row_key.to_vec() });
    let mut end = start.clone();
    *end.last_mut().expect("a row prefix ends with its terminator") = 1;
    [(marker, after_marker), (start, end)]
}

/// The folded-table key range holding every entry of `table`: its marker, and every row's marker and slots.
pub fn folded_table_range(table: &TableRef) -> (Vec<u8>, Vec<u8>) {
    let start = table_prefix(table);
    let mut end = start.clone();
    *end.last_mut().expect("a table prefix ends with its terminator") = 1;
    (start, end)
}

/// The commit that wrote a folded slot or its removal marker.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SlotWrite {
    pub(crate) time: Timestamp,
    version: Option<rtdb_value::position::TxId>,
}

impl SlotWrite {
    pub(crate) fn coordinate(self) -> (Timestamp, u64) {
        (self.time, self.version.and_then(|version| u64::try_from(version.0).ok()).unwrap_or_default())
    }
}

impl From<rtdb_value::time::EventHeader> for SlotWrite {
    fn from(event: rtdb_value::time::EventHeader) -> Self {
        Self { time: event.system_from, version: event.position.map(|position| position.transaction) }
    }
}

/// An armed slot stays unless its row's or table's removal marker was committed later.
/// Within one commit, removals take effect before its own arms.
pub fn live_folded_slots(
    entries: impl IntoIterator<Item = (SlotWrite, FoldedRowDeadline)>,
) -> BTreeMap<RowAddress, BTreeMap<String, Armed>> {
    let mut armed = Vec::new();
    let mut rows: BTreeMap<RowAddress, SlotWrite> = BTreeMap::new();
    let mut tables: BTreeMap<TableRef, SlotWrite> = BTreeMap::new();
    for (at, entry) in entries {
        match entry {
            FoldedRowDeadline::Armed { row, role, armed: slot } => armed.push((at, row, role, slot)),
            FoldedRowDeadline::Cleared(row) => { rows.entry(row).and_modify(|time| *time = (*time).max(at)).or_insert(at); }
            FoldedRowDeadline::TableCleared(table) => { tables.entry(table).and_modify(|time| *time = (*time).max(at)).or_insert(at); }
        }
    }
    let mut live: BTreeMap<RowAddress, BTreeMap<String, Armed>> = BTreeMap::new();
    for (at, row, role, slot) in armed {
        let removed = rows.get(&row).into_iter().chain(tables.get(&row.table)).any(|removed| *removed > at);
        if !removed { live.entry(row).or_default().insert(role, slot); }
    }
    live
}

pub fn armed_timers(slots: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = Vec::new();
    for (row, entry) in slots {
        for (role, armed) in entry.armed() {
            timers.push(RowDeadlineTimer {
                target: DueTarget::Unsharded,
                table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
                at_micros: armed.at_micros, event_id: armed.event_id,
            });
        }
    }
    timers
}

/// The fired slots of `slots` still pending, each as the deadline it was armed as (row, purpose, time and event).
pub fn pending_timers(slots: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = Vec::new();
    for (row, entry) in slots {
        for (role, fired) in entry.pending() {
            timers.push(RowDeadlineTimer {
                target: DueTarget::Unsharded,
                table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
                at_micros: fired.armed.at_micros, event_id: fired.armed.event_id,
            });
        }
    }
    timers
}

/// The slot-index key range of every row of `table`.
fn table_rows(table: &TableRef) -> Range<Vec<u8>> {
    let (start, end) = folded_table_range(table);
    start..end
}

struct DeadlinePages<'a> {
    objects: &'a RegisterStore,
    prefix: String,
    allocation: Uuid,
    next: AtomicU64,
}

impl DeadlinePages<'_> {
    fn key(&self, digest: PageDigest, kind: &str) -> String {
        use std::fmt::Write;
        let [shard, ..] = digest.0;
        let mut key = format!("{}/{shard:02x}/{kind}/", self.prefix);
        for byte in digest.0 {
            write!(key, "{byte:02x}").expect("writing to a string succeeds");
        }
        key
    }

    fn page_key(&self, name: PhysicalObjectName) -> String {
        format!("{}/pages/{}/{:016x}", self.prefix, name.database_id.simple(), name.sequence)
    }

    async fn get(&self, key: &str) -> Result<Bytes> {
        self.objects.get_tagged(key).await?
            .map(|(bytes, _)| bytes)
            .ok_or_else(|| invalid("The deadline index page is missing"))
    }

    async fn create(&self, key: &str, bytes: Bytes) -> Result<()> {
        if self.objects.create(key, bytes.clone()).await?.applied().is_none()
            && self.get(key).await? != bytes
        {
            return Err(invalid("The deadline index page differs from its address"));
        }
        Ok(())
    }

    async fn put_copied(&self, page: &RootRef, bytes: Bytes) -> Result<()> {
        self.create(&self.page_key(page.address), bytes).await
    }

    async fn root(&self, root: Option<[u8; 32]>) -> Result<Option<RootRef>> {
        let Some(expected) = root.map(PageDigest) else { return Ok(None) };
        Ok(Some(self.root_at(expected).await?.0))
    }

    async fn root_at(&self, expected: PageDigest) -> Result<(RootRef, Bytes)> {
        let bytes = self.get(&self.key(expected, "roots")).await?;
        if digest(&bytes) != expected { return Err(invalid("The deadline index root differs from its address")); }
        let root = RootRef::decode(&bytes)?;
        Ok((root, bytes))
    }
}

#[async_trait::async_trait]
impl PageReader for DeadlinePages<'_> {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.get(&self.page_key(page.address)).await
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for DeadlinePages<'_> {
    async fn put_allocated(&self, _: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        let name = PhysicalObjectName {
            database_id: self.allocation,
            sequence: self.next.fetch_add(1, Ordering::Relaxed),
        };
        self.create(&self.page_key(name), bytes).await?;
        Ok(name)
    }
}

pub struct RowDeadlineIndex<'a> {
    pages: DeadlinePages<'a>,
    memory: &'a Arc<MemoryBudget>,
}

#[derive(Clone, Copy)]
pub enum DeadlineTransition {
    Transaction,
    LineageMask,
}

impl<'a> RowDeadlineIndex<'a> {
    pub fn new(objects: &'a RegisterStore, memory: &'a Arc<MemoryBudget>, pool: &Pool, database: Db) -> Self {
        let prefix = format!("due/{pool}/row-deadlines/{database}");
        Self {
            pages: DeadlinePages { objects, prefix, allocation: Uuid::new_v4(), next: AtomicU64::new(0) },
            memory,
        }
    }

    pub async fn copy_from(&self, source: &Self, roots: RowDeadlineRoots) -> Result<()> {
        let mut root_ids = source.reaction_cut_roots(roots).await?;
        root_ids.extend([roots.slots, roots.fired].into_iter().flatten());
        let mut references = Vec::new();
        let mut descriptors = Vec::new();
        for root in root_ids.into_iter().map(PageDigest) {
            let (reference, bytes) = source.pages.root_at(root).await?;
            references.push(reference);
            descriptors.push((root, bytes));
        }
        for page in cow_tree::reachable_many(&source.pages, references).await? {
            let bytes = source.pages.get_page(&page).await?;
            if digest(&bytes) != page.digest {
                return Err(invalid("The deadline index page differs from its address"));
            }
            self.pages.put_copied(&page, bytes).await?;
        }
        for (root, bytes) in descriptors {
            self.pages.create(&self.pages.key(root, "roots"), bytes).await?;
        }
        Ok(())
    }

    pub async fn visit_armed<F>(
        &self, roots: RowDeadlineRoots, mut visit: impl FnMut(RowDeadlineTimer) -> F + Send,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send,
    {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(()) };
        let mut start = Vec::new();
        loop {
            const PAGE: usize = 32;
            let mut rows = Vec::new();
            let slots = RowRange { table: None, start: &[], end: None }.fired_keys();
            cow_tree::visit(&self.pages, &root, start.max(slots.start)..slots.end, &|_| true, self.memory, |row| {
                rows.push(row);
                Ok(rows.len() < PAGE)
            }).await?;
            let complete = rows.len() < PAGE;
            start = rows.last().map_or_else(Vec::new, |row| strictly_after(row.key.clone()));
            for row in rows {
                let (address, slots): (RowAddress, Slots) = decode_envelope(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
                for (role, armed) in slots.armed() {
                    visit(RowDeadlineTimer {
                        target: DueTarget::Unsharded,
                        table: address.table.clone(), row_key: address.row_key.clone(), role: role.to_owned(),
                        at_micros: armed.at_micros, event_id: armed.event_id,
                    }).await?;
                }
            }
            if complete { return Ok(()); }
        }
    }

    pub async fn all_slots(&self, roots: RowDeadlineRoots) -> Result<BTreeMap<RowAddress, Slots>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(BTreeMap::new()) };
        let mut out = BTreeMap::new();
        let mut start = Vec::new();
        loop {
            const PAGE: usize = 32;
            let mut rows = Vec::new();
            let slots = RowRange { table: None, start: &[], end: None }.fired_keys();
            cow_tree::visit(&self.pages, &root, start.max(slots.start)..slots.end, &|_| true, self.memory, |row| {
                rows.push(row);
                Ok(rows.len() < PAGE)
            }).await?;
            let complete = rows.len() < PAGE;
            start = rows.last().map_or_else(Vec::new, |row| strictly_after(row.key.clone()));
            for row in rows {
                let (address, slots): (RowAddress, Slots) = decode_envelope(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
                if !slots.is_empty() {
                    out.insert(address, slots);
                }
            }
            if complete { return Ok(out); }
        }
    }

    /// The slots of the rows `moved` names at `roots`: what a handoff of places carries from the giver's database to the
    /// receiver's (SHARD-v2 R12, SHARD-v1 V8). Armed, fired-pending and rekeyed slots travel as they stand, so the row's
    /// deadline fires at its owner once, whichever database held it before.
    pub async fn moved_slots(
        &self, roots: RowDeadlineRoots, moved: &(dyn Fn(&RowAddress) -> bool + Sync),
    ) -> Result<BTreeMap<RowAddress, Slots>> {
        let mut slots = self.all_slots(roots).await?;
        slots.retain(|row, _| moved(row));
        Ok(slots)
    }

    /// `roots` with the slots of the rows `moved` names made exactly `incoming`: a row of the moved places the receiver
    /// holds a slot of and the giver does not has none after it, so the receiver's state for those places equals the
    /// giver's (V8). Idempotent: staged again over its own result it changes nothing, a row unchanged being skipped.
    pub async fn stage_handed(
        &self, roots: RowDeadlineRoots, incoming: BTreeMap<RowAddress, Slots>, moved: &(dyn Fn(&RowAddress) -> bool + Sync),
    ) -> Result<RowDeadlineRoots> {
        let mut changes: BTreeMap<RowAddress, Slots> = self.all_slots(roots).await?
            .into_keys().filter(|row| moved(row)).map(|row| (row, Slots::default())).collect();
        changes.extend(incoming);
        self.stage_rows(roots, changes).await
    }

    /// Selects slot addresses from one table's contiguous index range.
    pub async fn table_rows(&self, roots: RowDeadlineRoots, table: &TableRef) -> Result<Vec<RowAddress>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        self.read_table_rows(&root, table).await
    }

    async fn read_table_rows(&self, root: &RootRef, table: &TableRef) -> Result<Vec<RowAddress>> {
        let mut rows = Vec::new();
        cow_tree::visit(&self.pages, root, table_rows(table), &|_| true, self.memory, |row| {
            let (address, _): (RowAddress, Slots) = decode_envelope(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            rows.push(address);
            Ok(true)
        }).await?;
        Ok(rows)
    }

    pub async fn slots(&self, roots: RowDeadlineRoots, row: &RowAddress) -> Result<Slots> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Slots::default()) };
        self.read_slots(&root, &slot_key(row)).await
    }

    async fn read_slots(&self, root: &RootRef, key: &[u8]) -> Result<Slots> {
        let range = key.to_vec()..strictly_after(key.to_vec());
        let rows = cow_tree::scan(&self.pages, root, range, self.memory).await?;
        rows.first().map_or_else(|| Ok(Slots::default()), |row| {
            let (_, slots): (RowAddress, Slots) = decode_envelope(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            Ok(slots)
        })
    }

    /// The one removal of row deadlines (NoDeadlineOutlivesItsRow): every row `removals` removes that holds a slot at
    /// `roots`, each with no slot left, which a write stages before its own deadline edits ([`Self::stage_rows_ending`]
    /// then ends their fired slots too). A dropped table's rows are read from its one contiguous key range.
    pub async fn removed(
        &self, roots: RowDeadlineRoots, removals: &RowRemovals,
    ) -> Result<(BTreeMap<RowAddress, Slots>, Vec<RowDeadlineTimer>)> {
        let mut removed: BTreeMap<RowAddress, Slots> = removals.rows.iter().map(|row| (row.clone(), Slots::default())).collect();
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok((removed, Vec::new())) };
        for table in &removals.tables {
            let rows = self.read_table_rows(&root, table).await?;
            removed.extend(rows.into_iter()
                .filter(|row| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_none())
                .map(|row| (row, Slots::default())));
        }
        let mut armed = Vec::new();
        for row in removed.keys() {
            let slots = self.read_slots(&root, &slot_key(row)).await?;
            armed.extend(slots.armed().map(|(role, slot)| RowDeadlineTimer {
                target: DueTarget::Unsharded,
                table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
                at_micros: slot.at_micros, event_id: slot.event_id,
            }));
        }
        Ok((removed, armed))
    }

    /// Builds both indexes for the changed rows. Readers see the new versions together when the head commits their roots.
    pub async fn stage_rows(&self, roots: RowDeadlineRoots, changes: BTreeMap<RowAddress, Slots>) -> Result<RowDeadlineRoots> {
        Ok(self.stage_rows_ending(roots, changes, DeadlineTransition::Transaction).await?.0)
    }

    /// [`Self::stage_rows`], and the fired slots the changes end: each one pending before them and no longer pending
    /// under that firing after them (cancelled, re-armed, moved, or cleared with its row).
    pub async fn stage_rows_ending(
        &self, roots: RowDeadlineRoots, changes: BTreeMap<RowAddress, Slots>, transition: DeadlineTransition,
    ) -> Result<(RowDeadlineRoots, Vec<FiredRow>)> {
        let base = self.pages.root(roots.slots).await?;
        let mut slot_edits = BTreeMap::new();
        let mut fired_edits = BTreeMap::new();
        let mut ended = Vec::new();
        for (row, next) in changes {
            let key = slot_key(&row);
            let before = match &base {
                Some(root) => self.read_slots(root, &key).await?,
                None => Slots::default(),
            };
            if before == next { continue; }
            if matches!(transition, DeadlineTransition::LineageMask) {
                for event in before.arming_events() {
                    slot_edits.insert(masked_arming_key(event), Some(Vec::new()));
                }
            }
            let previous = before.pending().collect::<BTreeMap<_, _>>();
            let pending = next.pending().collect::<BTreeMap<_, _>>();
            for (role, fired) in &previous {
                if pending.get(role) != Some(fired) {
                    fired_edits.insert(FiredKey::new(&row, fired.fired_at_micros, fired.armed.event_id).into_bytes(), None);
                    ended.push(FiredRow { row: row.clone(), role: (*role).to_owned(), slot: *fired });
                }
            }
            for (role, slot) in pending {
                if previous.get(role) == Some(&slot) { continue; }
                let fired = FiredRow { row: row.clone(), role: role.to_owned(), slot };
                fired_edits.insert(fired.key().into_bytes(), Some(encode_envelope(ROW_DEADLINE_INDEX_FORMAT, &fired)?));
            }
            let slots = (!next.is_empty()).then(|| encode_envelope(ROW_DEADLINE_SLOT_FORMAT, &(&row, &next))).transpose()?;
            slot_edits.insert(key, slots);
        }
        let slots = self.apply(roots.slots, base.as_ref(), slot_edits).await?;
        let fired_base = self.pages.root(roots.fired).await?;
        let fired = self.apply(roots.fired, fired_base.as_ref(), fired_edits).await?;
        Ok((RowDeadlineRoots { slots, fired }, ended))
    }

    /// Rewinds the slots under their history cap. The arming events ended by an inherited mask stay ended.
    pub async fn stage_rewind(
        &self, roots: RowDeadlineRoots, mut folded: BTreeMap<RowAddress, BTreeMap<String, Armed>>,
        cut: rtdb_value::coord::TimedCut, marker: u64, witnessed_upper: Timestamp,
    ) -> Result<(RowDeadlineRoots, BTreeMap<RowAddress, Slots>)> {
        self.drop_masked_armings(roots, &mut folded).await?;
        let (roots, _) = self.stage_reaction_rewind(
            roots, cut.basis.version(), cut.system_time, rtdb_value::coord::Version(marker),
        ).await?;
        let before = self.all_slots(roots).await?;
        let mut restored = reconcile_restored_slots(folded, &before, cut.system_time, marker, cut.basis.position(), witnessed_upper);
        restored.extend(before.iter().filter(|(row, _)| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_some())
            .map(|(row, slots)| (row.clone(), slots.clone())));
        let mut changes: BTreeMap<_, _> = before.into_keys().map(|row| (row, Slots::default())).collect();
        changes.extend(restored.clone());
        Ok((self.stage_rows(roots, changes).await?, restored))
    }

    /// Removes from `folded` every arming whose event an inherited lineage mask ended in `roots`: it stays ended across a rewind
    /// and a birth alike.
    async fn drop_masked_armings(&self, roots: RowDeadlineRoots, folded: &mut BTreeMap<RowAddress, BTreeMap<String, Armed>>) -> Result<()> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(()) };
        for roles in folded.values_mut() {
            let mut ended = Vec::new();
            for (role, armed) in roles.iter() {
                let key = masked_arming_key(armed.event_id);
                let matches = cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
                if !matches.is_empty() { ended.push(role.clone()); }
            }
            for role in ended { roles.remove(&role); }
        }
        Ok(())
    }

    /// A fork child's ordinary deadline slots from one parent listing, rewound to exactly the birth's cut (SHARD-v2 R60 P1 §4):
    /// [`Self::stage_fork_row_deadlines_into`] over an empty child root, taking every row, as a birth from one root does.
    pub async fn stage_fork_row_deadlines(
        &self, parent: &Self, roots: RowDeadlineRoots, folded: BTreeMap<RowAddress, BTreeMap<String, Armed>>,
        cut: rtdb_value::coord::TimedCut, marker: u64, witnessed_upper: Timestamp,
    ) -> Result<RowDeadlineRoots> {
        self.stage_fork_row_deadlines_into(RowDeadlineRoots::default(), parent, roots, folded, cut, marker, witnessed_upper, &RowSelector::All).await
    }

    /// Folds one listing's ordinary deadline slots into `acc`, the child's root a birth accumulates (SHARD-v2 R60 P1 §4, seam D):
    /// the rows `selector` gives this listing, every other row being another listing's. `parent` is the listing's index and
    /// `roots` its slot roots; `folded` is the child's folded deadline rows at the cut (any listing's rows, filtered here). Each
    /// selected row is rewound to exactly `cut` by the restore rules ([`reconcile_restored_slots`], marker `marker`) against the
    /// listing's slots, and arming events a lineage mask ended in the listing stay ended. Reaction custody addresses are not
    /// ordinary rows: [`Self::stage_fork_reactions_into`] takes them. Rows of two listings never meet, since each cell lies in
    /// one share at `u`.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_fork_row_deadlines_into(
        &self, acc: RowDeadlineRoots, parent: &Self, roots: RowDeadlineRoots, folded: BTreeMap<RowAddress, BTreeMap<String, Armed>>,
        cut: rtdb_value::coord::TimedCut, marker: u64, witnessed_upper: Timestamp, selector: &RowSelector<'_>,
    ) -> Result<RowDeadlineRoots> {
        let before = parent.moved_slots(roots, &|row| selector.selects(row)).await?;
        let restored = parent.restored_row_slots(roots, folded, &before, cut, marker, witnessed_upper, selector).await?;
        if restored.is_empty() { return Ok(acc); }
        self.stage_rows(acc, restored).await
    }

    /// The ordinary slots a fork or a sharded restore derives from the folded rows at the cut and the custody index.
    #[allow(clippy::too_many_arguments)]
    pub async fn restored_row_slots(
        &self, roots: RowDeadlineRoots, mut folded: BTreeMap<RowAddress, BTreeMap<String, Armed>>, before: &BTreeMap<RowAddress, Slots>,
        cut: rtdb_value::coord::TimedCut, marker: u64, witnessed_upper: Timestamp, selector: &RowSelector<'_>,
    ) -> Result<BTreeMap<RowAddress, Slots>> {
        folded.retain(|row, _| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_none() && selector.selects(row));
        self.drop_masked_armings(roots, &mut folded).await?;
        Ok(reconcile_restored_slots(folded, before, cut.system_time, marker, cut.basis.position(), witnessed_upper))
    }

    /// The highest in-place restore of shards already published here, so replay can leave later slot edits intact.
    pub async fn row_restore_marker(&self, roots: RowDeadlineRoots) -> Result<Option<u64>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None) };
        let entries = cow_tree::scan(&self.pages, &root, prefix_keys(vec![ROW_RESTORE_MARKER]), self.memory).await?;
        entries.first().map(|row| {
            let marker = row.value.as_slice().try_into().map_err(|_| invalid("Invalid ROW restore marker"))?;
            Ok(u64::from_be_bytes(marker))
        }).transpose()
    }

    /// Stages the marker beside the slot and fired roots it certifies, for the same head CAS.
    pub async fn record_row_restore(&self, roots: RowDeadlineRoots, marker: u64) -> Result<RowDeadlineRoots> {
        let base = self.pages.root(roots.slots).await?;
        let slots = self.apply(roots.slots, base.as_ref(), BTreeMap::from([(vec![ROW_RESTORE_MARKER], Some(marker.to_be_bytes().to_vec()))])).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub async fn stage_fire(&self, roots: RowDeadlineRoots, row: RowAddress, role: &str, event_id: Uuid, witnessed_micros: i64)
        -> Result<Option<(RowDeadlineRoots, FiredRow)>>
    {
        let mut slots = self.slots(roots, &row).await?;
        let Some(slot) = slots.fire(role, event_id, witnessed_micros) else { return Ok(None) };
        let roots = self.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await?;
        Ok(Some((roots, FiredRow { row, role: role.to_owned(), slot })))
    }

    /// Updates both orders in the same slot root as the application's row deadlines.
    /// A removal ends the old deadlines before the record's new rows can arm them.
    pub async fn stage_automatic_expiry(
        &self, roots: RowDeadlineRoots, removals: &RowRemovals, entries: BTreeMap<ExpiryDeadline, bool>,
    ) -> Result<RowDeadlineRoots> {
        if removals.is_empty() && entries.is_empty() { return Ok(roots); }
        let base = self.pages.root(roots.slots).await?;
        let mut edits = BTreeMap::new();
        if let Some(root) = &base {
            let prefixes = removals.tables.iter().map(table_prefix)
                .chain(removals.rows.iter().filter(|row| !removals.tables.contains(&row.table)).map(row_prefix));
            for prefix in prefixes {
                let keys = prefix_keys(automatic_prefix(prefix));
                cow_tree::visit(&self.pages, root, keys, &|_| true, self.memory, |row| {
                    let deadline: ExpiryDeadline = decode_envelope(EXPIRY_DEADLINE_FORMAT, &row.value)?;
                    if deadline.row_key() != row.key { return Err(invalid("The expiry address differs from its row key")); }
                    edits.insert(row.key, None);
                    edits.insert(deadline.time_key(), None);
                    Ok(true)
                }).await?;
            }
        }
        for (deadline, armed) in entries {
            let encoded = armed.then(|| encode_envelope(EXPIRY_DEADLINE_FORMAT, &deadline)).transpose()?;
            edits.insert(deadline.row_key(), encoded.clone());
            edits.insert(deadline.time_key(), encoded);
        }
        let slots = self.apply(roots.slots, base.as_ref(), edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// The first deadline across the owner's rows, including a future deadline when nothing has fired yet.
    pub async fn next_automatic_expiry(&self, roots: RowDeadlineRoots) -> Result<Option<i64>> {
        Ok(self.fired_automatic_expiries(roots, i64::MAX, NonZeroUsize::MIN).await?.first().map(|deadline| deadline.at_micros))
    }

    /// One time-bounded page, with the upper bound inclusive at the witnessed instant.
    pub async fn fired_automatic_expiries(
        &self, roots: RowDeadlineRoots, through: i64, limit: NonZeroUsize,
    ) -> Result<Vec<ExpiryDeadline>> {
        self.automatic_expiry_page(roots, through, limit, None).await
    }

    /// One time-bounded page strictly after the last nomination visited.
    pub async fn automatic_expiry_page(
        &self, roots: RowDeadlineRoots, through: i64, limit: NonZeroUsize, after: Option<&ExpiryDeadline>,
    ) -> Result<Vec<ExpiryDeadline>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        let start = after.map_or_else(|| vec![AUTOMATIC_BY_TIME], |entry| strictly_after(entry.time_key()));
        let mut end = vec![AUTOMATIC_BY_TIME + 1];
        if let Some(next) = through.checked_add(1) {
            end = vec![AUTOMATIC_BY_TIME];
            end.extend_from_slice(&ordered_instant(next));
        }
        if start >= end { return Ok(Vec::new()); }
        let mut deadlines = Vec::new();
        cow_tree::visit(&self.pages, &root, start..end, &|_| true, self.memory, |row| {
            let deadline: ExpiryDeadline = decode_envelope(EXPIRY_DEADLINE_FORMAT, &row.value)?;
            if deadline.time_key() != row.key { return Err(invalid("The expiry address differs from its time key")); }
            deadlines.push(deadline);
            Ok(deadlines.len() < limit.get())
        }).await?;
        Ok(deadlines)
    }

    /// The deadline work whose cells move with this handoff.
    pub async fn moved_automatic_expiries(
        &self, roots: RowDeadlineRoots, moved: &(dyn Fn(&ExpiryDeadline) -> bool + Sync),
    ) -> Result<BTreeSet<ExpiryDeadline>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(BTreeSet::new()); };
        let mut deadlines = BTreeSet::new();
        for tag in [AUTOMATIC_BY_ROW, ESCROW_BY_ROW] {
            cow_tree::visit(&self.pages, &root, prefix_keys(vec![tag]), &|_| true, self.memory, |row| {
                let deadline: ExpiryDeadline = decode_envelope(EXPIRY_DEADLINE_FORMAT, &row.value)?;
                if deadline.row_key() != row.key { return Err(invalid("The expiry address differs from its row key")); }
                if moved(&deadline) { deadlines.insert(deadline); }
                Ok(true)
            }).await?;
        }
        Ok(deadlines)
    }

    /// The restore marker under which the automatic index was last seeded.
    /// An absent marker means the owner still needs its initial projection.
    pub async fn automatic_expiry_coverage(&self, roots: RowDeadlineRoots) -> Result<Option<u64>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let rows = cow_tree::scan(&self.pages, &root, prefix_keys(vec![AUTOMATIC_COVERAGE]), self.memory).await?;
        rows.first().map(|row| decode_envelope(EXPIRY_DEADLINE_FORMAT, &row.value)).transpose()
    }

    /// Marks a staged automatic index complete at this restore marker.
    pub async fn cover_automatic_expiry(&self, roots: RowDeadlineRoots, restore: u64) -> Result<RowDeadlineRoots> {
        let base = self.pages.root(roots.slots).await?;
        let value = encode_envelope(EXPIRY_DEADLINE_FORMAT, &restore)?;
        let slots = self.apply(roots.slots, base.as_ref(), BTreeMap::from([(vec![AUTOMATIC_COVERAGE], Some(value))])).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// Visits the exact fired root's slots of the rows in `rows`, in fired-key order (table, row key, then firing),
    /// after `after`. Only `rows`' part of the index is read. The visitor may stop once it has enough visible rows.
    pub async fn visit_fired(
        &self, root: Option<[u8; 32]>, rows: RowRange<'_>, after: Option<&FiredKey>, mut visit: impl FnMut(FiredRow) -> Result<bool> + Send,
    ) -> Result<()> {
        let Some(root) = self.pages.root(root).await? else { return Ok(()) };
        let mut range = rows.fired_keys();
        if let Some(after) = after { range.start = range.start.max(strictly_after(after.as_bytes().to_vec())); }
        cow_tree::visit(&self.pages, &root, range, &|_| true, self.memory, |row| {
            let fired: FiredRow = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
            if fired.key().as_bytes() != row.key.as_slice() { return Err(invalid("The fired address differs from its indexed key")); }
            if !rows.contains(&fired.row) { return Ok(true); }
            visit(fired)
        }).await
    }

    async fn apply(&self, observed: Option<[u8; 32]>, base: Option<&RootRef>, edits: BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Result<Option<[u8; 32]>> {
        if edits.is_empty() { return Ok(observed); }
        let edits = edits.into_iter().map(|(key, value)| match value {
            Some(value) => Edit::Put(Row { key, value }),
            None => Edit::Delete(key),
        }).collect();
        let root = cow_tree::apply(&self.pages, base, edits, &NoSummary, self.memory).await?;
        let Some(root) = root else { return Ok(None) };
        let bytes = Bytes::from(root.encode());
        let digest = digest(&bytes);
        self.pages.create(&self.pages.key(digest, "roots"), bytes).await?;
        Ok(Some(digest.0))
    }
}

fn slot_key(row: &RowAddress) -> Vec<u8> { row_prefix(row) }

/// Outside every row range. Mask evidence stays with the slot root through restore and pool transfer.
fn masked_arming_key(event: Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    key.push(u8::MAX);
    key.extend_from_slice(event.as_bytes());
    key
}

fn strictly_after(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_INDEX, message) }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot, restored_deadline_event_id};
    use rtdb_history::row_deadline::Edit;

    fn row(key: &[u8]) -> RowAddress {
        RowAddress { table: TableRef::new("public", "reservations"), row_key: key.to_vec() }
    }

    fn every() -> RowRange<'static> {
        RowRange { table: None, start: &[], end: None }
    }

    #[tokio::test]
    async fn a_reaction_slot_handoff_preserves_its_firing_and_unconsumed_position() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let giver = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let receiver = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let address = row(b"reaction");
        let first = Uuid::from_u128(1);
        let next = Uuid::from_u128(2);
        let mut slots = Slots::default();
        slots.observe_reaction(10, || first).unwrap();
        let roots = giver.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(address.clone(), slots)])).await.unwrap();
        let (roots, fire) = giver.stage_fire(roots, address.clone(), REACTION_PURPOSE, first, 20).await.unwrap().unwrap();
        let mut slots = giver.slots(roots, &address).await.unwrap();
        slots.observe_reaction(15, || unreachable!()).unwrap();
        let updated = giver.stage_rows(roots, BTreeMap::from([(address.clone(), slots)])).await.unwrap();
        assert_eq!(updated.fired, roots.fired);

        let moved = |row: &RowAddress| row == &address;
        let carried = giver.moved_slots(updated, &moved).await.unwrap();
        let adopted = receiver.stage_handed(RowDeadlineRoots::default(), carried, &moved).await.unwrap();
        let mut listed = Vec::new();
        receiver.visit_fired(adopted.fired, every(), None, |row| { listed.push(row); Ok(true) }).await.unwrap();
        assert_eq!(listed, vec![fire.clone()]);

        let mut slots = receiver.slots(adopted, &address).await.unwrap();
        assert_eq!(slots.consume_reaction(first, 10, || next).unwrap().unwrap().event_id, next);
        let (roots, ended) = receiver.stage_rows_ending(
            adopted, BTreeMap::from([(address.clone(), slots)]), DeadlineTransition::Transaction,
        ).await.unwrap();
        assert_eq!(ended, vec![fire]);
        let (_, rearmed) = receiver.stage_fire(roots, address, REACTION_PURPOSE, next, 20).await.unwrap().unwrap();
        assert_eq!(rearmed.slot.armed.event_id, next);
    }

    #[tokio::test]
    async fn linked_escrow_deadline_survives_ordinary_removal_and_pages_with_its_cell() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
        let address = RowAddress { table: TableRef::new("app", "jobs"), row_key: b"linked".to_vec() };
        let row = ExpiryDeadline::row(address.clone(), 20);
        let linked = ExpiryDeadline {
            escrow: Some(EscrowDeadline {
                cell: rtdb_value::cell::Cell::At(9), account: rtdb_typed::escrow::AccountId { issuer: [1; 32], account: [2; 32] },
                declaration_generation: NonZeroU64::MIN,
                owner: rtdb_typed::escrow::FenceOwner {
                    namespace: [1; 32], fence: [5; 32], generation: NonZeroU64::MIN, incarnation: [6; 24],
                },
                reservation: [3; 32], role_bound: [4; 32], authored: 10, bound: b"test-bound".to_vec(),
            }),
            ..row.clone()
        };
        let other = ExpiryDeadline::row(RowAddress { row_key: b"later".to_vec(), ..address.clone() }, 21);
        let roots = index.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(),
            BTreeMap::from([(row, true), (linked.clone(), true), (other.clone(), true)])).await.unwrap();
        let removals = RowRemovals { rows: BTreeSet::from([address]), tables: Default::default() };
        let roots = index.stage_automatic_expiry(roots, &removals, BTreeMap::new()).await.unwrap();
        assert_eq!(index.fired_automatic_expiries(roots, 20, NonZeroUsize::MIN).await.unwrap(), [linked.clone()]);
        assert_eq!(index.automatic_expiry_page(roots, 21, NonZeroUsize::MIN, Some(&linked)).await.unwrap(), [other]);
        assert_eq!(index.moved_automatic_expiries(roots, &|work| work.escrow.as_ref()
            .is_some_and(|escrow| escrow.cell == rtdb_value::cell::Cell::At(9))).await.unwrap(), BTreeSet::from([linked]));
    }

    #[tokio::test]
    async fn automatic_expiry_pages_only_fired_deadlines_and_reopens_the_unconsumed_prefix() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let index = RowDeadlineIndex::new(&objects, &memory, &pool, db);
        let early = ExpiryDeadline::row(row(b"z"), -5);
        let due = ExpiryDeadline::row(row(b"m"), 10);
        let future = ExpiryDeadline::row(row(b"a"), 11);
        let far = ExpiryDeadline::row(row(b"b"), i64::MAX);
        let roots = index.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(), BTreeMap::from([
            (future.clone(), true), (early.clone(), true), (far.clone(), true), (due.clone(), true),
        ])).await.unwrap();
        let reopened = RowDeadlineIndex::new(&objects, &memory, &pool, db);
        let page = NonZeroUsize::new(2).unwrap();
        assert_eq!(reopened.next_automatic_expiry(roots).await.unwrap(), Some(-5));
        assert!(reopened.fired_automatic_expiries(roots, -6, page).await.unwrap().is_empty());
        assert_eq!(reopened.fired_automatic_expiries(roots, 10, NonZeroUsize::MIN).await.unwrap(), vec![early.clone()]);
        assert_eq!(reopened.fired_automatic_expiries(roots, 10, page).await.unwrap(), vec![early.clone(), due.clone()]);
        let settled = reopened.stage_automatic_expiry(roots, &RowRemovals::default(), BTreeMap::from([
            (early, false), (due, false),
        ])).await.unwrap();
        assert!(reopened.fired_automatic_expiries(settled, 10, page).await.unwrap().is_empty());
        assert_eq!(reopened.fired_automatic_expiries(settled, i64::MAX, page).await.unwrap(), vec![future, far]);
        assert!(reopened.all_slots(settled).await.unwrap().is_empty());
        assert_eq!(settled.fired, roots.fired);
    }

    #[tokio::test]
    async fn automatic_expiry_removal_clears_the_row_and_table_orders_before_rearming() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
        let removed = ExpiryDeadline::row(row(b"x"), 10);
        let neighbor = ExpiryDeadline::row(row(b"x\0"), 20);
        let rearmed = ExpiryDeadline::row(removed.row.clone(), 30);
        let other = ExpiryDeadline::row(row_in(&TableRef::new("public", "other"), b"x"), 40);
        let roots = index.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(), BTreeMap::from([
            (removed.clone(), true), (neighbor.clone(), true), (other.clone(), true),
        ])).await.unwrap();
        let mut removals = RowRemovals { rows: BTreeSet::from([removed.row.clone()]), tables: BTreeSet::new() };
        let roots = index.stage_automatic_expiry(roots, &removals, BTreeMap::from([(rearmed.clone(), true)])).await.unwrap();
        let page = NonZeroUsize::new(10).unwrap();
        assert_eq!(index.fired_automatic_expiries(roots, 40, page).await.unwrap(), vec![neighbor, rearmed, other.clone()]);
        removals.tables.insert(removed.row.table);
        let roots = index.stage_automatic_expiry(roots, &removals, BTreeMap::new()).await.unwrap();
        assert_eq!(index.fired_automatic_expiries(roots, 40, page).await.unwrap(), vec![other]);
    }

    #[tokio::test]
    async fn a_handoff_reads_the_moved_rows_automatic_expiries_by_row_and_adopting_them_twice_changes_nothing() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let giver = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let receiver = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let moved_early = ExpiryDeadline::row(row(b"m"), 5);
        let moved_late = ExpiryDeadline::row(row(b"m"), 50);
        let kept = ExpiryDeadline::row(row(b"k"), 1);
        let roots = giver.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(), BTreeMap::from([
            (moved_early.clone(), true), (moved_late.clone(), true), (kept.clone(), true),
        ])).await.unwrap();
        let moved = |entry: &ExpiryDeadline| entry.row.row_key == b"m";
        let carried = giver.moved_automatic_expiries(roots, &moved).await.unwrap();
        assert_eq!(carried, BTreeSet::from([moved_early.clone(), moved_late.clone()]));

        let adopted = receiver.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(),
            carried.iter().cloned().map(|deadline| (deadline, true)).collect()).await.unwrap();
        let again = receiver.stage_automatic_expiry(adopted, &RowRemovals::default(),
            carried.iter().cloned().map(|deadline| (deadline, true)).collect()).await.unwrap();
        assert_eq!(again, adopted, "a repeated handoff adopts nothing new");
        assert_eq!(receiver.next_automatic_expiry(adopted).await.unwrap(), Some(5));

        let released = giver.stage_automatic_expiry(roots, &RowRemovals::default(),
            carried.into_iter().map(|deadline| (deadline, false)).collect()).await.unwrap();
        assert!(giver.moved_automatic_expiries(released, &moved).await.unwrap().is_empty());
        assert_eq!(giver.fired_automatic_expiries(released, i64::MAX, NonZeroUsize::new(10).unwrap()).await.unwrap(), vec![kept]);
    }

    fn fired_key(table: &TableRef, row_key: &[u8], fired_at_micros: i64) -> FiredKey {
        FiredKey::new(&RowAddress { table: table.clone(), row_key: row_key.to_vec() }, fired_at_micros, Uuid::from_u128(1))
    }

    #[test]
    fn fired_keys_sort_by_table_then_row_key_then_firing_and_a_table_range_holds_exactly_its_keys() {
        let seats = TableRef::new("public", "seats");
        let other = TableRef::new("public", "seats\0");
        let longer = TableRef::new("public", "seatsx");
        let keys = [b"".as_slice(), b"\0", b"\0\0", b"\0\xFF", b"a", b"a\0", b"ab", b"b", b"\xFF"];
        for pair in keys.windows(2) {
            assert!(fired_key(&seats, pair[0], 9) < fired_key(&seats, pair[1], 0), "{pair:?}");
        }
        assert!(fired_key(&seats, b"a", 1) < fired_key(&seats, b"a", 2), "firing orders one row's slots");
        assert!(fired_key(&seats, b"\xFF", 0) < fired_key(&other, b"", 0));
        assert!(fired_key(&other, b"\xFF", 0) < fired_key(&longer, b"", 0));

        let range = |start: &'static [u8], end: Option<&'static [u8]>| RowRange { table: Some(&seats), start, end }.fired_keys();
        let inside = |range: &Range<Vec<u8>>, table: &TableRef, key: &[u8]| range.contains(&fired_key(table, key, 5).into_bytes());
        let bounded = range(b"a", Some(b"b"));
        for key in [b"a".as_slice(), b"a\0", b"ab", b"a\xFF\xFF"] {
            assert!(inside(&bounded, &seats, key), "{key:?}");
        }
        for key in [b"".as_slice(), b"\0", b"`\xFF", b"b", b"b\0", b"\xFF"] {
            assert!(!inside(&bounded, &seats, key), "{key:?}");
        }
        let open = range(b"", None);
        for key in keys {
            assert!(inside(&open, &seats, key));
            assert!(!inside(&open, &other, key));
            assert!(!inside(&open, &longer, key));
        }
        let all = every().fired_keys();
        assert!([&seats, &other, &longer].into_iter().all(|table| inside(&all, table, b"\xFF\xFF")));
    }

    #[tokio::test]
    async fn a_selected_key_range_decodes_only_its_own_fired_slots_and_resumes_after_the_last_fired_key() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
        let seats = TableRef::new("public", "seats");
        let other = TableRef::new("public", "other");
        let rows = [
            RowAddress { table: seats.clone(), row_key: b"a".to_vec() },
            RowAddress { table: seats.clone(), row_key: b"b".to_vec() },
            RowAddress { table: seats.clone(), row_key: b"c".to_vec() },
            RowAddress { table: seats.clone(), row_key: b"d".to_vec() },
            RowAddress { table: other.clone(), row_key: b"b".to_vec() },
        ];
        let mut roots = RowDeadlineRoots::default();
        for (n, row) in rows.iter().enumerate() {
            let event = Uuid::from_u128(10 + n as u128);
            let mut slots = Slots::default();
            slots.edit("expire", Edit::Set { at_micros: 1_000 }, || event).unwrap();
            roots = index.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            // Fired latest first, so firing order is not row order.
            roots = index.stage_fire(roots, row.clone(), "expire", event, 10_000 - n as i64).await.unwrap().unwrap().0;
        }

        let selected = RowRange { table: Some(&seats), start: b"b", end: Some(b"d") };
        let mut decoded = Vec::new();
        index.visit_fired(roots.fired, selected, None, |due| { decoded.push(due.row.clone()); Ok(decoded.len() < 1) }).await.unwrap();
        assert_eq!(decoded, vec![rows[1].clone()]);
        let mut rest = Vec::new();
        let after = FiredRow { row: rows[1].clone(), role: "expire".into(), slot: index.slots(roots, &rows[1]).await.unwrap().pending().next().unwrap().1 }.key();
        index.visit_fired(roots.fired, selected, Some(&after), |due| { rest.push(due.row.clone()); Ok(true) }).await.unwrap();
        assert_eq!(rest, vec![rows[2].clone()], "only the selected keys' fired range is read, in row order");

        let mut everything = Vec::new();
        index.visit_fired(roots.fired, every(), None, |due| { everything.push(due.row.clone()); Ok(true) }).await.unwrap();
        assert_eq!(everything, vec![rows[4].clone(), rows[0].clone(), rows[1].clone(), rows[2].clone(), rows[3].clone()]);
    }

    #[tokio::test]
    async fn a_cold_reader_lists_fired_slots_in_row_order_until_they_are_acknowledged_or_deleted() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let first = row(b"first");
        let second = row(b"second");
        let first_event = Uuid::from_u128(2);
        let second_event = Uuid::from_u128(3);

        let fired_roots = {
            let index = RowDeadlineIndex::new(&objects, &memory, &pool, db);
            let mut first_slots = Slots::default();
            first_slots.edit("expire", Edit::Set { at_micros: 20_000 }, || first_event).unwrap();
            let mut second_slots = Slots::default();
            second_slots.edit("expire", Edit::Set { at_micros: 10_000 }, || second_event).unwrap();
            let armed = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([
                (first.clone(), first_slots), (second.clone(), second_slots),
            ])).await.unwrap();
            assert_eq!(armed.fired, None);
            let (roots, _) = index.stage_fire(armed, second.clone(), "expire", second_event, 20_000).await.unwrap().unwrap();
            let (roots, _) = index.stage_fire(roots, first.clone(), "expire", first_event, 20_000).await.unwrap().unwrap();
            roots
        };

        let cold = RowDeadlineIndex::new(&objects, &memory, &pool, db);
        assert!(cold.stage_fire(fired_roots, first.clone(), "expire", first_event, 21_000).await.unwrap().is_none());
        let mut page = Vec::new();
        cold.visit_fired(fired_roots.fired, every(), None, |entry| { page.push(entry); Ok(false) }).await.unwrap();
        assert_eq!(page.iter().map(|due| &due.row).collect::<Vec<_>>(), vec![&first]);
        let after = page[0].key();
        cold.visit_fired(fired_roots.fired, every(), Some(&after), |entry| { page.push(entry); Ok(true) }).await.unwrap();
        assert_eq!(page.iter().map(|due| &due.row).collect::<Vec<_>>(), vec![&first, &second]);

        let mut acknowledge = cold.slots(fired_roots, &first).await.unwrap();
        acknowledge.edit("expire", Edit::Cancel { event_id: first_event }, || unreachable!()).unwrap();
        let retired = cold.stage_rows(fired_roots, BTreeMap::from([(first, acknowledge), (second, Slots::default())])).await.unwrap();
        assert_eq!(retired, RowDeadlineRoots::default());
    }

    #[tokio::test]
    async fn a_claim_a_rearm_and_a_row_deletion_each_end_their_pending_fired_slot_and_an_armed_edit_ends_none() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
        let (claimed, rearmed, deleted, armed) = (row(b"claimed"), row(b"rearmed"), row(b"deleted"), row(b"armed"));
        let event = |n: u128| Uuid::from_u128(n);
        let mut staged = BTreeMap::new();
        for (n, address) in [&claimed, &rearmed, &deleted, &armed].into_iter().enumerate() {
            let mut slots = Slots::default();
            slots.edit("owner", Edit::Set { at_micros: 1_000 }, || event(n as u128 + 1)).unwrap();
            staged.insert(address.clone(), slots);
        }
        let mut roots = index.stage_rows(RowDeadlineRoots::default(), staged).await.unwrap();
        for (n, address) in [&claimed, &rearmed, &deleted].into_iter().enumerate() {
            roots = index.stage_fire(roots, address.clone(), "owner", event(n as u128 + 1), 2_000).await.unwrap().unwrap().0;
        }
        let mut claim = index.slots(roots, &claimed).await.unwrap();
        claim.edit("owner", Edit::Cancel { event_id: event(1) }, || unreachable!()).unwrap();
        let mut rearm = index.slots(roots, &rearmed).await.unwrap();
        rearm.edit("owner", Edit::Set { at_micros: 9_000 }, || event(10)).unwrap();
        let mut moved = index.slots(roots, &armed).await.unwrap();
        moved.edit("owner", Edit::Move { event_id: event(4), at_micros: 9_000 }, || event(11)).unwrap();
        let (next, ended) = index.stage_rows_ending(roots, BTreeMap::from([
            (claimed.clone(), claim), (rearmed.clone(), rearm), (deleted.clone(), Slots::default()), (armed, moved),
        ]), DeadlineTransition::Transaction).await.unwrap();
        let mut ended: Vec<_> = ended.into_iter().map(|fired| (fired.row, fired.slot.armed.event_id)).collect();
        ended.sort();
        assert_eq!(ended, vec![(claimed, event(1)), (deleted, event(3)), (rearmed, event(2))]);
        let mut left = Vec::new();
        index.visit_fired(next.fired, every(), None, |fired| { left.push(fired); Ok(true) }).await.unwrap();
        assert!(left.is_empty());
    }

    #[tokio::test]
    async fn a_handoff_makes_the_receiver_s_slots_of_the_moved_rows_the_giver_s_armed_and_fired_alike_and_repeats_to_nothing() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let giver = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let receiver = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let (armed, fired, ended, kept) = (row(b"armed"), row(b"fired"), row(b"ended"), row(b"kept"));
        let moved = |address: &RowAddress| address.row_key != b"kept";
        let event = |n: u128| Uuid::from_u128(n);
        let slots_at = |at_micros, n| { let mut slots = Slots::default(); slots.edit("expire", Edit::Set { at_micros }, || event(n)).unwrap(); slots };

        // The giver holds an armed slot and a fired one of the moved rows, and one of a row that stays.
        let mut roots = giver.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([
            (armed.clone(), slots_at(5_000, 1)), (fired.clone(), slots_at(1_000, 2)), (kept.clone(), slots_at(6_000, 3)),
        ])).await.unwrap();
        roots = giver.stage_fire(roots, fired.clone(), "expire", event(2), 2_000).await.unwrap().unwrap().0;
        // The receiver holds a stale slot of a row of the moved places that the giver no longer has.
        let stale = receiver.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(ended.clone(), slots_at(7_000, 4))])).await.unwrap();

        let carried = giver.moved_slots(roots, &moved).await.unwrap();
        assert_eq!(carried.keys().collect::<Vec<_>>(), vec![&armed, &fired], "only the moved rows' slots are carried");

        let handed = receiver.stage_handed(stale, carried.clone(), &moved).await.unwrap();
        assert_eq!(receiver.all_slots(handed).await.unwrap(), carried, "the receiver's slots of the moved places are the giver's: the stale one is gone");
        let mut pending = Vec::new();
        receiver.visit_fired(handed.fired, every(), None, |due| { pending.push(due.row.clone()); Ok(true) }).await.unwrap();
        assert_eq!(pending, vec![fired.clone()], "a fired slot arrives pending, listed by the receiver, and a slot that stays is not carried");

        // Keyed by the Place: the same handoff, staged again, changes no root.
        assert_eq!(receiver.stage_handed(handed, carried, &moved).await.unwrap(), handed);
    }

    fn row_in(table: &TableRef, key: &[u8]) -> RowAddress {
        RowAddress { table: table.clone(), row_key: key.to_vec() }
    }

    #[test]
    fn a_row_s_folded_ranges_hold_its_marker_its_slots_and_its_table_s_marker_and_nothing_else() {
        let seats = TableRef::new("app", "seats");
        let longer = TableRef::new("app", "seatsx");
        let within = |(lo, hi): &(Vec<u8>, Vec<u8>), key: &[u8]| lo.as_slice() <= key && key < hi.as_slice();
        let [table_marker, own] = folded_row_ranges(&seats, b"a");
        assert!(within(&table_marker, &table_prefix(&seats)));
        for key in [row_prefix(&row_in(&seats, b"a")), folded_slot_key(&row_in(&seats, b"a"), "expire"), folded_slot_key(&row_in(&seats, b"a"), "\u{ff}")] {
            assert!(within(&own, &key), "{key:?}");
        }
        let foreign = [
            row_prefix(&row_in(&seats, b"")), row_prefix(&row_in(&seats, b"a\0")), folded_slot_key(&row_in(&seats, b"ab"), "expire"),
            folded_slot_key(&row_in(&longer, b"a"), "expire"), table_prefix(&longer), row_prefix(&row_in(&seats, b"b")),
        ];
        for key in &foreign {
            assert!(!within(&own, key) && !within(&table_marker, key), "{key:?}");
        }
        let table = folded_table_range(&seats);
        for key in [table_prefix(&seats), row_prefix(&row_in(&seats, b"")), folded_slot_key(&row_in(&seats, b"\xff\xff"), "z")] {
            assert!(within(&table, &key), "{key:?}");
        }
        for key in [table_prefix(&longer), folded_slot_key(&row_in(&longer, b""), "expire")] {
            assert!(!within(&table, &key), "{key:?}");
        }
    }

    #[test]
    fn a_folded_slot_is_cancelled_by_a_later_version_even_at_the_same_time() {
        use rtdb_value::position::TxId;

        let seats = TableRef::new("app", "seats");
        let arm = |key: &[u8], event: u128| FoldedRowDeadline::Armed {
            row: row_in(&seats, key), role: "expire".into(), armed: Armed { at_micros: 9, event_id: Uuid::from_u128(event) },
        };
        let cleared = |key: &[u8]| FoldedRowDeadline::Cleared(row_in(&seats, key));
        let at = |version| SlotWrite { time: Timestamp(10), version: Some(TxId(version)) };
        let live = live_folded_slots([
            (at(1), arm(b"deleted", 1)), (at(2), cleared(b"deleted")),
            (at(2), arm(b"recreated", 2)), (at(2), cleared(b"recreated")),
            (at(1), arm(b"kept", 3)), (at(3), cleared(b"other")),
        ]);
        assert_eq!(live.keys().map(|row| row.row_key.as_slice()).collect::<Vec<_>>(), vec![b"kept".as_slice(), b"recreated"]);
        let dropped = live_folded_slots([
            (at(1), arm(b"a", 1)), (at(4), arm(b"b", 2)), (at(3), FoldedRowDeadline::TableCleared(seats.clone())),
            (at(1), FoldedRowDeadline::Armed { row: row_in(&TableRef::new("app", "kept"), b"a"), role: "expire".into(), armed: Armed { at_micros: 9, event_id: Uuid::from_u128(3) } }),
        ]);
        assert_eq!(dropped.keys().cloned().collect::<Vec<_>>(), vec![row_in(&TableRef::new("app", "kept"), b"a"), row_in(&seats, b"b")]);
    }

    #[tokio::test]
    async fn a_removal_empties_its_rows_and_every_row_of_a_dropped_table_and_ends_their_fired_slots() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
        let seats = TableRef::new("app", "seats");
        let rows = [row_in(&seats, b"a"), row_in(&seats, b"b"), row_in(&TableRef::new("app", "seatsx"), b"a"), row_in(&TableRef::new("app", "kept"), b"k")];
        let mut staged = BTreeMap::new();
        for (n, address) in rows.iter().enumerate() {
            let mut slots = Slots::default();
            slots.edit("expire", Edit::Set { at_micros: 1_000 }, || Uuid::from_u128(n as u128 + 1)).unwrap();
            staged.insert(address.clone(), slots);
        }
        let roots = index.stage_rows(RowDeadlineRoots::default(), staged).await.unwrap();
        let roots = index.stage_fire(roots, rows[0].clone(), "expire", Uuid::from_u128(1), 2_000).await.unwrap().unwrap().0;
        let removals = RowRemovals { rows: [rows[2].clone(), row_in(&seats, b"never")].into(), tables: [seats.clone()].into() };
        let (removed, armed) = index.removed(roots, &removals).await.unwrap();
        assert_eq!(removed.keys().cloned().collect::<BTreeSet<_>>(), [rows[0].clone(), rows[1].clone(), rows[2].clone(), row_in(&seats, b"never")].into());
        assert!(removed.values().all(Slots::is_empty));
        assert_eq!(armed.iter().map(|timer| timer.event_id).collect::<Vec<_>>(), [Uuid::from_u128(2), Uuid::from_u128(3)]);
        let (next, ended) = index.stage_rows_ending(roots, removed, DeadlineTransition::Transaction).await.unwrap();
        assert_eq!(ended.into_iter().map(|fired| fired.row).collect::<Vec<_>>(), vec![rows[0].clone()], "the fired, unclaimed slot ends with its row");
        for gone in &rows[..3] {
            assert!(index.slots(next, gone).await.unwrap().is_empty(), "{gone:?}");
        }
        assert!(!index.slots(next, &rows[3]).await.unwrap().is_empty());
        assert_eq!(next.fired, None);
    }

    #[test]
    fn a_slot_index_entry_refuses_a_retired_or_unknown_format() {
        for format in [3, ROW_DEADLINE_INDEX_FORMAT, ROW_DEADLINE_SLOT_FORMAT + 1] {
            let encoded = encode_envelope(format, &Slots::default()).unwrap();
            assert_eq!(decode_envelope::<Slots>(ROW_DEADLINE_SLOT_FORMAT, &encoded).unwrap_err().code.name, "rtdb.directory/format-unsupported");
        }
    }

    #[test]
    fn reconcile_restored_slots_rewinds_armed_moved_cancelled_and_rekeys_fired_above_cap() {
        let row_a = row(b"armed_above_cap");
        let row_b = row(b"moved_or_cancelled");
        let row_c = row(b"fired_above_cap");
        let row_d = row(b"fired_before_cap");

        let ev_a = Uuid::from_u128(10);
        let ev_b_cap = Uuid::from_u128(11);
        let ev_b_moved = Uuid::from_u128(12);
        let ev_c = Uuid::from_u128(13);
        let ev_d = Uuid::from_u128(14);

        let mut pre_a = Slots::default();
        pre_a.edit("late", Edit::Set { at_micros: 500_000 }, || ev_a).unwrap();
        pre_a.fire("late", ev_a, 600_000).unwrap();

        let mut pre_b = Slots::default();
        pre_b.edit("moved", Edit::Set { at_micros: 900_000 }, || ev_b_moved).unwrap();

        let mut pre_c = Slots::default();
        pre_c.edit("expire", Edit::Set { at_micros: 20_000 }, || ev_c).unwrap();
        pre_c.fire("expire", ev_c, 25_000).unwrap();

        let mut pre_d = Slots::default();
        pre_d.edit("early", Edit::Set { at_micros: 5_000 }, || ev_d).unwrap();
        let fired_d = pre_d.fire("early", ev_d, 8_000).unwrap();

        let pre_restore = BTreeMap::from([
            (row_a.clone(), pre_a),
            (row_b.clone(), pre_b),
            (row_c.clone(), pre_c),
            (row_d.clone(), pre_d),
        ]);

        // Folded state at cap (t = 10_000): row_a is absent; row_b has its cap slot; row_c & row_d have their cap slots.
        let folded = BTreeMap::from([
            (row_b.clone(), BTreeMap::from([
                ("moved".to_owned(), Armed { at_micros: 500_000, event_id: ev_b_cap }),
                ("cancelled".to_owned(), Armed { at_micros: 600_000, event_id: Uuid::from_u128(15) }),
            ])),
            (row_c.clone(), BTreeMap::from([
                ("expire".to_owned(), Armed { at_micros: 20_000, event_id: ev_c }),
            ])),
            (row_d.clone(), BTreeMap::from([
                ("early".to_owned(), Armed { at_micros: 5_000, event_id: ev_d }),
            ])),
        ]);

        let reconciled = reconcile_restored_slots(folded, &pre_restore, Timestamp(10_000), 9, 1, Timestamp(40_000));
        // (a) armed (and fired) above the cap is gone.
        assert!(!reconciled.contains_key(&row_a));
        // (b) moved or cancelled above the cap is back as it was at the cap.
        assert_eq!(reconciled[&row_b].get("moved"), Some(Slot::Armed(Armed { at_micros: 500_000, event_id: ev_b_cap })));
        assert_eq!(reconciled[&row_b].get("cancelled"), Some(Slot::Armed(Armed { at_micros: 600_000, event_id: Uuid::from_u128(15) })));
        // (c) fired above the cap comes back armed with a NEW event id derived from the restore marker; no stale FiredPending.
        let expected_c = restored_deadline_event_id(ev_c, 9, 1);
        assert_ne!(expected_c, ev_c);
        assert_eq!(reconciled[&row_c].get("expire"), Some(Slot::Armed(Armed { at_micros: 20_000, event_id: expected_c })));
        assert_eq!(reconciled[&row_c].pending().count(), 0);
        // (d) fired at or before the cap keeps its FiredPending; no stale FiredPending from above cap survives.
        assert_eq!(reconciled[&row_d].get("early"), Some(Slot::FiredPending(fired_d)));
    }

    #[test]
    fn a_later_restore_preserves_a_rekeyed_fire_only_when_its_marker_and_fire_survive() {
        let row = row(b"owner");
        let armed = Armed { at_micros: 10, event_id: Uuid::from_u128(1) };
        let folded = BTreeMap::from([(row.clone(), BTreeMap::from([("owner".into(), armed)]))]);
        let mut restored = reconcile_restored_slots(folded.clone(), &BTreeMap::new(), Timestamp(5), 10, 4, Timestamp(20));
        let first = restored[&row].rekeyed_event("owner", armed).unwrap();
        let fired = restored.get_mut(&row).unwrap().fire("owner", first.event_id, 25).unwrap();

        let after = reconcile_restored_slots(folded.clone(), &restored, Timestamp(30), 20, 15, Timestamp(50));
        assert_eq!(after[&row].get("owner"), Some(Slot::FiredPending(fired)));
        assert_eq!(after[&row].rekeyed_event("owner", armed), Some(first));

        let before = reconcile_restored_slots(folded, &restored, Timestamp(5), 20, 4, Timestamp(50));
        let rekeyed = before[&row].rekeyed_event("owner", armed).unwrap();
        assert_eq!(rekeyed.event_id, restored_deadline_event_id(armed.event_id, 20, 4));
        assert_ne!(rekeyed.event_id, first.event_id);
        assert_eq!(before[&row].get("owner"), Some(Slot::Armed(rekeyed)));
    }

    #[tokio::test]
    async fn an_ancestor_mask_ends_the_original_arming_across_rewind_and_pool_transfer() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, &Pool::new("source"), db);
        let destination = RowDeadlineIndex::new(&objects, &memory, &Pool::new("destination"), db);
        let row = row(b"recreated");
        let original = Armed { at_micros: 10, event_id: Uuid::from_u128(1) };
        let rekeyed = Armed { at_micros: 10, event_id: Uuid::from_u128(2) };
        let later = Armed { at_micros: 90, event_id: Uuid::from_u128(3) };
        let mut slots = Slots::default();
        slots.insert_restored("owner".into(), original, Slot::Armed(rekeyed), 3);
        slots.fire("owner", rekeyed.event_id, 15).unwrap();
        let roots = source.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (masked, ended) = source.stage_rows_ending(
            roots, BTreeMap::from([(row.clone(), Slots::default())]), DeadlineTransition::LineageMask,
        ).await.unwrap();
        assert_eq!(ended[0].slot.armed, rekeyed);
        assert!(source.all_slots(masked).await.unwrap().is_empty());
        assert_eq!(masked.fired, None);

        destination.copy_from(&source, masked).await.unwrap();
        let cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(db.0.into_bytes(), 5), system_time: Timestamp(30),
        };
        let folded = BTreeMap::from([(row.clone(), BTreeMap::from([("owner".into(), original), ("later".into(), later)]))]);
        let (rewound, restored) = destination.stage_rewind(masked, folded.clone(), cut, 8, Timestamp(45)).await.unwrap();
        assert_eq!(restored[&row].get("owner"), None);
        assert_eq!(restored[&row].get("later"), Some(Slot::Armed(later)));
        let (_, restored_again) = destination.stage_rewind(rewound, folded, cut, 9, Timestamp(50)).await.unwrap();
        assert_eq!(restored_again, restored);
    }

    /// SHARD-v2 R60 P1 §4, seam D: a birth from several listings takes each ordinary row's slots from exactly the listing whose
    /// share holds the row's cell at `u`, the rows at `Cell::Home` from home's listing alone, every row rewound to exactly the
    /// cut. GUESSED fixture: the cell of a row is read off a map the test builds, standing in for the child's typed locator.
    #[tokio::test]
    async fn a_birth_takes_each_row_s_slots_from_the_listing_whose_share_holds_its_cell() {
        use rtdb_value::cell::{Cell, CellMask, CellRange};
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let home = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let shard = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let child = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(3)));
        let (low, high, unplaced) = (row(b"low"), row(b"high"), row(b"unplaced"));
        let cells = BTreeMap::from([(low.clone(), Cell::At(5)), (high.clone(), Cell::At(1 << 63)), (unplaced.clone(), Cell::Home)]);
        let cell_of = |row: &RowAddress| cells.get(row).copied().unwrap_or(Cell::Home);
        let armed = |event: u128| Armed { at_micros: 1_000_000, event_id: Uuid::from_u128(event) };
        let slots = |event: u128| {
            let mut slots = Slots::default();
            slots.edit("expire", Edit::Set { at_micros: 1_000_000 }, || Uuid::from_u128(event)).unwrap();
            slots
        };
        // Both listings hold a slot of every row: a giver keeps stale slots of the cells it gave away.
        let stale = BTreeMap::from([(low.clone(), slots(1)), (high.clone(), slots(2)), (unplaced.clone(), slots(3))]);
        let home_roots = home.stage_rows(RowDeadlineRoots::default(), stale.clone()).await.unwrap();
        let shard_roots = shard.stage_rows(RowDeadlineRoots::default(), stale).await.unwrap();
        let folded = BTreeMap::from([
            (low.clone(), BTreeMap::from([("expire".to_owned(), armed(1))])),
            (high.clone(), BTreeMap::from([("expire".to_owned(), armed(2))])),
            (unplaced.clone(), BTreeMap::from([("expire".to_owned(), armed(3))])),
        ]);
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([3; 16], 7), system_time: Timestamp(10) };
        let upper = CellMask::of([CellRange::new(1 << 63, None).unwrap()]);
        let lower = CellMask::all().minus(&upper);
        let home_share = RowSelector::Cells { ranges: &lower, home: true, cell_of: &cell_of };
        let shard_share = RowSelector::Cells { ranges: &upper, home: false, cell_of: &cell_of };
        assert!(home_share.selects(&low) && home_share.selects(&unplaced) && !home_share.selects(&high));
        assert!(shard_share.selects(&high) && !shard_share.selects(&unplaced), "a row at Home is home's alone");

        let acc = child.stage_fork_row_deadlines_into(
            RowDeadlineRoots::default(), &home, home_roots, folded.clone(), cut, 9, Timestamp(0), &home_share,
        ).await.unwrap();
        let acc = child.stage_fork_row_deadlines_into(acc, &shard, shard_roots, folded, cut, 9, Timestamp(0), &shard_share).await.unwrap();
        let inherited = child.all_slots(acc).await.unwrap();
        assert_eq!(inherited.keys().cloned().collect::<BTreeSet<_>>(), [low.clone(), high.clone(), unplaced.clone()].into(),
            "every row's slots are inherited once");
        for (row, event) in [(&low, 1), (&high, 2), (&unplaced, 3)] {
            assert_eq!(inherited[row].get("expire"), Some(Slot::Armed(armed(event))), "{row:?} is as it stood at the cut");
        }
    }

    /// SHARD-v2 R60 P1 §4: a row armed above the cut is in no folded state at the cut, so the birth drops its slot, whichever
    /// listing held it.
    #[tokio::test]
    async fn a_birth_rewinds_a_listing_s_slots_to_the_cut() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let parent = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let child = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let mut late = Slots::default();
        late.edit("expire", Edit::Set { at_micros: 50 }, || Uuid::from_u128(1)).unwrap();
        let roots = parent.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"late"), late)])).await.unwrap();
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([2; 16], 4), system_time: Timestamp(10) };
        let born = child.stage_fork_row_deadlines(&parent, roots, BTreeMap::new(), cut, 9, Timestamp(0)).await.unwrap();
        assert!(child.all_slots(born).await.unwrap().is_empty(), "a deadline armed above the cut is not inherited");
    }
}
