#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;

pub mod enrollments;
mod lanes;
pub use lanes::{LaneCursors, LaneHistory, StagedReactionLanes};
mod member;
pub use member::GatedLane;
mod reaction_cuts;
mod reaction_debt;
mod ended_copies;
pub use ended_copies::{StandingWakes, StoredIndex, Unreached};
mod lost_page;
mod stored;
mod page_sweep;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sweep_run;
pub use page_sweep::PageSweep;
mod store;
pub use store::{DeadlineStore, EventTimer, NamedSlot, TimerId, TimerNames};
pub use rtdb_keys::lineage::{ErasedPlaces, ErasedRows};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_fence;
pub use head_fence::fences_publication;
use deadline_step::{CreatePageOutcome, ExpiryEditAction, FiredTransition, FiredVisitAction, MovedExpiryAction, SlotChangeAction, TargetKind};
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize, ops::Range, sync::{Arc, atomic::{AtomicU64, Ordering}}};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::object::PhysicalObjectName;
use rtdb_format::cow_page::{PageDescriptor, PageDigest, RootRef, Row, digest};
use rtdb_keys::{database_secret::{DatabaseSecrets, DatabaseSubkeys, SecretRecord}, lineage::LineageKeys};
use rtdb_log::{DatabaseLog, deadline::RowDeadlineRoots};
use logkeeper_contract::HeadVersion;
use rtdb_typed::{changes::{WriterChangeCursor, lanes::LaneProgress}, submit::reaction::{ReactionAddress, ReactionDebtChange}};
use rtdb_history::lineage::ForkPurpose;
use rtdb_history::row_deadline::{Armed, FiredKey, FiredRow, KeyNamespace, RowAddress, RowRange, Slot, Slots, armings::{Armings, FoldedRow, FoldedRowDeadline, WrittenArmings}, continued_slots, reconcile_restored_slots, row_prefix, table_prefix};
use rtdb_store::register::{Db, GrantClass, RegisterFamily, RegisterStore, RemovableFamily, RemovableKey, WriteDiscipline};
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{EntityId, Iid, TableRef}, index_key::ordered_instant, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_cow_tree::{AllocatedPageStore, Edit, PageReader};

const ROW_DEADLINE_INDEX_FORMAT: u32 = 4;
const ROW_DEADLINE_SLOT_FORMAT: u32 = 5;
const EXPIRY_DEADLINE_FORMAT: u32 = 6;
const FOLDED_ROW_DEADLINE_FORMAT: u32 = 7;
const BIRTH_FORMAT: u32 = 10;
const INHERITED_FORMAT: u32 = 13;
const NAMED_SLOT_FORMAT: u32 = 12;

/// One automatic expiry of a typed row. Multiple valid-time slices can share a deadline.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpiryDeadline {
    pub row: RowAddress,
    pub at_micros: i64,
}

impl ExpiryDeadline {
    pub fn row(row: RowAddress, at_micros: i64) -> Self {
        Self { row, at_micros }
    }

    pub fn time_key(&self) -> Vec<u8> {
        let mut key = KeyNamespace::AutomaticByTime.key();
        key.extend_from_slice(&ordered_instant(self.at_micros));
        key.extend_from_slice(&row_prefix(&self.row));
        key
    }

    fn row_key(&self) -> Vec<u8> {
        let mut key = automatic_prefix(row_prefix(&self.row));
        key.extend_from_slice(&ordered_instant(self.at_micros));
        key
    }
}

fn automatic_prefix(key: Vec<u8>) -> Vec<u8> {
    KeyNamespace::AutomaticByRow.retag(key)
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
    Shard(u32),
}

impl DueTarget {
    pub fn is_unsharded(&self) -> bool {
        let kind = match *self { Self::Unsharded => TargetKind::Unsharded, Self::Shard(s) => TargetKind::Shard(s) };
        deadline_step::target_is_unsharded(kind)
    }
}

/// One row-deadline slot as the index holds it: the row's table and key, the deadline role, its Store-microsecond time,
/// and the event id it fires under. It holds the row's key, so it stays in memory and in the sealed index. What the pool
/// stores is its [`EventTimer`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowDeadlineTimer {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
    pub target: DueTarget,
}

/// The folded system table storing per-row deadline edits and the removal markers of rows and tables, so row-deadline
/// slots rewind with their rows on an in-place restore and a decision reads the deadlines a removal cancels.
///
/// It names a row by its iid and holds no row key, in its keys or its values ([`FoldedRow`]): its history is not purged
/// with the row (`spec/erasure.allium`, PurgeIsPhysicalAndEverywhere). A reader that needs the key takes it from the
/// application row, which an erase removes.
///
/// Its keys are byte keys: a table's marker ([`table_prefix`]), then by iid each row's marker and, after it, each of the
/// row's slots by role. So one row's entries, and one table's, are each one contiguous key range
/// ([`folded_row_ranges`], [`folded_table_range`]).
pub fn row_deadlines_table() -> TableRef {
    TableRef::new(rtdb_fold_core::temporal::time_map::SCHEMA, "row_deadlines")
}

pub const ROW_DEADLINE_COLUMNS: [&str; 2] = ["_id", "v"];
pub const ROW_DEADLINE_VALUE_COLUMN: &str = "v";

/// The rows a decided write removes (NoDeadlineOutlivesItsRow): each row it deletes or whose visible version it erases,
/// and each table it drops, every row of which it removes. Every row deadline on a removed row ends in the same
/// decision: each index stages its removal before the write's own deadline edits.
///
/// `slots` are the deadlines of rows that the write leaves in place, which ended because their row showed an erased version
/// since they were armed ([`rtdb_history::row_deadline::ended_slot`]). The write says so, and an arm of the same row that came
/// after that stands.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowRemovals {
    pub rows: BTreeSet<RowAddress>,
    pub tables: BTreeSet<TableRef>,
    pub slots: BTreeSet<(RowAddress, String)>,
}

impl RowRemovals {
    pub fn is_empty(&self) -> bool { deadline_step::removals_empty(self.rows.is_empty(), self.tables.is_empty(), self.slots.is_empty()) }

    /// Whether `row` is removed, alone or with its table.
    pub fn removes(&self, row: &RowAddress) -> bool { deadline_step::row_is_removed(self.rows.contains(row), self.tables.contains(&row.table)) }
}

/// The parts of a row's folded keys after its iid, in key order.
const FOLDED_MARKER: u8 = 0;
const FOLDED_SLOT: u8 = 1;
const FOLDED_END: u8 = 2;

fn folded_key(row: &FoldedRow, part: u8) -> Vec<u8> {
    let mut key = table_prefix(&row.table);
    key.extend_from_slice(&row.iid.0);
    key.push(part);
    key
}

/// The folded-table key of the slot `role` of `row`: after the row's marker, by role.
fn folded_slot_key(row: &FoldedRow, role: &str) -> Vec<u8> {
    let mut key = folded_key(row, FOLDED_SLOT);
    key.extend_from_slice(role.as_bytes());
    key
}

pub fn row_deadline_slot_id(row: &FoldedRow, role: &str) -> EntityId { EntityId::Binary(folded_slot_key(row, role)) }

fn folded_cells(id: Vec<u8>, entry: &FoldedRowDeadline) -> Result<StructFields<Value>> {
    let value = encode_value(FOLDED_ROW_DEADLINE_FORMAT, entry)?;
    Ok(StructFields::from([
        ("_id".to_owned(), EntityId::Binary(id).as_value()),
        (ROW_DEADLINE_VALUE_COLUMN.to_owned(), Value::Binary(value)),
    ]))
}

pub fn row_deadline_armed_cells(row: &FoldedRow, role: &str, armed: Armed) -> Result<StructFields<Value>> {
    folded_cells(folded_slot_key(row, role), &FoldedRowDeadline::Armed { row: row.clone(), role: role.to_owned(), armed })
}

/// The marker of `row`'s removal, keyed ahead of every slot of the row.
pub fn row_deadline_cleared_cells(row: &FoldedRow) -> Result<StructFields<Value>> {
    folded_cells(folded_key(row, FOLDED_MARKER), &FoldedRowDeadline::Cleared(row.clone()))
}

/// The marker of `table`'s drop, keyed ahead of every row of the table.
pub fn row_deadline_table_cleared_cells(table: &TableRef) -> Result<StructFields<Value>> {
    folded_cells(table_prefix(table), &FoldedRowDeadline::TableCleared(table.clone()))
}

pub fn decode_folded_row_deadline(bytes: &[u8]) -> Result<FoldedRowDeadline> {
    decode_value(FOLDED_ROW_DEADLINE_FORMAT, bytes)
}

/// The folded-table key ranges holding `row`'s slots and the markers that end them: its table's marker, and the row's
/// marker with every slot of the row.
pub fn folded_row_ranges(row: &FoldedRow) -> [(Vec<u8>, Vec<u8>); 2] {
    let marker = table_prefix(&row.table);
    let mut after_marker = marker.clone();
    after_marker.push(0);
    [(marker, after_marker), (folded_key(row, FOLDED_MARKER), folded_key(row, FOLDED_END))]
}

/// The folded-table key range holding every entry of `table`: its marker, and every row's marker and slots.
pub fn folded_table_range(table: &TableRef) -> (Vec<u8>, Vec<u8>) {
    let start = table_prefix(table);
    let mut end = start.clone();
    if let Some(terminator) = end.last_mut() { *terminator = 1; }
    (start, end)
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

/// The timers a rewind from `held` to `restored` arms. A slot it leaves as it was keeps the timer its own append armed.
pub fn rearmed_timers(held: &BTreeMap<RowAddress, Slots>, restored: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = armed_timers(restored);
    timers.retain(|timer| {
        let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
        held.get(&row).map_or(true, |slots| slots.armed().all(|(role, armed)| {
            deadline_step::should_rearm_timer(true, role == timer.role, armed.event_id == timer.event_id, armed.at_micros == timer.at_micros)
        }))
    });
    timers
}

/// The fired slots a rewind from `held` to `restored` brings back, each as the deadline it was armed as.
pub fn refired_timers(held: &BTreeMap<RowAddress, Slots>, restored: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let standing: std::collections::BTreeSet<_> = pending_timers(held).into_iter().map(|timer| timer.event_id).collect();
    let mut timers = pending_timers(restored);
    timers.retain(|timer| !standing.contains(&timer.event_id));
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

/// What a forked database took of its parent's deadlines, written once with its first slot root.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineBirth {
    pub purpose: ForkPurpose,
    /// Every arming written at or below this version belongs to a database this one branched from. The ordered history
    /// still holds it, so a restore or a continuing child must drop it rather than arm it here.
    pub ended_through: Option<Version>,
}

/// What the slots of a database hold for a child that continues it at one version, beyond the armings that the child's own
/// image folds. A child in another Cell takes it from the certified image, since it never reads the slots themselves.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InheritedDeadlines {
    at: Version,
    ended_through: Option<Version>,
    /// The events that an erase of the lineage ended. The folded armings can still name them.
    masked: BTreeSet<Uuid>,
    reactions: Vec<InheritedReaction>,
}

/// One enrollment at the last reaction checkpoint through the inherited version, with the slots its child projects.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InheritedReaction {
    enrollment: enrollments::ReactionEnrollment,
    slots: Vec<(RowAddress, Slots)>,
    /// Where the lanes start at each place of a keyed reaction with a pending wake. The lanes of any other place start at the birth.
    places: Vec<(ReactionAddress, LaneProgress<WriterChangeCursor>)>,
}

impl InheritedDeadlines {
    /// What a database without a slot root holds.
    pub fn none(at: Version) -> Self {
        Self { at, ended_through: None, masked: BTreeSet::new(), reactions: Vec::new() }
    }

    /// The inherited version.
    pub fn at(&self) -> Version { self.at }

    pub fn encode(&self) -> Result<Vec<u8>> { encode_value(INHERITED_FORMAT, self) }

    pub fn decode(bytes: &[u8]) -> Result<Self> { decode_value(INHERITED_FORMAT, bytes) }
}

/// The child a birth stages slots for: its id, the digest of its registered root and its inherited version.
#[derive(Clone, Copy, Debug)]
pub struct ChildBirth {
    pub child: Db,
    pub root: [u8; 32],
    pub at: Version,
}

/// What an in-place restore returns the row deadlines to. The writer reads it before the restore's record, so that the
/// record and the rewound roots settle as one append and no crash between them leaves an undone deadline armed.
#[derive(Clone)]
pub struct RestoredDeadlines {
    /// The slots live at `cut`.
    pub folded: WrittenArmings,
    pub cut: rtdb_value::coord::TimedCut,
    /// The version of the restore's record.
    pub marker: Version,
    /// The latest instant a deadline undone by the restore can have fired at.
    pub witnessed_upper: Timestamp,
}

#[cfg(test)]
impl RestoredDeadlines {
    /// A restore of reactions alone.
    fn reactions(at: Version, cap: Timestamp, marker: Version) -> Self {
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], at.0), system_time: cap };
        Self { folded: WrittenArmings::default(), cut, marker, witnessed_upper: cap }
    }
}

/// The slot-index key range of every row of `table`.
fn table_rows(table: &TableRef) -> Range<Vec<u8>> {
    let (start, end) = folded_table_range(table);
    start..end
}

/// The pages and roots of every database's index, each sealed by the secret of its database, and that secret, wrapped. Any
/// node of the cell writes them, because a database's head can be in any of its pools.
const INDEX_PAGES: RegisterFamily = RegisterFamily::new(
    GrantClass::CellMutable, WriteDiscipline::CreateThenDelete, rtdb_store::register_owner!(persisted "rtdb-cell"), "row-deadline-index", 2,
);

const REMOVABLE: RemovableFamily = rtdb_store::removable_family!(INDEX_PAGES);

fn removable_key(key: &str) -> Result<RemovableKey> { REMOVABLE.removable_key(key) }

struct DeadlinePages<'a> {
    objects: &'a RegisterStore,
    secrets: Option<&'a DatabaseSecrets>,
    /// The head that the roots are read from, where the reader names it.
    head: Option<(&'a DatabaseLog, HeadVersion)>,
    database: Uuid,
    prefix: String,
    allocation: Uuid,
    next: AtomicU64,
}

fn page_missing(key: &str) -> Anomaly {
    Anomaly::from_code(errors::PAGE_MISSING, "A page of the deadline index is not stored. Read the head again")
        .with_context("key", key.to_owned().into())
}

impl<'a> DeadlinePages<'a> {
    #[allow(clippy::expect_used, reason = "An open database's registers already lie under the same scope.")]
    fn new(store: &'a DeadlineStore, cell: &str, database: Db) -> Self {
        let prefix = INDEX_PAGES.key(cell, &[&database.to_string()]).expect("a cell's name is a register scope").into_string();
        Self {
            objects: store.objects(), secrets: store.secrets(), head: None, database: database.0, prefix,
            allocation: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()), next: AtomicU64::new(0),
        }
    }

    fn secret_key(&self) -> String { format!("{}/secret", self.prefix) }

    fn secrets(&self) -> Result<&'a DatabaseSecrets> {
        self.secrets.ok_or_else(|| invalid("This process holds no keys for a deadline index"))
    }

    /// The keys of an index that stands. An index without its secret is damaged and not empty.
    async fn subkeys(&self) -> Result<Arc<DatabaseSubkeys>> {
        self.secrets()?.open(self.database, self).await?.ok_or_else(|| invalid("The secret of the deadline index is missing"))
    }

    /// The keys for a write, which can be the first one.
    async fn written_subkeys(&self) -> Result<Arc<DatabaseSubkeys>> { self.secrets()?.ensure(self.database, self).await }

    /// What a root is sealed for. Its name is the digest of the sealed bytes, so the name cannot enter them.
    fn root_place(&self) -> String { format!("{}/roots", self.prefix) }

    async fn open_root(&self, sealed: Bytes) -> Result<RootRef> {
        RootRef::decode(&self.subkeys().await?.open(&self.root_place(), sealed)?)
    }

    fn key(&self, digest: PageDigest, kind: &str) -> String {
        use std::fmt::Write;
        let [shard, ..] = digest.0;
        let mut key = format!("{}/{shard:02x}/{kind}/", self.prefix);
        for byte in digest.0 {
            let _ = write!(key, "{byte:02x}");
        }
        key
    }

    fn page_key(&self, name: PhysicalObjectName) -> String {
        format!("{}/pages/{}/{:016x}", self.prefix, name.database_id.simple(), name.sequence)
    }

    async fn get(&self, key: &str) -> Result<Bytes> {
        if let Some((bytes, _)) = self.objects.get_tagged(key).await? { return Ok(bytes); }
        let missing = page_missing(key);
        Err(match self.head {
            Some((log, seen)) => lost_page::judged(missing, log, seen).await,
            None => missing,
        })
    }

    async fn create(&self, key: &str, bytes: Bytes) -> Result<()> {
        if self.objects.create(key, bytes.clone()).await?.applied().is_some() { return Ok(()); }
        // The head need not name this object yet, so a sweep can have taken it since.
        let stored = self.objects.get_tagged(key).await?.map(|(b, _)| b);
        match deadline_step::create_page_outcome(false, stored.is_some(), stored.as_ref().is_some_and(|s| *s == bytes)) {
            CreatePageOutcome::Created => Ok(()),
            CreatePageOutcome::Missing => Err(page_missing(key)),
            CreatePageOutcome::Mismatch => Err(invalid("The deadline index page differs from its address")),
        }
    }

    async fn root(&self, root: Option<[u8; 32]>) -> Result<Option<RootRef>> {
        let Some(expected) = root.map(PageDigest) else { return Ok(None) };
        Ok(Some(self.root_at(expected).await?))
    }

    async fn root_at(&self, expected: PageDigest) -> Result<RootRef> {
        let sealed = self.get(&self.key(expected, "roots")).await?;
        if digest(&sealed) != expected { return Err(invalid("The deadline index root differs from its address")); }
        self.open_root(sealed).await
    }

    async fn put_root(&self, root: &RootRef) -> Result<[u8; 32]> {
        let sealed = self.written_subkeys().await?.seal(&self.root_place(), &root.encode())?;
        let digest = digest(&sealed);
        self.create(&self.key(digest, "roots"), sealed).await?;
        Ok(digest.0)
    }
}

#[async_trait::async_trait]
impl SecretRecord for DeadlinePages<'_> {
    fn name(&self) -> String { self.secret_key() }

    async fn read(&self) -> Result<Option<Bytes>> {
        Ok(self.objects.get_tagged(&self.secret_key()).await?.map(|(bytes, _)| bytes))
    }

    async fn create(&self, wrapped: Bytes) -> Result<()> { self.objects.create(&self.secret_key(), wrapped).await.map(drop) }
}

#[async_trait::async_trait]
impl PageReader for DeadlinePages<'_> {
    /// The page's name is what it was sealed for, so another page of this database and any page of another one is refused.
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        let key = self.page_key(page.address);
        let sealed = self.get(&key).await?;
        Ok(Bytes::copy_from_slice(&self.subkeys().await?.open(&key, sealed)?))
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for DeadlinePages<'_> {
    async fn put_allocated(&self, _: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        let name = PhysicalObjectName {
            database_id: self.allocation,
            sequence: self.next.fetch_add(1, Ordering::Relaxed),
        };
        let key = self.page_key(name);
        let sealed = self.written_subkeys().await?.seal(&key, &bytes)?;
        self.create(&key, sealed).await?;
        Ok(name)
    }
}

type TreeEdits = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

/// The transient changes to both trees from a single deadline transition.
#[derive(Default)]
struct DeadlineEdits {
    slots: TreeEdits,
    fired: TreeEdits,
    ended: Vec<FiredRow>,
}

pub struct RowDeadlineIndex<'a> {
    pages: DeadlinePages<'a>,
    memory: &'a Arc<MemoryBudget>,
    lineage: Option<LineageKeys>,
}

#[derive(Clone, Copy)]
pub enum DeadlineTransition {
    Transaction,
    LineageMask,
}

impl<'a> RowDeadlineIndex<'a> {
    /// The one index of `database` in `cell`, in whichever pool its head is. A pool move changes no name here, so it copies
    /// no page and deletes none.
    ///
    /// A page is named by the handle that wrote it and by its number there, so no page name is used twice, and a root names
    /// its page. A root that no head reaches therefore never becomes a head's root again
    /// (`RTDB.Erase.DeadlineSweep.content_names_lose_a_live_page` is what a name taken from the bytes would allow).
    pub fn new(store: &'a DeadlineStore, memory: &'a Arc<MemoryBudget>, cell: &str, database: Db) -> Self {
        Self { pages: DeadlinePages::new(store, cell, database), memory, lineage: None }
    }

    /// The index over roots that were read from `log`'s head at `seen`. It tells a lost page ([`errors::PAGE_LOST`]) from one that a
    /// sweep took.
    pub fn over(mut self, log: &'a DatabaseLog, seen: HeadVersion) -> Self {
        self.pages.head = Some((log, seen));
        self
    }

    /// The names of this index's timers. The index stands, since something names a deadline of it.
    pub async fn names(&self) -> Result<TimerNames> { Ok(TimerNames(self.pages.subkeys().await?)) }

    /// The names for a write of the index, which can be its first one and then makes the secret.
    pub async fn written_names(&self) -> Result<TimerNames> { Ok(TimerNames(self.pages.written_subkeys().await?)) }

    /// The slot that `id` names at `roots`, armed or fired; `None` once it ended there.
    pub async fn named_slot(&self, roots: RowDeadlineRoots, id: TimerId) -> Result<Option<NamedSlot>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None) };
        let key = named_slot_key(id);
        let found = rtdb_cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
        let Some(found) = found.first() else { return Ok(None) };
        let (row, role): (RowAddress, String) = decode_value(NAMED_SLOT_FORMAT, &found.value)?;
        let slot = self.read_slots(&root, &slot_key(&row)).await?.get(&role);
        let same_id = match &slot {
            Some(slot) => self.names().await?.id(&row, &role, slot.schedule().event_id) == id,
            None => false,
        };
        if deadline_step::named_slot_matches(slot.is_some(), same_id) {
            return Ok(slot.map(|slot| NamedSlot { row, role, slot }));
        }
        Err(invalid("A named deadline differs from its slot"))
    }

    /// The index with the keys that name a reaction's place in its progress. Every other operation works without them.
    pub fn with_lineage(mut self, keys: &LineageKeys) -> Self {
        self.lineage = Some(keys.clone());
        self
    }

    /// The keyed digest a reaction's progress names `address`'s place by.
    ///
    /// Progress outlives the rows of its place, since a row that comes back must not deliver a consumed change again. A
    /// place can equal an erased row's key, so no progress key holds one.
    fn progress_place(&self, address: &ReactionAddress) -> Result<(Uuid, Iid)> {
        let (place, id) = ReactionAddress::parts(&address.row().row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
        let keys = self.lineage.as_ref().ok_or_else(|| invalid("Reaction progress needs the lineage keys of its database"))?;
        Ok((id, keys.change_place(&address.row().table, place)))
    }

    async fn scan_slot_page(&self, root: &RootRef, start: Vec<u8>) -> Result<(Vec<Row>, bool, Vec<u8>)> {
        const PAGE: usize = 32;
        let mut rows = Vec::new();
        let slots = RowRange { table: None, start: &[], end: None }.fired_keys();
        rtdb_cow_tree::visit(&self.pages, root, start.max(slots.start)..slots.end, self.memory, |row| {
            rows.push(row);
            Ok(rows.len() < PAGE)
        }).await?;
        let complete = deadline_step::page_is_complete(rows.len(), PAGE);
        let next = rows.last().map_or_else(Vec::new, |row| strictly_after(row.key.clone()));
        Ok((rows, complete, next))
    }

    async fn emit_armed_rows<F>(rows: Vec<Row>, visit: &mut (impl FnMut(RowDeadlineTimer) -> F + Send)) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send,
    {
        for row in rows {
            let (address, slots): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            for (role, armed) in slots.armed() {
                visit(RowDeadlineTimer {
                    target: DueTarget::Unsharded,
                    table: address.table.clone(), row_key: address.row_key.clone(), role: role.to_owned(),
                    at_micros: armed.at_micros, event_id: armed.event_id,
                }).await?;
            }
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
            let (rows, complete, next) = self.scan_slot_page(&root, start).await?;
            start = next;
            Self::emit_armed_rows(rows, &mut visit).await?;
            if complete { return Ok(()); }
        }
    }

    pub async fn all_slots(&self, roots: RowDeadlineRoots) -> Result<BTreeMap<RowAddress, Slots>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(BTreeMap::new()) };
        let mut out = BTreeMap::new();
        let mut start = Vec::new();
        loop {
            let (rows, complete, next) = self.scan_slot_page(&root, start).await?;
            start = next;
            collect_nonempty_slots(rows, &mut out)?;
            if complete { return Ok(out); }
        }
    }

    /// Selects slot addresses from one table's contiguous index range.
    pub async fn table_rows(&self, roots: RowDeadlineRoots, table: &TableRef) -> Result<Vec<RowAddress>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        self.read_table_rows(&root, table).await
    }

    /// The rows of `table` that hold an automatic expiry, which a slot does not imply.
    pub async fn automatic_expiry_rows(&self, roots: RowDeadlineRoots, table: &TableRef) -> Result<Vec<RowAddress>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        let mut rows = Vec::new();
        rtdb_cow_tree::visit_prefix(&self.pages, &root, automatic_prefix(table_prefix(table)), self.memory, |row| {
            let deadline: ExpiryDeadline = decode_value(EXPIRY_DEADLINE_FORMAT, &row.value)?;
            rows.push(deadline.row);
            Ok(true)
        }).await?;
        Ok(rows)
    }

    async fn read_table_rows(&self, root: &RootRef, table: &TableRef) -> Result<Vec<RowAddress>> {
        let mut rows = Vec::new();
        rtdb_cow_tree::visit(&self.pages, root, table_rows(table), self.memory, |row| {
            let (address, _): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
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
        let rows = rtdb_cow_tree::scan(&self.pages, root, range, self.memory).await?;
        rows.first().map_or_else(|| Ok(Slots::default()), |row| {
            let (_, slots): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            Ok(slots)
        })
    }

    /// The one removal of row deadlines (NoDeadlineOutlivesItsRow): every row `removals` removes that holds a slot at
    /// `roots`, each with no slot left, and every row of which it ends single slots, with the slots that stay. A write stages
    /// them before its own deadline edits ([`Self::stage_rows_ending`] then ends their fired slots too). A dropped table's
    /// rows are read from its one contiguous key range.
    pub async fn removed(
        &self, roots: RowDeadlineRoots, removals: &RowRemovals,
    ) -> Result<(BTreeMap<RowAddress, Slots>, Vec<RowDeadlineTimer>)> {
        let mut removed: BTreeMap<RowAddress, Slots> = removals.rows.iter().map(|row| (row.clone(), Slots::default())).collect();
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok((removed, Vec::new())) };
        self.collect_dropped_table_rows(&root, &removals.tables, &mut removed).await?;
        let mut armed = self.collect_removed_armed(&root, removed.keys()).await?;
        let kept = self.collect_ended_slots(&root, removals, &mut armed).await?;
        removed.extend(kept);
        Ok((removed, armed))
    }

    async fn collect_dropped_table_rows(
        &self, root: &RootRef, tables: &BTreeSet<TableRef>, removed: &mut BTreeMap<RowAddress, Slots>,
    ) -> Result<()> {
        for table in tables {
            let rows = self.read_table_rows(root, table).await?;
            removed.extend(rows.into_iter()
                .filter(|row| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_none())
                .map(|row| (row, Slots::default())));
        }
        Ok(())
    }

    async fn collect_removed_armed<'b>(
        &self, root: &RootRef, rows: impl Iterator<Item = &'b RowAddress>,
    ) -> Result<Vec<RowDeadlineTimer>> {
        let mut armed = Vec::new();
        for row in rows {
            let slots = self.read_slots(root, &slot_key(row)).await?;
            armed.extend(slots.armed().map(|(role, slot)| row_timer(row, role, slot.at_micros, slot.event_id)));
        }
        Ok(armed)
    }

    async fn collect_ended_slots(
        &self, root: &RootRef, removals: &RowRemovals, armed: &mut Vec<RowDeadlineTimer>,
    ) -> Result<BTreeMap<RowAddress, Slots>> {
        let mut kept = BTreeMap::<RowAddress, Slots>::new();
        for (row, role) in removals.slots.iter().filter(|(row, _)| !removals.removes(row)) {
            let slots = match kept.entry(row.clone()) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => entry.insert(self.read_slots(root, &slot_key(row)).await?),
            };
            if let Some(Slot::Armed(slot)) = slots.end(role) {
                armed.push(row_timer(row, role, slot.at_micros, slot.event_id));
            }
        }
        Ok(kept)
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
        let mut edits = DeadlineEdits::default();
        self.edit_rows(base.as_ref(), changes, transition, false, &mut edits).await?;
        let next = self.commit_deadline_edits(roots, base.as_ref(), edits.slots, edits.fired, None).await?;
        Ok((next, edits.ended))
    }

    async fn edit_rows(
        &self, base: Option<&RootRef>, changes: BTreeMap<RowAddress, Slots>, transition: DeadlineTransition,
        upgrade_debt: bool, edits: &mut DeadlineEdits,
    ) -> Result<()> {
        if changes.is_empty() { return self.edit_reaction_debt(base, Vec::new(), upgrade_debt, &mut edits.slots).await; }
        let names = self.written_names().await?;
        let mut debt_changes = Vec::new();
        for (row, next) in changes {
            let key = slot_key(&row);
            let before = self.read_before_slots(base, &key).await?;
            let action = deadline_step::slot_change_action(before == next, next.is_empty());
            if matches!(action, SlotChangeAction::Unchanged) { continue; }
            debt_changes.extend(ReactionDebtChange::between(&row, &before, &next));
            record_mask_armings(transition, &row, &before, &mut edits.slots);
            diff_named_slots(&names, &row, &before, &next, &mut edits.slots)?;
            diff_fired_slots(&row, &before, &next, edits)?;
            let slots = encode_slot_action(action, &row, &next)?;
            edits.slots.insert(key, slots);
        }
        self.edit_reaction_debt(base, debt_changes, upgrade_debt, &mut edits.slots).await
    }

    async fn read_before_slots(&self, base: Option<&RootRef>, key: &[u8]) -> Result<Slots> {
        match base { Some(root) => self.read_slots(root, key).await, None => Ok(Slots::default()) }
    }

    async fn commit_deadline_edits(
        &self, roots: RowDeadlineRoots, base: Option<&RootRef>, slot_edits: TreeEdits, fired_edits: TreeEdits,
        rewind_cut: Option<Version>,
    ) -> Result<RowDeadlineRoots> {
        let fired_base = self.pages.root(roots.fired).await?;
        let slots = self.apply_slots(roots.slots, base, slot_edits, rewind_cut).await?;
        let fired = self.apply(roots.fired, fired_base.as_ref(), fired_edits, None).await?;
        Ok(RowDeadlineRoots { slots, fired })
    }

    /// Rewinds the slots under their history cap. The arming events ended by an inherited mask stay ended.
    pub async fn stage_rewind(
        &self, roots: RowDeadlineRoots, restored: RestoredDeadlines,
    ) -> Result<(RowDeadlineRoots, BTreeMap<RowAddress, Slots>)> {
        let RestoredDeadlines { mut folded, cut, marker, witnessed_upper } = restored;
        if let Some(ended) = self.birth(roots).await?.and_then(|birth| birth.ended_through) { folded.retain_above(ended); }
        let mut folded = folded.rows;
        self.drop_masked_armings(roots, &mut folded).await?;
        let base = self.pages.root(roots.slots).await?;
        let mut edits = DeadlineEdits::default();
        let mut before = self.all_slots(roots).await?;
        let mut changes = BTreeMap::new();
        let reaction = self.reaction_rewind(roots, cut.basis.version(), cut.system_time, marker).await?;
        let checkpoint = self.apply_reaction_rewind(roots, reaction, marker, &mut before, &mut changes, &mut edits.slots).await?;
        let mut restored = reconcile_restored_slots(
            folded, &before, cut.system_time, marker.0, cut.basis.position(), witnessed_upper,
        );
        restored.extend(before.iter().filter(|(row, _)| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_some())
            .map(|(row, slots)| (row.clone(), slots.clone())));
        changes.extend(before.into_keys().map(|row| (row, Slots::default())));
        changes.extend(restored.clone());
        self.edit_rows(base.as_ref(), changes, DeadlineTransition::Transaction, checkpoint.is_some(), &mut edits).await?;
        let next = self.commit_deadline_edits(roots, base.as_ref(), edits.slots, edits.fired, checkpoint).await?;
        Ok((next, restored))
    }

    async fn apply_reaction_rewind(
        &self, roots: RowDeadlineRoots, reaction: Option<reaction_cuts::ReactionRewind>, marker: Version,
        before: &mut BTreeMap<RowAddress, Slots>, changes: &mut BTreeMap<RowAddress, Slots>, slot_edits: &mut TreeEdits,
    ) -> Result<Option<Version>> {
        let Some(reaction) = reaction else { return Ok(None) };
        self.edit_reaction_rewind(roots, reaction.historical, marker, slot_edits).await?;
        for (row, slots) in reaction.rows {
            if slots.is_empty() {
                before.remove(&row);
                changes.insert(row, slots);
            } else {
                before.insert(row, slots);
            }
        }
        Ok(Some(marker))
    }

    /// Removes from `folded` every arming whose event an inherited lineage mask ended in `roots`: it stays ended across a rewind
    /// and a birth alike.
    async fn drop_masked_armings(&self, roots: RowDeadlineRoots, folded: &mut Armings) -> Result<()> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(()) };
        for roles in folded.values_mut() {
            let mut ended = Vec::new();
            for (role, armed) in roles.iter() {
                let key = masked_arming_key(armed.event_id);
                let matches = rtdb_cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
                if !matches.is_empty() { ended.push(role.clone()); }
            }
            for role in ended { roles.remove(&role); }
        }
        Ok(())
    }

    /// What this database took of its parent's deadlines; `None` for one born of no parent.
    pub async fn birth(&self, roots: RowDeadlineRoots) -> Result<Option<DeadlineBirth>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None) };
        let rows = rtdb_cow_tree::scan_prefix(&self.pages, &root, KeyNamespace::Birth.key(), self.memory).await?;
        rows.first().map(|row| decode_value(BIRTH_FORMAT, &row.value)).transpose()
    }

    /// The first slot root of a child that branches from its parent: no deadline, no reaction, and the mark that ends every
    /// inherited arming.
    pub async fn stage_branch_birth(&self, at: Version) -> Result<RowDeadlineRoots> {
        self.stage_birth(RowDeadlineRoots::default(), DeadlineBirth { purpose: ForkPurpose::Branch, ended_through: Some(at) }, TreeEdits::new()).await
    }

    /// What a child that continues this database at `at` takes of the slots at `roots`, which stand at or above `at`.
    ///
    /// `kept_from` is the lowest version that `roots` still keep a reaction checkpoint for. Below it the checkpoint can be
    /// trimmed, and then the slots look as if the database had no reaction at `at`, so the read is refused.
    pub async fn inherited(&self, roots: RowDeadlineRoots, at: Version, kept_from: Version) -> Result<InheritedDeadlines> {
        if at < kept_from {
            return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The database keeps no reaction checkpoint of this cut any more"));
        }
        Ok(InheritedDeadlines {
            at,
            ended_through: self.birth(roots).await?.and_then(|birth| birth.ended_through),
            masked: self.masked_armings(roots).await?,
            reactions: self.inherited_reactions(roots, at).await?,
        })
    }

    /// The first slot root of a child that continues `parent`.
    ///
    /// `folded` holds the armings the child's own registered image leaves live. The parent's slots add only what no
    /// arming says: which armings a branch or an erase already ended, and the reaction checkpoint.
    pub async fn stage_continued_birth(
        &self, parent: &InheritedDeadlines, mut folded: WrittenArmings, birth: ChildBirth,
    ) -> Result<RowDeadlineRoots> {
        if parent.at != birth.at { return Err(invalid("The inherited deadlines were taken at another version than the child's")); }
        let child = self.stage_fork_reactions(parent, birth.root).await?;
        let ended_through = parent.ended_through;
        if let Some(ended) = ended_through { folded.retain_above(ended); }
        let mut folded = folded.rows;
        folded.retain(|row, _| ReactionAddress::parts(&row.row_key).is_none());
        for roles in folded.values_mut() { roles.retain(|_, armed| !parent.masked.contains(&armed.event_id)); }
        let child = self.stage_rows(child, continued_slots(folded, birth.child.0, birth.root, birth.at.0)).await?;
        let record = DeadlineBirth { purpose: ForkPurpose::Continue, ended_through };
        let masks = parent.masked.iter().map(|event| (masked_arming_key(*event), Some(Vec::new()))).collect();
        self.stage_birth(child, record, masks).await
    }

    async fn stage_birth(&self, child: RowDeadlineRoots, birth: DeadlineBirth, mut edits: TreeEdits) -> Result<RowDeadlineRoots> {
        edits.insert(KeyNamespace::Birth.key(), Some(encode_value(BIRTH_FORMAT, &birth)?));
        let base = self.pages.root(child.slots).await?;
        let slots = self.apply_slots(child.slots, base.as_ref(), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..child })
    }

    /// The event of every arming an inherited lineage mask ended in `roots`.
    async fn masked_armings(&self, roots: RowDeadlineRoots) -> Result<BTreeSet<Uuid>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(BTreeSet::new()) };
        let mut masked = BTreeSet::new();
        rtdb_cow_tree::visit_prefix(&self.pages, &root, KeyNamespace::MaskedArming.key(), self.memory, |row| {
            masked.insert(row.key.strip_prefix(&[KeyNamespace::MaskedArming.byte()]).and_then(|event| Uuid::from_slice(event).ok())
                .ok_or_else(|| invalid("Invalid masked arming key"))?);
            Ok(true)
        }).await?;
        Ok(masked)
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
        if deadline_step::expiry_stage_noop(removals.is_empty(), entries.is_empty()) { return Ok(roots); }
        let base = self.pages.root(roots.slots).await?;
        let mut edits = BTreeMap::new();
        if let Some(root) = &base { self.clear_removed_expiries(root, removals, &mut edits).await?; }
        for (deadline, armed) in entries {
            self.stage_expiry_entry(base.as_ref(), &deadline, armed, &mut edits).await?;
        }
        let slots = self.apply_slots(roots.slots, base.as_ref(), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    async fn clear_removed_expiries(&self, root: &RootRef, removals: &RowRemovals, edits: &mut TreeEdits) -> Result<()> {
        let prefixes = removals.tables.iter().map(table_prefix)
            .chain(removals.rows.iter().filter(|row| !removals.tables.contains(&row.table)).map(row_prefix));
        for prefix in prefixes {
            rtdb_cow_tree::visit_prefix(&self.pages, root, automatic_prefix(prefix), self.memory, |row| {
                let deadline: ExpiryDeadline = decode_value(EXPIRY_DEADLINE_FORMAT, &row.value)?;
                if deadline.row_key() != row.key { return Err(invalid("The expiry address differs from its row key")); }
                edits.insert(row.key, None);
                edits.insert(deadline.time_key(), None);
                Ok(true)
            }).await?;
        }
        Ok(())
    }

    async fn stage_expiry_entry(
        &self, base: Option<&RootRef>, deadline: &ExpiryDeadline, armed: bool, edits: &mut TreeEdits,
    ) -> Result<()> {
        let encoded = armed.then(|| encode_value(EXPIRY_DEADLINE_FORMAT, deadline)).transpose()?;
        for key in [deadline.row_key(), deadline.time_key()] {
            let (has_existing, matches_existing) = self.probe_expiry_key(base, &key, encoded.as_deref()).await?;
            match deadline_step::expiry_edit_action(armed, has_existing, matches_existing) {
                ExpiryEditAction::RemovePendingEdit => { edits.remove(&key); }
                ExpiryEditAction::WriteDelete => { edits.insert(key, None); }
                ExpiryEditAction::WritePut => { edits.insert(key, encoded.clone()); }
            }
        }
        Ok(())
    }

    async fn probe_expiry_key(&self, base: Option<&RootRef>, key: &[u8], encoded: Option<&[u8]>) -> Result<(bool, bool)> {
        let Some(root) = base else { return Ok((false, false)) };
        let (mut has_existing, mut matches_existing) = (false, false);
        let range = key.to_vec()..strictly_after(key.to_vec());
        rtdb_cow_tree::visit(&self.pages, root, range, self.memory, |row| {
            has_existing = true;
            matches_existing = encoded == Some(row.value.as_slice());
            Ok(false)
        }).await?;
        Ok((has_existing, matches_existing))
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
        let start = after.map_or_else(|| KeyNamespace::AutomaticByTime.key(), |entry| strictly_after(entry.time_key()));
        let mut end = KeyNamespace::AutomaticByTime.end();
        if let Some(next) = through.checked_add(1) {
            end = KeyNamespace::AutomaticByTime.key();
            end.extend_from_slice(&ordered_instant(next));
        }
        if start >= end { return Ok(Vec::new()); }
        let mut deadlines = Vec::new();
        rtdb_cow_tree::visit(&self.pages, &root, start..end, self.memory, |row| {
            let deadline: ExpiryDeadline = decode_value(EXPIRY_DEADLINE_FORMAT, &row.value)?;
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
        rtdb_cow_tree::visit_prefix(&self.pages, &root, KeyNamespace::AutomaticByRow.key(), self.memory, |row| {
            let deadline: ExpiryDeadline = decode_value(EXPIRY_DEADLINE_FORMAT, &row.value)?;
            match deadline_step::moved_expiry_action(deadline.row_key() == row.key, moved(&deadline)) {
                MovedExpiryAction::KeyMismatch => return Err(invalid("The expiry address differs from its row key")),
                MovedExpiryAction::Collect => { deadlines.insert(deadline); }
                MovedExpiryAction::Skip => {}
            }
            Ok(true)
        }).await?;
        Ok(deadlines)
    }

    /// The restore marker under which the automatic index was last seeded.
    /// An absent marker means the owner still needs its initial projection.
    pub async fn automatic_expiry_coverage(&self, roots: RowDeadlineRoots) -> Result<Option<u64>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let rows = rtdb_cow_tree::scan_prefix(&self.pages, &root, KeyNamespace::AutomaticCoverage.key(), self.memory).await?;
        rows.first().map(|row| decode_value(EXPIRY_DEADLINE_FORMAT, &row.value)).transpose()
    }

    /// Marks a staged automatic index complete at this restore marker.
    pub async fn cover_automatic_expiry(&self, roots: RowDeadlineRoots, restore: u64) -> Result<RowDeadlineRoots> {
        let base = self.pages.root(roots.slots).await?;
        let value = encode_value(EXPIRY_DEADLINE_FORMAT, &restore)?;
        let slots = self.apply_slots(roots.slots, base.as_ref(), BTreeMap::from([(KeyNamespace::AutomaticCoverage.key(), Some(value))]), None).await?;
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
        rtdb_cow_tree::visit(&self.pages, &root, range, self.memory, |row| {
            let fired: FiredRow = decode_value(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
            match deadline_step::fired_visit_action(fired.key().as_bytes() == row.key.as_slice(), rows.contains(&fired.row)) {
                FiredVisitAction::KeyMismatch => Err(invalid("The fired address differs from its indexed key")),
                FiredVisitAction::Skip => Ok(true),
                FiredVisitAction::Visit => visit(fired),
            }
        }).await
    }

    async fn apply_slots(
        &self, observed: Option<[u8; 32]>, base: Option<&RootRef>, mut edits: TreeEdits, rewind_cut: Option<Version>,
    ) -> Result<Option<[u8; 32]>> {
        if deadline_step::apply_noop(edits.is_empty(), rewind_cut.is_some()) { return Ok(observed); }
        if let Some(previous) = base.map(reaction_cuts::inline_cut).transpose()?.flatten() {
            if let std::collections::btree_map::Entry::Vacant(entry) = edits.entry(reaction_cuts::cut_key(previous)) {
                entry.insert(Some(reaction_cuts::encode_cut(observed)?));
            }
        }
        self.apply(observed, base, edits, rewind_cut).await
    }

    async fn apply(
        &self, observed: Option<[u8; 32]>, base: Option<&RootRef>, edits: TreeEdits, inline_cut: Option<Version>,
    ) -> Result<Option<[u8; 32]>> {
        if deadline_step::apply_noop(edits.is_empty(), inline_cut.is_some()) { return Ok(observed); }
        let edits = edits.into_iter().map(|(key, value)| match value {
            Some(value) => Edit::Put(Row { key, value }),
            None => Edit::Delete(key),
        }).collect();
        let root = rtdb_cow_tree::apply(&self.pages, base, edits, self.memory).await?;
        let Some(root) = root else {
            if !deadline_step::empty_root_valid(inline_cut.is_some()) { return Err(invalid("A rewind checkpoint has no slot tree")); }
            return Ok(None);
        };
        let root = root.with_summary(inline_cut.map(|version| version.0.to_be_bytes().to_vec()).unwrap_or_default());
        self.pages.put_root(&root).await.map(Some)
    }
}

fn collect_nonempty_slots(rows: Vec<Row>, out: &mut BTreeMap<RowAddress, Slots>) -> Result<()> {
    for row in rows {
        let (address, slots): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
        if !slots.is_empty() { out.insert(address, slots); }
    }
    Ok(())
}

fn row_timer(row: &RowAddress, role: &str, at_micros: i64, event_id: Uuid) -> RowDeadlineTimer {
    RowDeadlineTimer {
        target: DueTarget::Unsharded, table: row.table.clone(), row_key: row.row_key.clone(),
        role: role.to_owned(), at_micros, event_id,
    }
}

fn record_mask_armings(transition: DeadlineTransition, row: &RowAddress, before: &Slots, slot_edits: &mut TreeEdits) {
    // A mask ends the armings of the rows it erases. The slot of a reaction is no row's: the mask only wakes it.
    if matches!(transition, DeadlineTransition::LineageMask)
                && rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_none()
    {
        for event in before.arming_events() {
            slot_edits.insert(masked_arming_key(event), Some(Vec::new()));
        }
    }
}

fn diff_named_slots(
    names: &TimerNames, row: &RowAddress, before: &Slots, next: &Slots, slot_edits: &mut TreeEdits,
) -> Result<()> {
    let named = |slots: &Slots| slots.events().map(|(role, event)| (names.id(row, role, event), role.to_owned())).collect::<BTreeMap<_, _>>();
    let (held, stands) = (named(before), named(next));
    for id in held.keys().filter(|id| !stands.contains_key(*id)) { slot_edits.insert(named_slot_key(*id), None); }
    for (id, role) in stands.iter().filter(|(id, _)| !held.contains_key(*id)) {
        slot_edits.insert(named_slot_key(*id), Some(encode_value(NAMED_SLOT_FORMAT, &(row, role))?));
    }
    Ok(())
}

fn diff_fired_slots(row: &RowAddress, before: &Slots, next: &Slots, edits: &mut DeadlineEdits) -> Result<()> {
    let previous = before.pending().collect::<BTreeMap<_, _>>();
    let pending = next.pending().collect::<BTreeMap<_, _>>();
    for (role, fired) in &previous {
        if pending.get(role) != Some(fired) {
            edits.fired.insert(FiredKey::new(&row, fired.fired_at_micros, fired.armed.event_id).into_bytes(), None);
            edits.ended.push(FiredRow { row: row.clone(), role: (*role).to_owned(), slot: *fired });
        }
    }
    let check_transition = deadline_step::fired_slot_transition;
    for (role, slot) in pending {
        let prev = previous.get(role);
        if matches!(check_transition(prev.is_some(), true, prev == Some(&slot)), FiredTransition::Unchanged) { continue; }
        let (key, val) = encode_fired_row(row, role, slot)?;
        edits.fired.insert(key, Some(val));
    }
    Ok(())
}

fn encode_fired_row(row: &RowAddress, role: &str, slot: rtdb_history::row_deadline::FiredPending) -> Result<(Vec<u8>, Vec<u8>)> {
    let fired = FiredRow { row: row.clone(), role: role.to_owned(), slot };
    Ok((fired.key().into_bytes(), encode_value(ROW_DEADLINE_INDEX_FORMAT, &fired)?))
}

fn encode_slot_action(action: SlotChangeAction, row: &RowAddress, next: &Slots) -> Result<Option<Vec<u8>>> {
    match action {
        SlotChangeAction::Store => Ok(Some(encode_value(ROW_DEADLINE_SLOT_FORMAT, &(row, next))?)),
        SlotChangeAction::Delete | SlotChangeAction::Unchanged => Ok(None),
    }
}

fn slot_key(row: &RowAddress) -> Vec<u8> { row_prefix(row) }

/// Outside every row range. Mask evidence stays with the slot root through restore and pool transfer.
/// An arming created before the floor can still be selected above it, so a floor alone cannot retire this evidence.
fn masked_arming_key(event: Uuid) -> Vec<u8> {
    let mut key = KeyNamespace::MaskedArming.key();
    key.extend_from_slice(event.as_bytes());
    key
}

fn named_slot_key(id: TimerId) -> Vec<u8> {
    let mut key = KeyNamespace::NamedSlot.key();
    key.extend_from_slice(id.as_bytes());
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
    use rtdb_value::id::Iid;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot, continued_deadline_event_id, restored_deadline_event_id};
    use rtdb_history::row_deadline::Edit;

    fn row(key: &[u8]) -> RowAddress {
        RowAddress { table: TableRef::new("public", "reservations"), row_key: key.to_vec() }
    }

    fn every() -> RowRange<'static> {
        RowRange { table: None, start: &[], end: None }
    }

    #[test]
    fn retired_charge_metadata_does_not_decode_as_an_ordinary_expiry() {
        let deadline = ExpiryDeadline::row(
            RowAddress { table: TableRef::new("app", "jobs"), row_key: b"row".to_vec() }, 20,
        );
        let mut wire = serde_json::to_value(&deadline).unwrap();
        assert_eq!(serde_json::from_value::<ExpiryDeadline>(wire.clone()).unwrap(), deadline);
        wire["escrow"] = serde_json::json!({});
        assert!(serde_json::from_value::<ExpiryDeadline>(wire).is_err());
    }

    #[tokio::test]
    async fn automatic_expiry_pages_only_fired_deadlines_and_reopens_the_unconsumed_prefix() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let db = Db(Uuid::from_u128(1));
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let early = ExpiryDeadline::row(row(b"z"), -5);
        let due = ExpiryDeadline::row(row(b"m"), 10);
        let future = ExpiryDeadline::row(row(b"a"), 11);
        let far = ExpiryDeadline::row(row(b"b"), i64::MAX);
        let roots = index.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(), BTreeMap::from([
            (future.clone(), true), (early.clone(), true), (far.clone(), true), (due.clone(), true),
        ])).await.unwrap();
        let reopened = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let removed = ExpiryDeadline::row(row(b"x"), 10);
        let neighbor = ExpiryDeadline::row(row(b"x\0"), 20);
        let rearmed = ExpiryDeadline::row(removed.row.clone(), 30);
        let other = ExpiryDeadline::row(row_in(&TableRef::new("public", "other"), b"x"), 40);
        let roots = index.stage_automatic_expiry(RowDeadlineRoots::default(), &RowRemovals::default(), BTreeMap::from([
            (removed.clone(), true), (neighbor.clone(), true), (other.clone(), true),
        ])).await.unwrap();
        let mut removals = RowRemovals { rows: BTreeSet::from([removed.row.clone()]), tables: BTreeSet::new(), slots: BTreeSet::new() };
        let roots = index.stage_automatic_expiry(roots, &removals, BTreeMap::from([(rearmed.clone(), true)])).await.unwrap();
        let page = NonZeroUsize::new(10).unwrap();
        assert_eq!(index.fired_automatic_expiries(roots, 40, page).await.unwrap(), vec![neighbor, rearmed, other.clone()]);
        removals.tables.insert(removed.row.table);
        let roots = index.stage_automatic_expiry(roots, &removals, BTreeMap::new()).await.unwrap();
        assert_eq!(index.fired_automatic_expiries(roots, 40, page).await.unwrap(), vec![other]);
    }

    #[tokio::test]
    async fn a_handoff_reads_the_moved_rows_automatic_expiries_by_row_and_adopting_them_twice_changes_nothing() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let giver = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let receiver = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(2)));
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
            carried.iter().cloned().map(|deadline| (deadline, false)).collect()).await.unwrap();
        let repeated_release = giver.stage_automatic_expiry(released, &RowRemovals::default(),
            carried.into_iter().map(|deadline| (deadline, false)).collect()).await.unwrap();
        assert_eq!(repeated_release, released);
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let db = Db(Uuid::from_u128(1));
        let first = row(b"first");
        let second = row(b"second");
        let first_event = Uuid::from_u128(2);
        let second_event = Uuid::from_u128(3);

        let fired_roots = {
            let index = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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

        let cold = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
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

    fn row_in(table: &TableRef, key: &[u8]) -> RowAddress {
        RowAddress { table: table.clone(), row_key: key.to_vec() }
    }

    #[test]
    fn a_row_s_folded_ranges_hold_its_marker_its_slots_and_its_table_s_marker_and_nothing_else() {
        let seats = TableRef::new("app", "seats");
        let longer = TableRef::new("app", "seatsx");
        let within = |(lo, hi): &(Vec<u8>, Vec<u8>), key: &[u8]| lo.as_slice() <= key && key < hi.as_slice();
        let row = |table: &TableRef, iid: [u8; 16]| FoldedRow { table: table.clone(), iid: Iid(iid) };
        let marker = |row: &FoldedRow| folded_key(row, FOLDED_MARKER);
        let own_row = row(&seats, [1; 16]);
        let mut next = [1; 16];
        next[15] = 2;
        let [table_marker, own] = folded_row_ranges(&own_row);
        assert!(within(&table_marker, &table_prefix(&seats)));
        for key in [marker(&own_row), folded_slot_key(&own_row, ""), folded_slot_key(&own_row, "expire"), folded_slot_key(&own_row, "\u{10ffff}")] {
            assert!(within(&own, &key), "{key:?}");
        }
        let foreign = [
            marker(&row(&seats, [0; 16])), marker(&row(&seats, next)), folded_slot_key(&row(&seats, next), "expire"),
            folded_slot_key(&row(&longer, [1; 16]), "expire"), table_prefix(&longer), marker(&row(&seats, [0xff; 16])),
        ];
        for key in &foreign {
            assert!(!within(&own, key) && !within(&table_marker, key), "{key:?}");
        }
        let table = folded_table_range(&seats);
        for key in [table_prefix(&seats), marker(&row(&seats, [0; 16])), folded_slot_key(&row(&seats, [0xff; 16]), "z")] {
            assert!(within(&table, &key), "{key:?}");
        }
        for key in [table_prefix(&longer), folded_slot_key(&row(&longer, [0; 16]), "expire")] {
            assert!(!within(&table, &key), "{key:?}");
        }
    }

    #[test]
    fn an_entry_written_with_a_row_key_is_refused() {
        let seats = TableRef::new("app", "seats");
        let retired = encode_value(ROW_DEADLINE_INDEX_FORMAT, &FoldedRowDeadline::TableCleared(seats)).unwrap();
        assert_eq!(decode_folded_row_deadline(&retired).unwrap_err().code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn a_removal_empties_its_rows_and_every_row_of_a_dropped_table_and_ends_their_fired_slots() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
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
        let removals = RowRemovals { rows: [rows[2].clone(), row_in(&seats, b"never")].into(), tables: [seats.clone()].into(), slots: BTreeSet::new() };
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

    #[tokio::test]
    async fn a_deadline_of_a_row_that_an_erase_named_is_found_and_no_other_one() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let mut slots = Slots::default();
        slots.edit("expire", Edit::Set { at_micros: 1_000 }, || Uuid::from_u128(1)).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"a"), slots)])).await.unwrap();
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
        for (key, held) in [(b"a", true), (b"b", false)] {
            let table = row(key).table;
            let iid = keys.table(&table).of(&rtdb_value::id::EntityId::Binary(key.to_vec()));
            let erased = ErasedRows::of(keys.clone(), [(table, iid)]);
            assert_eq!(index.deadline_of(roots, &erased).await.unwrap(), held);
        }
    }

    #[tokio::test]
    async fn a_write_that_leaves_its_row_ends_only_the_slots_that_it_names() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let mut slots = Slots::default();
        for (n, role) in ["armed", "fired", "stands"].into_iter().enumerate() {
            slots.edit(role, Edit::Set { at_micros: 1_000 }, || Uuid::from_u128(n as u128 + 1)).unwrap();
        }
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"a"), slots)])).await.unwrap();
        let roots = index.stage_fire(roots, row(b"a"), "fired", Uuid::from_u128(2), 2_000).await.unwrap().unwrap().0;
        let named = ["armed", "fired", "unknown"].map(|role| (row(b"a"), role.to_owned()));
        let (left, armed) = index.removed(roots, &RowRemovals { slots: named.into(), ..RowRemovals::default() }).await.unwrap();
        assert_eq!(armed.iter().map(|timer| timer.event_id).collect::<Vec<_>>(), [Uuid::from_u128(1)]);
        let (next, ended) = index.stage_rows_ending(roots, left, DeadlineTransition::Transaction).await.unwrap();
        assert_eq!(ended.into_iter().map(|fired| fired.role).collect::<Vec<_>>(), ["fired"]);
        let slots = index.slots(next, &row(b"a")).await.unwrap();
        assert_eq!(slots.armed().map(|(role, _)| role.to_owned()).collect::<Vec<_>>(), ["stands"]);
        assert_eq!(slots.pending().count(), 0);
    }

    #[test]
    fn a_slot_index_entry_refuses_a_retired_or_unknown_format() {
        for format in [3, ROW_DEADLINE_INDEX_FORMAT, ROW_DEADLINE_SLOT_FORMAT + 1] {
            let encoded = encode_value(format, &Slots::default()).unwrap();
            assert_eq!(decode_value::<Slots>(ROW_DEADLINE_SLOT_FORMAT, &encoded).unwrap_err().code.name, "rtdb.directory/format-unsupported");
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        // The destination pool of a move opens the same index.
        let destination = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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

        let masked = source.trim_reaction_cuts_below(masked, Version(5)).await.unwrap();
        let cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(db.0.into_bytes(), 5), system_time: Timestamp(30),
        };
        let folded = BTreeMap::from([(row.clone(), BTreeMap::from([("owner".into(), original), ("later".into(), later)]))]);
        let (rewound, restored) = destination.stage_rewind(masked, RestoredDeadlines {
            folded: folded.clone().into(), cut, marker: Version(8), witnessed_upper: Timestamp(45),
        }).await.unwrap();
        assert_eq!(restored[&row].get("owner"), None);
        assert_eq!(restored[&row].get("later"), Some(Slot::Armed(later)));
        let (_, restored_again) = destination.stage_rewind(rewound, RestoredDeadlines {
            folded: folded.into(), cut, marker: Version(9), witnessed_upper: Timestamp(50),
        }).await.unwrap();
        assert_eq!(restored_again, restored);
    }

    const PARENT: Db = Db(Uuid::from_u128(1));
    const CHILD: Db = Db(Uuid::from_u128(2));
    const GRANDCHILD: Db = Db(Uuid::from_u128(3));
    const BORN: ChildBirth = ChildBirth { child: CHILD, root: [7; 32], at: Version(5) };

    fn armed(event: u128) -> Armed { Armed { at_micros: 10, event_id: Uuid::from_u128(event) } }

    fn folded(live: &[(&[u8], u128, u64)]) -> WrittenArmings {
        WrittenArmings::new(
            live.iter().map(|&(key, event, _)| (row(key), BTreeMap::from([("due".to_owned(), armed(event))]))).collect(),
            live.iter().map(|&(_, event, at)| (Uuid::from_u128(event), Version(at))).collect(),
        )
    }

    fn slots_of(event: u128) -> Slots {
        let mut slots = Slots::default();
        slots.edit("due", Edit::Set { at_micros: 10 }, || Uuid::from_u128(event)).unwrap();
        slots
    }

    fn inherited(event: u128, birth: ChildBirth) -> Slot {
        let event_id = continued_deadline_event_id(Uuid::from_u128(event), birth.child.0, birth.root);
        Slot::Armed(Armed { event_id, ..armed(event) })
    }

    /// What `parent` holds at `roots`, as a child in another Cell reads it from an image.
    async fn carried(parent: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, at: Version) -> InheritedDeadlines {
        let inherited = parent.inherited(roots, at, at).await.unwrap();
        let decoded = InheritedDeadlines::decode(&inherited.encode().unwrap()).unwrap();
        assert_eq!(decoded, inherited);
        decoded
    }

    #[tokio::test]
    async fn a_continuing_child_owns_every_deadline_live_at_the_cut_and_no_other() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let parent = RowDeadlineIndex::new(&objects, &memory, "cell", PARENT);
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", CHILD);
        let mut fired = slots_of(2);
        fired.fire("due", Uuid::from_u128(2), 12).unwrap();
        // Handled and cancelled deadlines, and one on a row the cut removed, are in no arming at the cut. The parent's slots
        // stand above it: they still hold the removed row's, and one armed after the cut.
        let roots = parent.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([
            (row(b"armed"), slots_of(1)), (row(b"fired"), fired), (row(b"removed"), slots_of(5)), (row(b"later"), slots_of(6)),
        ])).await.unwrap();
        let live = folded(&[(b"armed", 1, 2), (b"fired", 2, 3), (b"handled-later", 7, 4)]);
        let born = child.stage_continued_birth(&carried(&parent, roots, BORN.at).await, live, BORN).await.unwrap();

        let slots = child.all_slots(born).await.unwrap();
        assert_eq!(slots.keys().cloned().collect::<Vec<_>>(), [row(b"armed"), row(b"fired"), row(b"handled-later")]);
        for (key, event) in [(&b"armed"[..], 1), (b"fired", 2), (b"handled-later", 7)] {
            assert_eq!(slots[&row(key)].get("due"), Some(inherited(event, BORN)));
            assert_eq!(slots[&row(key)].arming_events().collect::<Vec<_>>(), [Uuid::from_u128(event)]);
        }
        assert!(born.fired.is_none(), "the child fires each past due deadline itself");
        let mut timers = Vec::new();
        child.visit_armed(born, |timer| { timers.push(timer.event_id); std::future::ready(Ok(())) }).await.unwrap();
        assert_eq!(timers.len(), 3);
        assert!(timers.iter().all(|event| ![1, 2, 7].map(Uuid::from_u128).contains(event)), "no timer carries an event of the parent");

        let event = inherited(2, BORN).schedule().event_id;
        let (after, due) = child.stage_fire(born, row(b"fired"), "due", event, 20).await.unwrap().unwrap();
        assert_eq!(due.slot.armed.event_id, event);
        let mut pending = Vec::new();
        child.visit_fired(after.fired, every(), None, |fired| { pending.push(fired); Ok(true) }).await.unwrap();
        assert_eq!(pending, [due]);
        assert_eq!(child.stage_fire(born, row(b"fired"), "due", Uuid::from_u128(2), 20).await.unwrap(), None);

        // An application that arms the same row and role again replaces the carried deadline, armed or already fired.
        for (roots, key, carried, set) in [(born, &b"armed"[..], inherited(1, BORN), 21), (after, b"fired", inherited(2, BORN), 22)] {
            let (carried, set) = (carried.schedule().event_id, Uuid::from_u128(set));
            let mut slots = child.slots(roots, &row(key)).await.unwrap();
            slots.edit("due", Edit::Set { at_micros: 10 }, || set).unwrap();
            assert!(slots.clone().edit("due", Edit::Cancel { event_id: carried }, Uuid::nil).is_err(), "a late handler of the carried event changes nothing");
            let set_roots = child.stage_rows(roots, BTreeMap::from([(row(key), slots)])).await.unwrap();
            let slots = child.slots(set_roots, &row(key)).await.unwrap();
            assert_eq!(slots.get("due").map(|slot| slot.schedule().event_id), Some(set));
            assert_eq!(slots.arming_events().count(), 1, "one role is one slot");
            assert_eq!(child.stage_fire(set_roots, row(key), "due", carried, 30).await.unwrap(), None);
            let (once, _) = child.stage_fire(set_roots, row(key), "due", set, 30).await.unwrap().unwrap();
            let mut pending = Vec::new();
            child.visit_fired(once.fired, every(), None, |fired| { pending.push(fired.slot.armed.event_id); Ok(true) }).await.unwrap();
            assert_eq!(pending, [set], "both sides together fire once");
        }
        assert_eq!(child.birth(born).await.unwrap(), Some(DeadlineBirth { purpose: ForkPurpose::Continue, ended_through: None }));
    }

    #[tokio::test]
    async fn a_continuing_child_of_a_parent_that_holds_no_slot_root_takes_its_armings() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let parent = RowDeadlineIndex::new(&objects, &memory, "cell", PARENT);
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", CHILD);
        assert_eq!(parent.inherited(RowDeadlineRoots::default(), BORN.at, Version(0)).await.unwrap(), InheritedDeadlines::none(BORN.at));
        let elsewhere = InheritedDeadlines::none(Version(BORN.at.0 + 1));
        assert!(child.stage_continued_birth(&elsewhere, folded(&[(b"armed", 1, 2)]), BORN).await.is_err(),
            "slots taken at another version are not the child's");
        let born = child.stage_continued_birth(&InheritedDeadlines::none(BORN.at), folded(&[(b"armed", 1, 2)]), BORN).await.unwrap();
        assert_eq!(child.slots(born, &row(b"armed")).await.unwrap().get("due"), Some(inherited(1, BORN)));
    }

    #[tokio::test]
    async fn an_arming_a_branch_did_not_inherit_stays_ended_across_its_restore_and_its_loss() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let branch = RowDeadlineIndex::new(&objects, &memory, "cell", CHILD);
        let successor = RowDeadlineIndex::new(&objects, &memory, "cell", GRANDCHILD);
        let born = branch.stage_branch_birth(BORN.at).await.unwrap();
        assert!(branch.all_slots(born).await.unwrap().is_empty());
        assert!(branch.reaction_enrollments(born).await.unwrap().is_empty());

        // The folded table of the branch still holds the parent's arming at version 5, beside its own at version 6.
        let roots = branch.stage_rows(born, BTreeMap::from([(row(b"own"), slots_of(9))])).await.unwrap();
        let live = || folded(&[(b"inherited", 1, 5), (b"own", 9, 6)]);
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([2; 16], 7), system_time: Timestamp(5) };
        let (rewound, restored) = branch.stage_rewind(roots, RestoredDeadlines {
            folded: live(), cut, marker: Version(8), witnessed_upper: Timestamp(6),
        }).await.unwrap();
        assert_eq!(restored.keys().cloned().collect::<Vec<_>>(), [row(b"own")]);
        assert_eq!(branch.birth(rewound).await.unwrap(), branch.birth(born).await.unwrap());

        let birth = ChildBirth { child: GRANDCHILD, root: [8; 32], at: Version(7) };
        let succeeded = successor.stage_continued_birth(&carried(&branch, rewound, birth.at).await, live(), birth).await.unwrap();
        assert_eq!(successor.all_slots(succeeded).await.unwrap().into_keys().collect::<Vec<_>>(), [row(b"own")]);
        assert_eq!(successor.birth(succeeded).await.unwrap(),
            Some(DeadlineBirth { purpose: ForkPurpose::Continue, ended_through: Some(BORN.at) }));
    }

    #[tokio::test]
    async fn an_arming_an_ancestor_mask_ended_stays_ended_in_a_continuing_child() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let parent = RowDeadlineIndex::new(&objects, &memory, "cell", PARENT);
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", CHILD);
        let roots = parent.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row(b"masked"), slots_of(1))])).await.unwrap();
        let (masked, _) = parent.stage_rows_ending(
            roots, BTreeMap::from([(row(b"masked"), Slots::default())]), DeadlineTransition::LineageMask,
        ).await.unwrap();
        let live = || folded(&[(b"masked", 1, 2)]);
        let born = child.stage_continued_birth(&carried(&parent, masked, BORN.at).await, live(), BORN).await.unwrap();
        assert!(child.all_slots(born).await.unwrap().is_empty());
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([2; 16], 5), system_time: Timestamp(5) };
        let (_, restored) = child.stage_rewind(born, RestoredDeadlines {
            folded: live(), cut, marker: Version(8), witnessed_upper: Timestamp(6),
        }).await.unwrap();
        assert!(restored.is_empty());
    }
}
