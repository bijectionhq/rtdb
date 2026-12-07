use std::{collections::BTreeMap, sync::{Arc, atomic::{AtomicU64, Ordering}}};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::object_keys::PhysicalObjectName;
use rtdb_format::cow_page::{PageDescriptor, PageDigest, RootRef, Row, digest};
use rtdb_log::deadline::{RowDeadlineRoots, row::{Armed, FiredPending, Slot, Slots}};
use rtdb_store::{Condition, register::{Db, Pool, RegisterStore, decode_envelope, encode_envelope}};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::cow_tree::{self, AllocatedPageStore, Edit, NoSummary, PageReader};

const ROW_DEADLINE_INDEX_FORMAT: u32 = 2;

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
}

/// The folded system table storing per-row deadline edits and row-delete clear markers so
/// row-deadline slots rewind with their rows on an in-place restore.
pub fn row_deadlines_table() -> TableRef {
    TableRef::new(rtdb_fold_core::temporal::time_map::SCHEMA, "row_deadlines")
}

pub const ROW_DEADLINE_COLUMNS: [&str; 2] = ["_id", "v"];
pub const ROW_DEADLINE_VALUE_COLUMN: &str = "v";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct FoldedSlotKey {
    row: RowAddress,
    role: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FoldedRowDeadline {
    Armed { row: RowAddress, role: String, armed: Armed },
    Cleared(RowAddress),
}

pub fn row_deadline_slot_id(row: &RowAddress, role: &str) -> Result<EntityId> {
    let key = encode_envelope(ROW_DEADLINE_INDEX_FORMAT, &FoldedSlotKey { row: row.clone(), role: role.to_owned() })?;
    Ok(EntityId::Binary(key))
}

pub fn row_deadline_armed_cells(row: &RowAddress, role: &str, armed: Armed) -> Result<StructFields<Value>> {
    let id = row_deadline_slot_id(row, role)?;
    let value = encode_envelope(ROW_DEADLINE_INDEX_FORMAT, &FoldedRowDeadline::Armed {
        row: row.clone(), role: role.to_owned(), armed,
    })?;
    Ok(StructFields::from([
        ("_id".to_owned(), id.as_value()),
        (ROW_DEADLINE_VALUE_COLUMN.to_owned(), Value::Binary(value)),
    ]))
}

pub fn row_deadline_cleared_cells(row: &RowAddress) -> Result<StructFields<Value>> {
    let id = row_deadline_slot_id(row, "")?;
    let value = encode_envelope(ROW_DEADLINE_INDEX_FORMAT, &FoldedRowDeadline::Cleared(row.clone()))?;
    Ok(StructFields::from([
        ("_id".to_owned(), id.as_value()),
        (ROW_DEADLINE_VALUE_COLUMN.to_owned(), Value::Binary(value)),
    ]))
}

pub fn decode_folded_row_deadline(bytes: &[u8]) -> Result<FoldedRowDeadline> {
    decode_envelope(ROW_DEADLINE_INDEX_FORMAT, bytes)
}

/// Deterministic replacement event identity derived from an in-place restore marker `(restore_at, cap_position)`.
/// Used when a row deadline that fired above the restore cap comes back armed after the restore (rtdb-8c).
pub fn restored_deadline_event_id(previous: Uuid, restore_at: u64, cap_position: u64) -> Uuid {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/row-deadline-restored\0");
    digest.update(previous.as_bytes());
    digest.update(restore_at.to_be_bytes());
    digest.update(cap_position.to_be_bytes());
    let bytes: [u8; 32] = digest.finalize().into();
    let mut id: [u8; 16] = bytes[..16].try_into().expect("a SHA-256 digest has sixteen bytes");
    if id == [0; 16] || id == *previous.as_bytes() {
        id[0] ^= 1;
    }
    uuid::Builder::from_custom_bytes(id).into_uuid()
}

/// Reconciles the folded row-deadline slots at `cap` against the pre-restore slot index.
///
/// Restore rules (rtdb-8c):
/// - (a) A deadline armed above the cap is absent from `folded` and is dropped.
/// - (b) A deadline disarmed or moved above the cap returns as it was at the cap.
/// - (c) A deadline that fired above the cap (`fired_at_micros > cap`, or an elapsed deadline that may have fired
///   before being disarmed or moved above the cap) comes back armed with a new event id derived from the restore
///   marker `(restore_at, cap_position)`, and its stale `FiredPending` is dropped.
/// - (d) A deadline that fired at or before the cap (`fired_at_micros <= cap`) keeps its `FiredPending`; no stale
///   `FiredPending` from above the cap survives.
pub fn reconcile_restored_slots(
    folded: BTreeMap<RowAddress, BTreeMap<String, Armed>>,
    pre_restore: &BTreeMap<RowAddress, Slots>,
    cap: Timestamp,
    restore_at: u64,
    cap_position: u64,
    witnessed_upper: Timestamp,
) -> BTreeMap<RowAddress, Slots> {
    let mut restored = BTreeMap::new();
    for (row, roles) in folded {
        let pre = pre_restore.get(&row);
        let mut next = BTreeMap::new();
        for (role, folded_armed) in roles {
            let slot = match pre.and_then(|slots| slots.get(&role)) {
                Some(Slot::FiredPending(fired))
                    if fired.armed.event_id == folded_armed.event_id && fired.fired_at_micros <= cap.0 =>
                {
                    Slot::FiredPending(fired)
                }
                Some(Slot::FiredPending(_)) => {
                    let event_id = restored_deadline_event_id(folded_armed.event_id, restore_at, cap_position);
                    Slot::Armed(Armed { at_micros: folded_armed.at_micros, event_id })
                }
                Some(Slot::Armed(current))
                    if current.event_id == folded_armed.event_id && current.at_micros == folded_armed.at_micros =>
                {
                    Slot::Armed(current)
                }
                _ if folded_armed.at_micros <= witnessed_upper.0 => {
                    let event_id = restored_deadline_event_id(folded_armed.event_id, restore_at, cap_position);
                    Slot::Armed(Armed { at_micros: folded_armed.at_micros, event_id })
                }
                _ => Slot::Armed(folded_armed),
            };
            next.insert(role, slot);
        }
        if !next.is_empty() {
            restored.insert(row, Slots::from_entries(next));
        }
    }
    restored
}

pub fn armed_timers(slots: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = Vec::new();
    for (row, entry) in slots {
        for (role, armed) in entry.armed() {
            timers.push(RowDeadlineTimer {
                table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
                at_micros: armed.at_micros, event_id: armed.event_id,
            });
        }
    }
    timers
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct RowAddress {
    pub table: TableRef,
    pub row_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct FiredPosition {
    pub fired_at_micros: i64,
    pub event_id: Uuid,
}

impl FiredPosition {
    fn key(self) -> Vec<u8> {
        let time = (self.fired_at_micros as u64) ^ (1 << 63);
        [time.to_be_bytes().as_slice(), self.event_id.as_bytes()].concat()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FiredRow {
    pub row: RowAddress,
    pub role: String,
    pub slot: FiredPending,
}

impl FiredRow {
    pub fn position(&self) -> FiredPosition {
        fired_position(self.slot)
    }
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
        if self.objects.put_if(key, bytes.clone(), Condition::Absent).await?.applied().is_none()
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

impl<'a> RowDeadlineIndex<'a> {
    pub fn new(objects: &'a RegisterStore, memory: &'a Arc<MemoryBudget>, pool: &Pool, database: Db) -> Self {
        let prefix = format!("due/{pool}/row-deadlines/{database}");
        Self {
            pages: DeadlinePages { objects, prefix, allocation: Uuid::new_v4(), next: AtomicU64::new(0) },
            memory,
        }
    }

    pub async fn copy_from(&self, source: &Self, roots: RowDeadlineRoots) -> Result<()> {
        for root in [roots.slots, roots.fired].into_iter().flatten() {
            let root = PageDigest(root);
            let (reference, root_bytes) = source.pages.root_at(root).await?;
            for page in cow_tree::reachable(&source.pages, &reference).await? {
                let bytes = source.pages.get_page(&page).await?;
                if digest(&bytes) != page.digest {
                    return Err(invalid("The deadline index page differs from its address"));
                }
                self.pages.put_copied(&page, bytes).await?;
            }
            self.pages.create(&self.pages.key(root, "roots"), root_bytes).await?;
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
            cow_tree::visit(&self.pages, &root, start..vec![u8::MAX], &|_| true, self.memory, |row| {
                rows.push(row);
                Ok(rows.len() < PAGE)
            }).await?;
            let complete = rows.len() < PAGE;
            start = rows.last().map_or_else(Vec::new, |row| strictly_after(row.key.clone()));
            for row in rows {
                let address: RowAddress = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.key)?;
                let slots: Slots = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
                for (role, armed) in slots.armed() {
                    visit(RowDeadlineTimer {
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
            cow_tree::visit(&self.pages, &root, start..vec![u8::MAX], &|_| true, self.memory, |row| {
                rows.push(row);
                Ok(rows.len() < PAGE)
            }).await?;
            let complete = rows.len() < PAGE;
            start = rows.last().map_or_else(Vec::new, |row| strictly_after(row.key.clone()));
            for row in rows {
                let address: RowAddress = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.key)?;
                let slots: Slots = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
                if !slots.is_empty() {
                    out.insert(address, slots);
                }
            }
            if complete { return Ok(out); }
        }
    }

    pub async fn slots(&self, roots: RowDeadlineRoots, row: &RowAddress) -> Result<Slots> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Slots::default()) };
        self.read_slots(&root, &slot_key(row)?).await
    }

    async fn read_slots(&self, root: &RootRef, key: &[u8]) -> Result<Slots> {
        let range = key.to_vec()..strictly_after(key.to_vec());
        let rows = cow_tree::scan(&self.pages, root, range, self.memory).await?;
        rows.first().map_or_else(|| Ok(Slots::default()), |row| decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.value))
    }

    /// Builds both indexes for the changed rows. Readers see the new versions together when the head commits their roots.
    pub async fn stage_rows(&self, roots: RowDeadlineRoots, changes: BTreeMap<RowAddress, Slots>) -> Result<RowDeadlineRoots> {
        let base = self.pages.root(roots.slots).await?;
        let mut slot_edits = BTreeMap::new();
        let mut fired_edits = BTreeMap::new();
        for (row, next) in changes {
            let key = slot_key(&row)?;
            let before = match &base {
                Some(root) => self.read_slots(root, &key).await?,
                None => Slots::default(),
            };
            if before == next { continue; }
            let previous = before.pending().collect::<BTreeMap<_, _>>();
            let pending = next.pending().collect::<BTreeMap<_, _>>();
            for (role, fired) in &previous {
                if pending.get(role) != Some(fired) {
                    fired_edits.insert(fired_position(*fired).key(), None);
                }
            }
            for (role, slot) in pending {
                if previous.get(role) == Some(&slot) { continue; }
                let fired = FiredRow { row: row.clone(), role: role.to_owned(), slot };
                fired_edits.insert(fired.position().key(), Some(encode_envelope(ROW_DEADLINE_INDEX_FORMAT, &fired)?));
            }
            let slots = (!next.is_empty()).then(|| encode_envelope(ROW_DEADLINE_INDEX_FORMAT, &next)).transpose()?;
            slot_edits.insert(key, slots);
        }
        let slots = self.apply(roots.slots, base.as_ref(), slot_edits).await?;
        let fired_base = self.pages.root(roots.fired).await?;
        let fired = self.apply(roots.fired, fired_base.as_ref(), fired_edits).await?;
        Ok(RowDeadlineRoots { slots, fired })
    }

    pub async fn stage_fire(&self, roots: RowDeadlineRoots, row: RowAddress, role: &str, event_id: Uuid, witnessed_micros: i64)
        -> Result<Option<(RowDeadlineRoots, FiredRow)>>
    {
        let mut slots = self.slots(roots, &row).await?;
        let Some(slot) = slots.fire(role, event_id, witnessed_micros) else { return Ok(None) };
        let roots = self.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await?;
        Ok(Some((roots, FiredRow { row, role: role.to_owned(), slot })))
    }

    pub async fn fired_at(&self, root: Option<[u8; 32]>, position: FiredPosition) -> Result<Option<FiredRow>> {
        let Some(root) = self.pages.root(root).await? else { return Ok(None) };
        let key = position.key();
        let rows = cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
        let Some(row) = rows.first() else { return Ok(None); };
        let fired: FiredRow = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
        if fired.position() != position { return Err(invalid("The fired address differs from its indexed position")); }
        Ok(Some(fired))
    }

    /// Visits the exact fired root in firing order. The visitor may stop once it has enough visible rows.
    pub async fn visit_fired(&self, root: Option<[u8; 32]>, after: Option<FiredPosition>, mut visit: impl FnMut(FiredRow) -> Result<bool> + Send)
        -> Result<()>
    {
        let Some(root) = self.pages.root(root).await? else { return Ok(()) };
        let range = after.map_or_else(Vec::new, |position| strictly_after(position.key()))..vec![255; 25];
        cow_tree::visit(&self.pages, &root, range, &|_| true, self.memory, |row| {
            let fired: FiredRow = decode_envelope(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
            if fired.position().key() != row.key { return Err(invalid("The fired address differs from its indexed position")); }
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

fn slot_key(row: &RowAddress) -> Result<Vec<u8>> { encode_envelope(ROW_DEADLINE_INDEX_FORMAT, row) }

fn fired_position(fired: FiredPending) -> FiredPosition {
    FiredPosition { fired_at_micros: fired.fired_at_micros, event_id: fired.armed.event_id }
}

fn strictly_after(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}

fn invalid(message: &str) -> Anomaly { Anomaly::fault("rtdb.fold/row-deadline-index", message) }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::deadline::row::Edit;
    use rtdb_testkit::memory_store::MemoryStore;

    fn row(key: &[u8]) -> RowAddress {
        RowAddress { table: TableRef::new("public", "reservations"), row_key: key.to_vec() }
    }

    #[tokio::test]
    async fn a_cold_reader_lists_fired_slots_in_order_until_they_are_acknowledged_or_deleted() {
        let objects = RegisterStore::new(Arc::new(MemoryStore::default()));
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
        cold.visit_fired(fired_roots.fired, None, |entry| { page.push(entry); Ok(false) }).await.unwrap();
        assert_eq!(page.iter().map(|due| &due.row).collect::<Vec<_>>(), vec![&first]);
        let after = page[0].position();
        cold.visit_fired(fired_roots.fired, Some(after), |entry| { page.push(entry); Ok(true) }).await.unwrap();
        assert_eq!(page.iter().map(|due| &due.row).collect::<Vec<_>>(), vec![&first, &second]);

        let mut acknowledge = cold.slots(fired_roots, &first).await.unwrap();
        acknowledge.edit("expire", Edit::Cancel { event_id: first_event }, || unreachable!()).unwrap();
        let retired = cold.stage_rows(fired_roots, BTreeMap::from([(first, acknowledge), (second, Slots::default())])).await.unwrap();
        assert_eq!(retired, RowDeadlineRoots::default());
    }

    #[test]
    fn a_deadline_index_entry_refuses_an_unknown_or_millisecond_format() {
        let previous = encode_envelope(ROW_DEADLINE_INDEX_FORMAT - 1, &Slots::default()).unwrap();
        assert_eq!(decode_envelope::<Slots>(ROW_DEADLINE_INDEX_FORMAT, &previous).unwrap_err().code, "rtdb.directory/format-unsupported");
        let encoded = encode_envelope(ROW_DEADLINE_INDEX_FORMAT + 1, &Slots::default()).unwrap();
        assert_eq!(decode_envelope::<Slots>(ROW_DEADLINE_INDEX_FORMAT, &encoded).unwrap_err().code, "rtdb.directory/format-unsupported");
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
}
