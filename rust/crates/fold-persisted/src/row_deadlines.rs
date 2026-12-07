use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::cow_page::{PageAddress, PageDigest, RootRef, Row, digest};
use rtdb_log::deadline::{RowDeadlineRoots, row::{FiredPending, Slots}};
use rtdb_store::{Condition, directory::{Db, Pool, RegisterObjects, obligations::RowDeadlineTimer, registers::{decode_at, encode_at}}};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cow_tree::{self, DigestPageStore, Edit, NoSummary, PageReader};

const ROW_DEADLINE_INDEX_FORMAT: u32 = 2;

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
    objects: &'a RegisterObjects,
    prefix: String,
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

    async fn root(&self, root: Option<[u8; 32]>) -> Result<Option<RootRef>> {
        let Some(expected) = root.map(PageDigest) else { return Ok(None) };
        Ok(Some(self.root_at(expected).await?.0))
    }

    async fn root_at(&self, expected: PageDigest) -> Result<(RootRef, Bytes)> {
        let bytes = self.get(&self.key(expected, "roots")).await?;
        if digest(&bytes) != expected { return Err(invalid("The deadline index root differs from its address")); }
        let root = RootRef::decode(&bytes)?;
        if root.address != PageAddress::Digest { return Err(invalid("The deadline index root must be addressed by digest")); }
        Ok((root, bytes))
    }
}

#[async_trait::async_trait]
impl PageReader for DeadlinePages<'_> {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        if page.address != PageAddress::Digest { return Err(invalid("The deadline index page must be addressed by digest")); }
        self.get(&self.key(page.digest, "pages")).await
    }
}

#[async_trait::async_trait]
impl DigestPageStore for DeadlinePages<'_> {
    async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
        self.create(&self.key(digest, "pages"), bytes).await
    }
}

pub struct RowDeadlineIndex<'a> {
    pages: DeadlinePages<'a>,
    memory: &'a Arc<MemoryBudget>,
}

impl<'a> RowDeadlineIndex<'a> {
    pub fn new(objects: &'a RegisterObjects, memory: &'a Arc<MemoryBudget>, pool: &Pool, database: Db) -> Self {
        let prefix = format!("due/{pool}/row-deadlines/{database}");
        Self { pages: DeadlinePages { objects, prefix }, memory }
    }

    pub async fn copy_from(&self, source: &Self, roots: RowDeadlineRoots) -> Result<()> {
        for root in [roots.slots, roots.fired].into_iter().flatten() {
            let root = PageDigest(root);
            let (reference, root_bytes) = source.pages.root_at(root).await?;
            for page in cow_tree::reachable(&source.pages, &reference).await? {
                let bytes = source.pages.get(&source.pages.key(page, "pages")).await?;
                if digest(&bytes) != page {
                    return Err(invalid("The deadline index page differs from its address"));
                }
                self.pages.put(page, bytes).await?;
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
                let address: RowAddress = decode_at(ROW_DEADLINE_INDEX_FORMAT, &row.key)?;
                let slots: Slots = decode_at(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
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

    pub async fn slots(&self, roots: RowDeadlineRoots, row: &RowAddress) -> Result<Slots> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Slots::default()) };
        self.read_slots(&root, &slot_key(row)?).await
    }

    async fn read_slots(&self, root: &RootRef, key: &[u8]) -> Result<Slots> {
        let range = key.to_vec()..strictly_after(key.to_vec());
        let rows = cow_tree::scan(&self.pages, root, range, self.memory).await?;
        rows.first().map_or_else(|| Ok(Slots::default()), |row| decode_at(ROW_DEADLINE_INDEX_FORMAT, &row.value))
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
                fired_edits.insert(fired.position().key(), Some(encode_at(ROW_DEADLINE_INDEX_FORMAT, &fired)?));
            }
            let slots = (!next.is_empty()).then(|| encode_at(ROW_DEADLINE_INDEX_FORMAT, &next)).transpose()?;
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
        let fired: FiredRow = decode_at(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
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
            let fired: FiredRow = decode_at(ROW_DEADLINE_INDEX_FORMAT, &row.value)?;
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
        let (root, _) = cow_tree::apply(&self.pages, base, edits, &NoSummary, self.memory).await?;
        let Some(root) = root else { return Ok(None) };
        let bytes = Bytes::from(root.encode());
        let digest = digest(&bytes);
        self.pages.create(&self.pages.key(digest, "roots"), bytes).await?;
        Ok(Some(digest.0))
    }
}

fn slot_key(row: &RowAddress) -> Result<Vec<u8>> { encode_at(ROW_DEADLINE_INDEX_FORMAT, row) }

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
        let objects = RegisterObjects::new(Arc::new(MemoryStore::default()));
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
        let previous = encode_at(ROW_DEADLINE_INDEX_FORMAT - 1, &Slots::default()).unwrap();
        assert_eq!(decode_at::<Slots>(ROW_DEADLINE_INDEX_FORMAT, &previous).unwrap_err().code, "rtdb.directory/format-unsupported");
        let encoded = encode_at(ROW_DEADLINE_INDEX_FORMAT + 1, &Slots::default()).unwrap();
        assert_eq!(decode_at::<Slots>(ROW_DEADLINE_INDEX_FORMAT, &encoded).unwrap_err().code, "rtdb.directory/format-unsupported");
    }
}
