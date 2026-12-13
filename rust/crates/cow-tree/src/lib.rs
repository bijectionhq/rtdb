#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

pub mod errors;

use std::{
    collections::{BTreeMap, btree_map::Entry},
    future::Future,
    ops::Range,
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_value::object::PhysicalObjectName;
use rtdb_format::cow_page::{
    DecodedPage, Edge, LeafRows, MAX_FANOUT, MAX_LEAF_ROWS, MAX_PAGE_BYTES, Page,
    PageDescriptor, RootRef, Row, decode_referenced, digest, encode,
};
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
    rtdb_value::error::{Anomaly, Result},
};

pub enum Edit {
    Put(Row),
    Delete(Vec<u8>),
}

impl Edit {
    fn key(&self) -> &[u8] {
        match self {
            Self::Put(row) => &row.key,
            Self::Delete(key) => key,
        }
    }
}

pub trait Summary: Send + Sync {
    fn leaf(&self, rows: &[Row]) -> Vec<u8>;
    fn branch(&self, children: &[&[u8]]) -> Vec<u8>;
}

pub struct NoSummary;

impl Summary for NoSummary {
    fn leaf(&self, _: &[Row]) -> Vec<u8> {
        Vec::new()
    }
    fn branch(&self, _: &[&[u8]]) -> Vec<u8> {
        Vec::new()
    }
}

#[async_trait::async_trait]
pub trait PageReader: Send + Sync {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes>;
}

#[async_trait::async_trait]
pub trait AllocatedPageStore: PageReader {
    /// Commits the allocation and its child edges before writing the immutable page bytes.
    async fn put_allocated(&self, page: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName>;

    /// Commits a protected staged body's key custody, recording the units its part carries, before writing its immutable page.
    async fn put_staged_payload(
        &self, _page: PageDescriptor, _bytes: Bytes, _units: &rtdb_value::unit_digest::ProtectedUnits,
    ) -> Result<PhysicalObjectName> {
        Err(invalid("This page store does not hold staged payload keys"))
    }
}

async fn load(
    store: &dyn PageReader,
    root: &RootRef,
    edge: Option<&Edge>,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<(DecodedPage, Option<Arc<MemoryReservation>>)> {
    root.validate()?;
    let charge = memory
        .map(|memory| {
            memory.reserve(
                (root.length as usize)
                    .saturating_mul(4)
                    .saturating_add(4096),
            )
        })
        .transpose()?;
    let page = decode_referenced(store.get_page(root).await?, root)?;
    if let Some(edge) = edge
        && page.fences() != (edge.first.as_slice(), edge.last.as_slice())
    {
        return Err(invalid("Child contents differ from their branch fences"));
    }
    Ok((page, charge))
}

struct Writer<'a> {
    summary: &'a dyn Summary,
    memory: &'a Arc<MemoryBudget>,
    store: &'a dyn AllocatedPageStore,
    admit_leaf_edits: bool,
}

impl Writer<'_> {
    async fn write(&mut self, page: Page, height: u8) -> Result<Edge> {
        let (estimated, summary) = match &page {
            Page::Leaf(rows) => (
                rows.iter()
                    .map(|r| r.key.len() + r.value.len() + 32)
                    .sum::<usize>(),
                self.summary.leaf(rows),
            ),
            Page::Branch(children) => (
                children
                    .iter()
                    .map(|e| e.first.len() + e.last.len() + e.root.summary.len() + 80)
                    .sum::<usize>(),
                self.summary.branch(
                    &children
                        .iter()
                        .map(|e| e.root.summary.as_slice())
                        .collect::<Vec<_>>(),
                ),
            ),
        };
        if estimated as u64 > MAX_PAGE_BYTES {
            return Err(invalid("Page exceeds maximum encoded size"));
        }
        let _charge = self
            .memory
            .reserve(estimated.saturating_mul(3).saturating_add(4096))?;
        let bytes = encode(&page, height)?;
        let descriptor = PageDescriptor {
            digest: digest(&bytes),
            length: bytes.len() as u64,
            height,
        };
        descriptor.validate()?;
        let address = self.store.put_allocated(descriptor, bytes).await?;
        let root = RootRef {
            address,
            digest: descriptor.digest,
            length: descriptor.length,
            height,
            summary,
        };
        let (first, last) = page.fences();
        Ok(Edge {
            first: first.to_vec(),
            last: last.to_vec(),
            root,
        })
    }

    async fn leaves(&mut self, mut rows: Vec<Row>) -> Result<Vec<Edge>> {
        let mut children = Vec::new();
        let width = split_width(rows.len(), MAX_LEAF_ROWS);
        while rows.len() > width {
            let rest = rows.split_off(width);
            children.push(self.write(Page::Leaf(rows), 0).await?);
            rows = rest;
        }
        if !rows.is_empty() {
            children.push(self.write(Page::Leaf(rows), 0).await?);
        }
        Ok(children)
    }

    async fn branches(&mut self, mut children: Vec<Edge>, height: u8) -> Result<Vec<Edge>> {
        let mut parents = Vec::new();
        let width = split_width(children.len(), MAX_FANOUT);
        while children.len() > width {
            let rest = children.split_off(width);
            parents.push(self.write(Page::Branch(children), height).await?);
            children = rest;
        }
        if !children.is_empty() {
            parents.push(self.write(Page::Branch(children), height).await?);
        }
        Ok(parents)
    }

    fn merge_leaf(
        &self,
        rows: Vec<Row>,
        edits: &[Edit],
    ) -> Result<(Vec<Row>, Option<Arc<MemoryReservation>>)> {
        let scratch = self
            .admit_leaf_edits
            .then(|| {
                let bytes = edits.iter().fold(
                    rows.len().saturating_mul(2 * size_of::<Row>()),
                    |bytes, edit| {
                        bytes
                            .saturating_add(2 * size_of::<Row>())
                            .saturating_add(match edit {
                                Edit::Put(row) => row.key.len().saturating_add(row.value.len()),
                                Edit::Delete(_) => 0,
                            })
                    },
                );
                self.memory.reserve(bytes)
            })
            .transpose()?;
        Ok((merge(rows, edits), scratch))
    }

    fn rewrite<'a>(
        &'a mut self,
        root: &'a RootRef,
        edge: Option<&'a Edge>,
        edits: &'a [Edit],
        top: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Edge>>> + Send + 'a>> {
        Box::pin(async move {
            let (page, _charge) = load(self.store, root, edge, Some(self.memory)).await?;
            let children = match page {
                DecodedPage::Branch(children) => children.into_edges(None),
                DecodedPage::Leaf(rows) => {
                    let (rows, _merge) = self.merge_leaf(rows.into_rows(None), edits)?;
                    return self.leaves(rows).await;
                }
            };
            let mut updated = Vec::new();
            let mut remaining = edits;
            let mut children = children.into_iter().peekable();
            while let Some(child) = children.next() {
                let end = children.peek().map_or(remaining.len(), |next| {
                    remaining.partition_point(|edit| edit.key() < next.first.as_slice())
                });
                let (touching, rest) = remaining.split_at(end);
                remaining = rest;
                if touching.is_empty() {
                    updated.push(child);
                    continue;
                }
                if child.root.height == 0
                    && touching.iter().any(|edit| matches!(edit, Edit::Delete(_)))
                {
                    let (DecodedPage::Leaf(rows), _left) =
                        load(self.store, &child.root, Some(&child), Some(self.memory)).await?
                    else {
                        unreachable!()
                    };
                    let (mut rows, _merge) = self.merge_leaf(rows.into_rows(None), touching)?;
                    if !rows.is_empty()
                        && rows.len() < MAX_LEAF_ROWS / 2
                        && let Some(next) = children.peek()
                        && remaining.is_empty()
                    {
                        let (DecodedPage::Leaf(right), _right) =
                            load(self.store, &next.root, Some(next), Some(self.memory)).await?
                        else {
                            unreachable!()
                        };
                        if rows.len() + right.row_count() <= MAX_LEAF_ROWS {
                            rows.extend(right.into_rows(None));
                            children.next();
                            updated.extend(self.leaves(rows).await?);
                            continue;
                        }
                    }
                    updated.extend(self.leaves(rows).await?);
                } else {
                    updated.extend(
                        self.rewrite(&child.root, Some(&child), touching, false)
                            .await?,
                    );
                }
            }
            if top && updated.len() <= 1 {
                return Ok(updated);
            }
            self.branches(updated, root.height).await
        })
    }
}

fn split_width(count: usize, max: usize) -> usize {
    count.div_ceil(count.div_ceil(max).max(1))
}

fn merge(rows: Vec<Row>, edits: &[Edit]) -> Vec<Row> {
    let mut merged = Vec::with_capacity(rows.len().saturating_add(edits.len()));
    let mut rows = rows.into_iter().peekable();
    for edit in edits {
        while rows
            .peek()
            .is_some_and(|row| row.key.as_slice() < edit.key())
        {
            merged.push(rows.next().expect("one existing row was present"));
        }
        if rows
            .peek()
            .is_some_and(|row| row.key.as_slice() == edit.key())
        {
            rows.next();
        }
        if let Edit::Put(row) = edit {
            merged.push(row.clone());
        }
    }
    merged.extend(rows);
    merged
}

pub async fn apply(
    store: &dyn AllocatedPageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<RootRef>> {
    apply_edits(base, edits, None, summary, memory, store).await
}

/// Applies sorted edits whose key, value and vector allocations are already admitted.
pub async fn apply_admitted(
    store: &dyn AllocatedPageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Arc<MemoryReservation>,
    summary: &dyn Summary,
) -> Result<Option<RootRef>> {
    let memory = Arc::clone(input.budget());
    apply_edits(base, edits, Some(input), summary, &memory, store).await
}

async fn apply_edits(
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Option<Arc<MemoryReservation>>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
    store: &dyn AllocatedPageStore,
) -> Result<Option<RootRef>> {
    if edits.is_empty() {
        return Ok(base.cloned());
    }
    if edits.windows(2).any(|pair| pair[0].key() >= pair[1].key()) {
        return Err(invalid("Edits must be strictly ordered by key"));
    }
    let admit_leaf_edits = input.is_some();
    let workspace = if let Some(input) = &input {
        let retained = edits.iter().fold(
            edits.capacity().saturating_mul(size_of::<Edit>()),
            |bytes, edit| {
                bytes.saturating_add(match edit {
                    Edit::Put(row) => row.key.capacity().saturating_add(row.value.capacity()),
                    Edit::Delete(key) => key.capacity(),
                })
            },
        );
        if retained > input.bytes() {
            return Err(invalid("Edits exceed their received allocation"));
        }
        edits.iter().fold(4096usize, |bytes, edit| {
            bytes
                .saturating_add(128)
                .saturating_add(edit.key().len().saturating_mul(2))
                .saturating_add(if base.is_none() {
                    2 * size_of::<Row>()
                } else {
                    0
                })
        })
    } else {
        edits
            .iter()
            .fold(4096usize, |bytes, edit| {
                bytes
                    .saturating_add(128)
                    .saturating_add(edit.key().len())
                    .saturating_add(match edit {
                        Edit::Put(row) => row.value.len(),
                        Edit::Delete(_) => 0,
                    })
            })
            .saturating_mul(2)
    };
    let _workspace = memory.reserve(workspace)?;
    let mut writer = Writer {
        summary,
        memory,
        store,
        admit_leaf_edits,
    };
    let mut edges = if let Some(base) = base {
        let edges = writer.rewrite(base, None, &edits, true).await?;
        drop(edits);
        edges
    } else {
        let rows = edits
            .into_iter()
            .filter_map(|edit| match edit {
                Edit::Put(row) => Some(row),
                Edit::Delete(_) => None,
            })
            .collect();
        writer.leaves(rows).await?
    };
    drop(input);
    while edges.len() > 1 {
        let height = edges[0].root.height + 1;
        edges = writer.branches(edges, height).await?;
    }
    Ok(edges.pop().map(|edge| edge.root))
}

pub async fn scan(
    store: &dyn PageReader,
    root: &RootRef,
    range: Range<Vec<u8>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<Row>> {
    scan_where(store, root, range, &|_| true, memory).await
}

pub async fn scan_where(
    store: &dyn PageReader,
    root: &RootRef,
    range: Range<Vec<u8>>,
    admit: &(dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    let mut charge = memory.reserve(0)?;
    visit(store, root, range, admit, memory, |row| {
        let allocation = Arc::get_mut(&mut charge).expect("unpublished rows own their reservation");
        allocation.grow_to(
            allocation
                .bytes()
                .saturating_add(128)
                .saturating_add(row.key.len())
                .saturating_add(row.value.len()),
        )?;
        rows.push(row);
        Ok(true)
    })
    .await?;
    Ok(rows)
}

pub async fn visit(
    store: &dyn PageReader,
    root: &RootRef,
    range: Range<Vec<u8>>,
    admit: &(dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &Arc<MemoryBudget>,
    mut row: impl FnMut(Row) -> Result<bool> + Send,
) -> Result<()> {
    if range.start >= range.end || !admit(&root.summary) {
        return Ok(());
    }
    visit_page(store, root, None, Some(&range), admit, memory, &mut row).await?;
    Ok(())
}

/// Visits every leaf row in key order without collecting the tree into memory.
pub async fn visit_all(
    store: &dyn PageReader, root: &RootRef, memory: &Arc<MemoryBudget>,
    mut row: impl FnMut(Row) -> Result<bool> + Send,
) -> Result<()> {
    visit_page(store, root, None, None, &|_| true, memory, &mut row).await?;
    Ok(())
}

fn visit_page<'a, F: FnMut(Row) -> Result<bool> + Send + 'a>(
    store: &'a dyn PageReader,
    root: &'a RootRef,
    edge: Option<&'a Edge>,
    range: Option<&'a Range<Vec<u8>>>,
    admit: &'a (dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &'a Arc<MemoryBudget>,
    row: &'a mut F,
) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        let (page, _charge) = load(store, root, edge, Some(memory)).await?;
        match page {
            DecodedPage::Leaf(rows) => {
                // Release the page owner's storage reservation before the visitor does its own admission.
                for value in rows.into_rows(range) {
                    if !row(value)? {
                        return Ok(false);
                    }
                }
            }
            DecodedPage::Branch(children) => {
                // Child fetches may need the cache reservation released by consuming the branch.
                let children = children.into_edges(range);
                for child in children.iter().filter(|child| admit(&child.root.summary)) {
                    if !visit_page(store, &child.root, Some(child), range, admit, memory, row)
                        .await?
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    })
}

pub async fn reachable(store: &dyn PageReader, root: &RootRef) -> Result<Vec<RootRef>> {
    reachable_many(store, [root.clone()]).await
}

pub async fn reachable_many(store: &dyn PageReader, roots: impl IntoIterator<Item = RootRef>) -> Result<Vec<RootRef>> {
    let mut visited = BTreeMap::new();
    let mut pending: Vec<_> = roots.into_iter().map(|root| (root, None)).collect();
    while let Some((reference, edge)) = pending.pop() {
        let Entry::Vacant(entry) =
            visited.entry((reference.address, reference.digest, reference.length, reference.height))
        else {
            continue;
        };
        let (page, _) = load(store, &reference, edge.as_ref(), None).await?;
        if let DecodedPage::Branch(children) = page {
            pending.extend(
                children
                    .into_edges(None)
                    .into_iter()
                    .map(|edge| (edge.root.clone(), Some(edge))),
            );
        }
        entry.insert(reference);
    }
    Ok(visited.into_values().collect())
}

/// Depth-first reachability over one authenticated tree. Pending edges are bounded by the encoded height and fanout.
pub struct ReachablePages {
    root: Option<RootRef>,
    pending: Vec<Edge>,
}

impl ReachablePages {
    pub fn new(root: &RootRef) -> Self {
        Self { root: Some(root.clone()), pending: Vec::new() }
    }

    pub async fn next(&mut self, store: &dyn PageReader) -> Result<Option<(RootRef, Option<LeafRows>)>> {
        let edge = self.pending.pop();
        let Some(root) = edge.as_ref().map(|edge| edge.root.clone()).or_else(|| self.root.take()) else {
            return Ok(None);
        };
        let (page, _) = load(store, &root, edge.as_ref(), None).await?;
        let rows = match page {
            DecodedPage::Branch(children) => {
                self.pending.extend(children.into_edges(None).into_iter().rev());
                None
            }
            DecodedPage::Leaf(rows) => Some(rows),
        };
        Ok(Some((root, rows)))
    }
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::COW_TREE_ERROR, message.to_string())
}

/// An in-memory single-object [`AllocatedPageStore`] packing every `CowTree` page sequentially into one buffer
/// (Pass K K-05, K-06r, K-29).
///
/// Each page's `PhysicalObjectName.sequence` records its byte offset within the packed object; `database_id` is nil.
#[derive(Default)]
pub struct PackedPageStore {
    bytes: parking_lot::Mutex<Vec<u8>>,
}

impl PackedPageStore {
    /// Reads the pages of an already packed object, such as one `into_bytes` returned.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self { bytes: parking_lot::Mutex::new(bytes) }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes.into_inner()
    }
}

#[async_trait::async_trait]
impl PageReader for PackedPageStore {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        let start = usize::try_from(page.address.sequence).map_err(|_| invalid("Packed page offset out of range"))?;
        let length = usize::try_from(page.length).map_err(|_| invalid("Packed page length out of range"))?;
        let end = start.checked_add(length).ok_or_else(|| invalid("Packed page range overflow"))?;
        let bytes = self.bytes.lock();
        if end > bytes.len() {
            return Err(invalid("Packed page lies outside its object"));
        }
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for PackedPageStore {
    async fn put_allocated(&self, _page: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        let mut buffer = self.bytes.lock();
        let offset = u64::try_from(buffer.len()).map_err(|_| invalid("Packed object exceeded u64 offset"))?;
        buffer.extend_from_slice(&bytes);
        Ok(PhysicalObjectName { database_id: uuid::Uuid::nil(), sequence: offset })
    }

    async fn put_staged_payload(
        &self, page: PageDescriptor, bytes: Bytes, _units: &rtdb_value::unit_digest::ProtectedUnits,
    ) -> Result<PhysicalObjectName> {
        self.put_allocated(page, bytes).await
    }
}

/// Reads packed single-object `CowTree` pages through the node's [`BufferPool`], each page a range of the object
/// charged to the pool for as long as the read lasts (Pass K §2, K-26).
pub struct ResidencyPageReader {
    residency: Arc<BufferPool>,
    object: ObjectKey,
}

impl ResidencyPageReader {
    pub fn new(residency: Arc<BufferPool>, object: ObjectKey) -> Self {
        Self { residency, object }
    }
}

#[async_trait::async_trait]
impl PageReader for ResidencyPageReader {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        let offset = page.address.sequence;
        let length = u32::try_from(page.length).map_err(|_| invalid("Cow page length exceeds u32"))?;
        let range = offset..offset.saturating_add(u64::from(length));
        let lease = self.residency.get_range(&self.object, range).await.map_err(Anomaly::from)?;
        Ok(Bytes::copy_from_slice(lease.as_slice()))
    }
}

#[cfg(test)]
mod packed_residency_tests {
    use super::*;
    use rtdb_unit_store::unit_name::UnitName;

    #[tokio::test]
    async fn packed_cow_tree_round_trips_through_node_residency() {
        let memory = MemoryBudget::new(16 << 20);
        let packed = PackedPageStore::default();
        let edits: Vec<_> = (0u32..40)
            .map(|i| Edit::Put(Row { key: i.to_be_bytes().to_vec(), value: vec![i as u8; 8] }))
            .collect();
        let root = apply(&packed, None, edits, &NoSummary, &memory).await.unwrap().unwrap();
        let bytes = Bytes::from(packed.into_bytes());

        let store = rtdb_unit_store::memory::writer();
        let object = ObjectKey::new("~objects/tables/docs/artefacts/l01-rc-b00/ordered-index/d1/00000000000000000000000000000001.16").unwrap();
        store.put_unit(&UnitName::new(object.clone()).unwrap(), &rtdb_seal::layout::FIXED, bytes).await.unwrap();
        let residency = Arc::new(BufferPool::new(store, 4 << 20, rtdb_effects::system::monotonic()));
        let reader = ResidencyPageReader::new(Arc::clone(&residency), object);

        let rows = scan(&reader, &root, 5u32.to_be_bytes().to_vec()..12u32.to_be_bytes().to_vec(), &memory).await.unwrap();
        assert_eq!(rows.len(), 7);
        assert_eq!(rows[0].key, 5u32.to_be_bytes());
        assert_eq!(rows[6].key, 11u32.to_be_bytes());
    }

    #[tokio::test]
    async fn packed_bytes_with_a_trailer_read_back_through_from_bytes() {
        let memory = MemoryBudget::new(16 << 20);
        let packed = PackedPageStore::default();
        let edits: Vec<_> = (0u32..40)
            .map(|i| Edit::Put(Row { key: i.to_be_bytes().to_vec(), value: vec![i as u8; 8] }))
            .collect();
        let root = apply(&packed, None, edits, &NoSummary, &memory).await.unwrap().unwrap();
        let mut bytes = packed.into_bytes();
        bytes.extend_from_slice(b"TRAILER!");

        let reread = PackedPageStore::from_bytes(bytes);
        let rows = scan(&reread, &root, 5u32.to_be_bytes().to_vec()..12u32.to_be_bytes().to_vec(), &memory).await.unwrap();
        assert_eq!(rows.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
            (5u32..12).map(|i| i.to_be_bytes().to_vec()).collect::<Vec<_>>());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    use super::*;
    use rtdb_format::cow_page::page_children;
    use uuid::Uuid;

    #[derive(Default)]
    struct AllocatedPages {
        allocated: Mutex<BTreeMap<PhysicalObjectName, Bytes>>,
        next: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl PageReader for AllocatedPages {
        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            self.allocated
                .lock()
                .unwrap()
                .get(&page.address)
                .cloned()
                .ok_or_else(|| {
                    Anomaly::from_code(rtdb_value::error::Code::new("test/missing", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound)), "Page missing")
                })
        }
    }

    #[async_trait::async_trait]
    impl AllocatedPageStore for AllocatedPages {
        async fn put_allocated(
            &self,
            page: PageDescriptor,
            bytes: Bytes,
        ) -> Result<PhysicalObjectName> {
            for child in page_children(bytes.clone(), page)? {
                self.get_page(&child).await?;
            }
            let name = PhysicalObjectName {
                database_id: Uuid::from_u128(0x00000000_0000_4000_8000_000000000001),
                sequence: self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            };
            assert!(self.allocated.lock().unwrap().insert(name, bytes).is_none());
            Ok(name)
        }
    }

    struct Maximum;
    impl Summary for Maximum {
        fn leaf(&self, rows: &[Row]) -> Vec<u8> {
            rows.iter().map(|row| &row.value).max().unwrap().clone()
        }
        fn branch(&self, children: &[&[u8]]) -> Vec<u8> {
            children.iter().max().unwrap().to_vec()
        }
    }
    fn key(i: usize) -> Vec<u8> {
        (i as u32).to_be_bytes().to_vec()
    }
    fn put(i: usize) -> Edit {
        Edit::Put(Row {
            key: key(i),
            value: key(i),
        })
    }

    #[tokio::test]
    async fn allocated_pages_with_equal_bytes_retire_independently() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let first = apply(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        let second = apply(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.address, second.address);
        store.allocated.lock().unwrap().remove(&first.address).unwrap();
        assert!(scan(&store, &first, key(0)..key(1), &memory).await.is_err());
        assert_eq!(
            scan(&store, &second, key(0)..key(1), &memory)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn reclamation_page_edges_require_authenticated_page_bytes() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(
            &store,
            None,
            (0..=MAX_LEAF_ROWS).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        let bytes = store.get_page(&root).await.unwrap();
        let children = page_children(bytes.clone(), root.descriptor()).unwrap();
        let mut closure = BTreeSet::from([root.address]);
        assert_eq!(children.len(), 2);
        for child in children {
            let bytes = store.get_page(&child).await.unwrap();
            assert!(page_children(bytes, child.descriptor()).unwrap().is_empty());
            closure.insert(child.address);
        }
        assert_eq!(closure.len(), 3);

        assert!(page_children(bytes.slice(1..), root.descriptor()).is_err());
        let mut corrupt = bytes.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        assert!(page_children(corrupt.clone().into(), root.descriptor()).is_err());
        let mut malformed = root.descriptor();
        malformed.digest = digest(&corrupt);
        assert!(page_children(corrupt.into(), malformed).is_err());
    }

    #[tokio::test]
    async fn owned_scan_results_require_admission_beyond_the_leaf_bytes() {
        let store = AllocatedPages::default();
        let page = Page::Leaf(
            (0..4)
                .map(|i| Row {
                    key: key(i),
                    value: key(i + 10),
                })
                .collect(),
        );
        let bytes = encode(&page, 0).unwrap();
        let descriptor = PageDescriptor {
            digest: digest(&bytes),
            length: bytes.len() as u64,
            height: 0,
        };
        let address = store.put_allocated(descriptor, bytes.clone()).await.unwrap();
        let root = RootRef {
            address,
            digest: descriptor.digest,
            length: descriptor.length,
            height: 0,
            summary: Vec::new(),
        };
        let page_only = MemoryBudget::new(bytes.len() * 4 + 4096);
        assert!(
            scan(&store, &root, key(1)..key(3), &page_only)
                .await
                .is_err()
        );
        assert_eq!(page_only.used_bytes(), 0);
    }

    #[tokio::test]
    async fn range_pruning_and_updates_reuse_untouched_pages() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let count = 3 * MAX_LEAF_ROWS;
        let root = apply(
            &store,
            None,
            (0..count).map(put).collect(),
            &Maximum,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(root, RootRef::decode(&root.encode()).unwrap());
        let old_pages = reachable(&store, &root).await.unwrap();
        let cutoff = key(count - MAX_LEAF_ROWS);
        let exact = scan(&store, &root, cutoff.clone()..key(count), &memory)
            .await
            .unwrap();
        assert_eq!(exact.len(), MAX_LEAF_ROWS);
        assert_eq!(
            scan_where(
                &store,
                &root,
                key(0)..key(count),
                &|summary| summary >= cutoff.as_slice(),
                &memory
            )
            .await
            .unwrap(),
            exact
        );
        let next = apply(
            &store,
            Some(&root),
            vec![Edit::Put(Row {
                key: key(0),
                value: key(11),
            })],
            &Maximum,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        let new_pages = reachable(&store, &next).await.unwrap();
        assert_eq!(
            new_pages
                .iter()
                .filter(|page| old_pages.contains(page))
                .count(),
            2
        );
        assert_eq!(
            scan(&store, &root, key(0)..key(1), &memory).await.unwrap()[0].value,
            key(0)
        );
        assert_eq!(
            scan(&store, &next, key(0)..key(1), &memory).await.unwrap()[0].value,
            key(11)
        );
    }

    #[tokio::test]
    async fn deletes_merge_leaves_and_remove_an_empty_root() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(root.height, 1);
        let root = apply(
            &store,
            Some(&root),
            vec![Edit::Delete(key(0)), Edit::Delete(key(1))],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(root.height, 0);
        let root = apply(
            &store,
            Some(&root),
            (2..MAX_LEAF_ROWS + 1)
                .map(|i| Edit::Delete(key(i)))
                .collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        assert!(root.is_none());
    }

    #[tokio::test]
    async fn a_tampered_child_is_rejected_when_walked() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        let pages = reachable(&store, &root).await.unwrap();
        let child = pages.into_iter().find(|page| page.address != root.address).unwrap();
        let mut held = store.allocated.lock().unwrap().get(&child.address).unwrap().to_vec();
        held[0] ^= 1;
        store.allocated.lock().unwrap().insert(child.address, held.into());
        assert!(reachable(&store, &root).await.is_err());
        assert!(
            scan(&store, &root, key(0)..key(MAX_LEAF_ROWS + 1), &memory)
                .await
                .is_err()
        );
    }
}
