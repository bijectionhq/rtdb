use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    future::Future,
    ops::Range,
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use rtdb_format::cow_page::{COW_TREE_ERROR, DecodedPage, Edge, MAX_FANOUT, MAX_LEAF_ROWS, MAX_PAGE_BYTES, Page, PageAddress, PageDigest, RootRef, Row, decode_referenced, digest, encode};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::object_keys::PhysicalObjectName;
use uuid::Uuid;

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
pub trait DigestPageStore: PageReader {
    async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()>;
}

#[async_trait::async_trait]
pub trait AllocatedPageStore: PageReader {
    /// Commits the allocation and its child edges before writing the immutable page bytes.
    async fn put_allocated(&self, reference: &RootRef, bytes: Bytes) -> Result<PhysicalObjectName>;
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
    written: BTreeSet<PageDigest>,
    writes: PageWrites<'a>,
    admit_leaf_edits: bool,
}

/// How a build names the pages it writes.
#[derive(Clone, Copy)]
enum PageWrites<'a> {
    /// By the digest of the page's plaintext, which embeds one random salt per build, so the name of a page cannot be
    /// confirmed from a guess at its rows.
    SaltedDigest { store: &'a dyn DigestPageStore, salt: Uuid },
    Allocated(&'a dyn AllocatedPageStore),
}

impl<'a> PageWrites<'a> {
    fn reader(self) -> &'a dyn PageReader {
        match self {
            Self::SaltedDigest { store, .. } => store,
            Self::Allocated(store) => store,
        }
    }
}

impl Writer<'_> {
    async fn write(&mut self, page: Page, height: u8, old: Option<&RootRef>) -> Result<Edge> {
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
        let salt = match self.writes {
            PageWrites::SaltedDigest { salt, .. } => Some(salt),
            PageWrites::Allocated(_) => None,
        };
        let bytes = encode(&page, height, salt)?;
        let mut root = RootRef::legacy(digest(&bytes), bytes.len() as u64, height, summary);
        root.validate()?;
        match self.writes {
            PageWrites::SaltedDigest { store, .. } => {
                if old.is_none_or(|old| {
                    old.address != PageAddress::Digest || old.digest != root.digest
                }) && !self.written.contains(&root.digest)
                {
                    store.put(root.digest, bytes).await?;
                    self.written.insert(root.digest);
                }
            }
            PageWrites::Allocated(store) => {
                root.address =
                    PageAddress::Allocated(store.put_allocated(&root, bytes).await?);
            }
        }
        let (first, last) = page.fences();
        Ok(Edge {
            first: first.to_vec(),
            last: last.to_vec(),
            root,
        })
    }

    async fn leaves(&mut self, mut rows: Vec<Row>, old: Option<&RootRef>) -> Result<Vec<Edge>> {
        let mut children = Vec::new();
        let width = split_width(rows.len(), MAX_LEAF_ROWS);
        while rows.len() > width {
            let rest = rows.split_off(width);
            children.push(self.write(Page::Leaf(rows), 0, old).await?);
            rows = rest;
        }
        if !rows.is_empty() {
            children.push(self.write(Page::Leaf(rows), 0, old).await?);
        }
        Ok(children)
    }

    async fn branches(
        &mut self,
        mut children: Vec<Edge>,
        height: u8,
        old: Option<&RootRef>,
    ) -> Result<Vec<Edge>> {
        let mut parents = Vec::new();
        let width = split_width(children.len(), MAX_FANOUT);
        while children.len() > width {
            let rest = children.split_off(width);
            parents.push(self.write(Page::Branch(children), height, old).await?);
            children = rest;
        }
        if !children.is_empty() {
            parents.push(self.write(Page::Branch(children), height, old).await?);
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
            let (page, _charge) = load(self.writes.reader(), root, edge, Some(self.memory)).await?;
            let children = match page {
                DecodedPage::Branch(children) => children.into_edges(None),
                DecodedPage::Leaf(rows) => {
                    let (rows, _merge) = self.merge_leaf(rows.into_rows(None), edits)?;
                    return self.leaves(rows, Some(root)).await;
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
                        load(self.writes.reader(), &child.root, Some(&child), Some(self.memory)).await?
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
                            load(self.writes.reader(), &next.root, Some(next), Some(self.memory)).await?
                        else {
                            unreachable!()
                        };
                        if rows.len() + right.row_count() <= MAX_LEAF_ROWS {
                            rows.extend(right.into_rows(None));
                            children.next();
                            updated.extend(self.leaves(rows, None).await?);
                            continue;
                        }
                    }
                    updated.extend(self.leaves(rows, Some(&child.root)).await?);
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
            self.branches(updated, root.height, Some(root)).await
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

/// Every page the build writes carries a fresh salt, so it never shares a digest with a page of another build, even
/// one with the same rows.
pub async fn apply(
    store: &dyn DigestPageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    apply_edits(
        base,
        edits,
        None,
        summary,
        memory,
        PageWrites::SaltedDigest { store, salt: Uuid::new_v4() },
    )
    .await
}

/// Applies sorted edits whose key, value and vector allocations are already admitted, salted as [`apply`] is.
pub async fn apply_admitted(
    store: &dyn DigestPageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Arc<MemoryReservation>,
    summary: &dyn Summary,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    let memory = Arc::clone(input.budget());
    apply_edits(
        base,
        edits,
        Some(input),
        summary,
        &memory,
        PageWrites::SaltedDigest { store, salt: Uuid::new_v4() },
    )
    .await
}

pub async fn apply_allocated(
    store: &dyn AllocatedPageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<RootRef>> {
    let (root, _) = apply_edits(
        base,
        edits,
        None,
        summary,
        memory,
        PageWrites::Allocated(store),
    )
    .await?;
    require_allocated_root(root)
}

fn require_allocated_root(root: Option<RootRef>) -> Result<Option<RootRef>> {
    if root
        .as_ref()
        .is_some_and(|root| root.address == PageAddress::Digest)
    {
        return Err(invalid(
            "Rebuild the digest-addressed directory before publishing an allocated root",
        ));
    }
    Ok(root)
}

async fn apply_edits(
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Option<Arc<MemoryReservation>>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
    writes: PageWrites<'_>,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    if edits.is_empty() {
        return Ok((base.cloned(), Vec::new()));
    }
    if matches!(writes, PageWrites::SaltedDigest { .. })
        && base.is_some_and(|root| root.address != PageAddress::Digest)
    {
        return Err(invalid(
            "An allocated directory must keep using allocated pages",
        ));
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
        written: BTreeSet::new(),
        writes,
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
        writer.leaves(rows, None).await?
    };
    drop(input);
    while edges.len() > 1 {
        let height = edges[0].root.height + 1;
        edges = writer.branches(edges, height, None).await?;
    }
    Ok((
        edges.pop().map(|edge| edge.root),
        writer.written.into_iter().collect(),
    ))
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
    visit_page(store, root, None, &range, admit, memory, &mut row).await?;
    Ok(())
}

fn visit_page<'a, F: FnMut(Row) -> Result<bool> + Send + 'a>(
    store: &'a dyn PageReader,
    root: &'a RootRef,
    edge: Option<&'a Edge>,
    range: &'a Range<Vec<u8>>,
    admit: &'a (dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &'a Arc<MemoryBudget>,
    row: &'a mut F,
) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        let (page, _charge) = load(store, root, edge, Some(memory)).await?;
        match page {
            DecodedPage::Leaf(rows) => {
                // Release the page owner's storage reservation before the visitor does its own admission.
                for value in rows.into_rows(Some(range)) {
                    if !row(value)? {
                        return Ok(false);
                    }
                }
            }
            DecodedPage::Branch(children) => {
                // Child fetches may need the cache reservation released by consuming the branch.
                let children = children.into_edges(Some(range));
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

pub async fn reachable(store: &dyn PageReader, root: &RootRef) -> Result<Vec<PageDigest>> {
    walk_digests(store, root, false).await
}

/// The pages of a partly retired root that are still stored; a prior pass may have released some of its subtrees.
pub async fn reachable_present(store: &dyn PageReader, root: &RootRef) -> Result<Vec<PageDigest>> {
    walk_digests(store, root, true).await
}

pub async fn reachable_references(store: &dyn PageReader, root: &RootRef) -> Result<Vec<RootRef>> {
    let referenced = walk(
        store,
        root,
        false,
        |page| Ok((page.address, page.digest, page.length, page.height)),
        |page| page,
    )
    .await?;
    Ok(referenced.into_values().collect())
}

async fn walk_digests(
    store: &dyn PageReader,
    root: &RootRef,
    skip_released: bool,
) -> Result<Vec<PageDigest>> {
    let referenced = walk(store, root, skip_released, legacy_digest, |_| ()).await?;
    Ok(referenced.into_keys().collect())
}

fn legacy_digest(page: &RootRef) -> Result<PageDigest> {
    if page.address == PageAddress::Digest {
        return Ok(page.digest);
    }
    Err(invalid(
        "An allocated page requires its recorded object address",
    ))
}

async fn walk<Key: Ord, Output>(
    store: &dyn PageReader,
    root: &RootRef,
    skip_released: bool,
    key: impl Fn(&RootRef) -> Result<Key>,
    project: impl Fn(RootRef) -> Output,
) -> Result<BTreeMap<Key, Output>> {
    let mut visited = BTreeMap::new();
    let mut pending = vec![(root.clone(), None)];
    while let Some((reference, edge)) = pending.pop() {
        let Entry::Vacant(entry) = visited.entry(key(&reference)?) else {
            continue;
        };
        let (page, _) = match load(store, &reference, edge.as_ref(), None).await {
            Ok(loaded) => loaded,
            Err(error) if skip_released && error.category == AnomalyCategory::NotFound => continue,
            Err(error) => return Err(error),
        };
        if let DecodedPage::Branch(children) = page {
            pending.extend(
                children
                    .into_edges(None)
                    .into_iter()
                    .map(|edge| (edge.root.clone(), Some(edge))),
            );
        }
        entry.insert(project(reference));
    }
    Ok(visited)
}

pub async fn retirement_order(
    store: &dyn PageReader,
    root: &RootRef,
    protected: &BTreeSet<PageDigest>,
) -> Result<Vec<PageDigest>> {
    let mut seen = BTreeSet::new();
    let mut pending = vec![(root.clone(), None, false)];
    let mut pages = Vec::new();
    while let Some((reference, edge, expanded)) = pending.pop() {
        let digest = legacy_digest(&reference)?;
        if expanded {
            pages.push(digest);
            continue;
        }
        if protected.contains(&digest) || !seen.insert(digest) {
            continue;
        }
        match load(store, &reference, edge.as_ref(), None).await {
            Ok((DecodedPage::Branch(children), _)) => {
                pending.push((reference, None, true));
                pending.extend(
                    children
                        .into_edges(None)
                        .into_iter()
                        .map(|edge| (edge.root.clone(), Some(edge), false)),
                );
            }
            Ok((DecodedPage::Leaf(_), _)) => pages.push(digest),
            // A prior pass releases descendants before their parent.
            Err(error) if error.category == AnomalyCategory::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(pages)
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault(COW_TREE_ERROR, message.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use rtdb_format::cow_page::page_children;

    #[derive(Default)]
    struct Pages(Mutex<BTreeMap<PageDigest, Bytes>>);

    #[async_trait::async_trait]
    impl PageReader for Pages {
        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            let digest = legacy_digest(page)?;
            self.0.lock().unwrap().get(&digest).cloned().ok_or_else(|| {
                Anomaly::new(AnomalyCategory::NotFound, "test/missing", "Page missing")
            })
        }
    }

    #[async_trait::async_trait]
    impl DigestPageStore for Pages {
        async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
            self.0.lock().unwrap().insert(digest, bytes);
            Ok(())
        }
    }

    #[derive(Default)]
    struct AllocatedPages {
        legacy: Pages,
        allocated: Mutex<BTreeMap<PhysicalObjectName, Bytes>>,
        next: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl PageReader for AllocatedPages {
        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            match page.address {
                PageAddress::Digest => self.legacy.get_page(page).await,
                PageAddress::Allocated(name) => self
                    .allocated
                    .lock()
                    .unwrap()
                    .get(&name)
                    .cloned()
                    .ok_or_else(|| {
                        Anomaly::new(AnomalyCategory::NotFound, "test/missing", "Page missing")
                    }),
            }
        }
    }

    #[async_trait::async_trait]
    impl DigestPageStore for AllocatedPages {
        async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
            self.legacy.put(digest, bytes).await
        }
    }

    #[async_trait::async_trait]
    impl AllocatedPageStore for AllocatedPages {
        async fn put_allocated(
            &self,
            reference: &RootRef,
            bytes: Bytes,
        ) -> Result<PhysicalObjectName> {
            for child in page_children(bytes.clone(), reference)? {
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

    #[tokio::test]
    async fn allocated_pages_with_equal_bytes_retire_independently() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let first = apply_allocated(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        let second = apply_allocated(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.address, second.address);
        let PageAddress::Allocated(old) = first.address else {
            panic!("the first page needs an address")
        };
        store.allocated.lock().unwrap().remove(&old).unwrap();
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
    async fn allocated_writes_refuse_an_untouched_legacy_root() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(1 << 20);
        let (legacy, _) = apply(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap();
        assert!(
            apply_allocated(&store, legacy.as_ref(), Vec::new(), &NoSummary, &memory)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn allocated_branch_records_both_legacy_and_allocated_children() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (base, _) = apply(
            &store,
            None,
            (0..=MAX_LEAF_ROWS).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let base = base.unwrap();
        let root = apply_allocated(&store, Some(&base), vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(RootRef::decode(&root.encode()).unwrap(), root);
        let children = page_children(store.get_page(&root).await.unwrap(), &root).unwrap();
        assert!(matches!(children[0].address, PageAddress::Allocated(_)));
        assert_eq!(children[1].address, PageAddress::Digest);
        assert_eq!(reachable_references(&store, &root).await.unwrap().len(), 3);
        assert!(reachable(&store, &root).await.is_err());
        assert!(
            retirement_order(&store, &root, &BTreeSet::new())
                .await
                .is_err()
        );
        assert_eq!(
            scan(&store, &root, key(0)..key(MAX_LEAF_ROWS + 1), &memory)
                .await
                .unwrap()
                .len(),
            MAX_LEAF_ROWS + 1
        );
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
    async fn reclamation_page_edges_require_authenticated_page_bytes() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, written) = apply(
            &store,
            None,
            (0..=MAX_LEAF_ROWS).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let bytes = store.get_page(&root).await.unwrap();
        let children = page_children(bytes.clone(), &root).unwrap();
        let mut closure = BTreeSet::from([root.digest]);
        assert_eq!(children.len(), 2);
        for child in children {
            let bytes = store.get_page(&child).await.unwrap();
            assert!(page_children(bytes, &child).unwrap().is_empty());
            closure.insert(child.digest);
        }
        assert_eq!(closure.into_iter().collect::<Vec<_>>(), written);

        assert!(page_children(bytes.slice(1..), &root).is_err());
        let mut corrupt = bytes.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        assert!(page_children(corrupt.clone().into(), &root).is_err());
        let mut malformed = root;
        malformed.digest = digest(&corrupt);
        assert!(page_children(corrupt.into(), &malformed).is_err());
    }

    #[tokio::test]
    async fn owned_scan_results_require_admission_beyond_the_leaf_bytes() {
        let store = Pages::default();
        let page = Page::Leaf(
            (0..4)
                .map(|i| Row {
                    key: key(i),
                    value: key(i + 10),
                })
                .collect(),
        );
        let bytes = encode(&page, 0, None).unwrap();
        let root = RootRef::legacy(digest(&bytes), bytes.len() as u64, 0, Vec::new());
        store.put(root.digest, bytes.clone()).await.unwrap();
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
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let count = 3 * MAX_LEAF_ROWS;
        let (root, written) = apply(
            &store,
            None,
            (0..count).map(put).collect(),
            &Maximum,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        assert_eq!(root, RootRef::decode(&root.encode()).unwrap());
        assert_eq!(written, reachable(&store, &root).await.unwrap());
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
        let (next, written) = apply(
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
        .unwrap();
        let next = next.unwrap();
        let old_pages = reachable(&store, &root).await.unwrap();
        let new_pages = reachable(&store, &next).await.unwrap();
        assert_eq!(written.len(), 2);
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
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, _) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        assert_eq!(root.height, 1);
        let (root, _) = apply(
            &store,
            Some(&root),
            vec![Edit::Delete(key(0)), Edit::Delete(key(1))],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        assert_eq!(root.height, 0);
        let (root, _) = apply(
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
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, pages) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let child = pages.into_iter().find(|page| *page != root.digest).unwrap();
        let mut held = store.0.lock().unwrap().get(&child).unwrap().to_vec();
        held[0] ^= 1;
        store.0.lock().unwrap().insert(child, held.into());
        assert!(reachable(&store, &root).await.is_err());
        assert!(
            scan(&store, &root, key(0)..key(MAX_LEAF_ROWS + 1), &memory)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_partly_released_root_reports_only_its_remaining_pages() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, _) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let pages = reachable(&store, &root).await.unwrap();
        let released = *pages.iter().find(|page| **page != root.digest).unwrap();
        store.0.lock().unwrap().remove(&released);
        assert!(reachable(&store, &root).await.is_err());
        let present = reachable_present(&store, &root).await.unwrap();
        assert_eq!(
            present,
            pages
                .into_iter()
                .filter(|page| *page != released)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn retirement_skips_shared_pages_and_can_resume_after_a_leaf_is_released() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, _) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let (next, _) = apply(
            &store,
            Some(&root),
            vec![Edit::Put(Row {
                key: key(0),
                value: key(42),
            })],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let next = next.unwrap();
        let held = reachable(&store, &next)
            .await
            .unwrap()
            .into_iter()
            .collect();
        let order = retirement_order(&store, &root, &held).await.unwrap();
        assert_eq!(order.len(), 2);
        assert_eq!(*order.last().unwrap(), root.digest);
        store.0.lock().unwrap().remove(&order[0]);
        assert!(reachable(&store, &root).await.is_err());
        assert_eq!(
            retirement_order(&store, &root, &held).await.unwrap(),
            [root.digest]
        );
        assert_eq!(reachable(&store, &next).await.unwrap().len(), 3);
    }
}
