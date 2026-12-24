#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
mod split_step;

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    future::Future,
    ops::Range,
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use rtdb_value::{index_key::prefix_range, object::PhysicalObjectName};
use rtdb_format::cow_page::{
    BranchRows, DecodedPage, Edge, LeafRows, MAX_FANOUT, MAX_LEAF_ROWS, MAX_PAGE_BYTES, Page,
    PageDescriptor, RootRef, Row, decode_referenced, encode,
};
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
    let charge = memory
        .map(|memory| {
            memory.reserve(
                (root.length as usize)
                    .saturating_mul(4)
                    .saturating_add(4096),
            )
        })
        .transpose()?;
    if rtdb_effects::buggify!("cow_tree::delay_reserved_page_read") {
        rtdb_effects::yield_now().await;
    }
    let page = decode_referenced(store.get_page(root).await?, root)?;
    if let Some(edge) = edge
        && page.fences() != (edge.first.as_slice(), edge.last.as_slice())
    {
        return Err(invalid("Child contents differ from their branch fences"));
    }
    Ok((page, charge))
}

/// What a page holds once rewritten, before it is cut into pages: rows for a leaf, or child edges of one height for a
/// branch. It keeps the memory reservations of the pages it was read from until it is cut.
struct Run {
    items: Items,
    held: Vec<Arc<MemoryReservation>>,
}

enum Items {
    Rows(Vec<Row>),
    Edges(Vec<Edge>),
}

impl Run {
    fn new(items: Items, held: impl IntoIterator<Item = Arc<MemoryReservation>>) -> Self {
        Self { items, held: held.into_iter().collect() }
    }

    /// The run's length and level as the writer's rules see it (`split_step::Shape`): 0 for rows, `h + 1` for edges
    /// to pages of height `h`.
    fn shape(&self) -> split_step::Shape {
        match &self.items {
            Items::Rows(rows) => split_step::Shape { len: rows.len(), level: 0 },
            Items::Edges(edges) => split_step::Shape {
                len: edges.len(),
                level: edges.first().map_or(1, |edge| usize::from(edge.root.height) + 1),
            },
        }
    }

    /// The most items a page of this run's kind holds.
    fn max(&self) -> usize {
        match &self.items {
            Items::Rows(_) => MAX_LEAF_ROWS,
            Items::Edges(_) => MAX_FANOUT,
        }
    }
}

struct Writer<'a> {
    memory: &'a Arc<MemoryBudget>,
    store: &'a dyn AllocatedPageStore,
    admit_leaf_edits: bool,
}

impl Writer<'_> {
    async fn write(&mut self, page: Page, height: u8) -> Result<Edge> {
        let estimated = match &page {
            Page::Leaf(rows) => rows
                .iter()
                .map(|r| r.key.len() + r.value.len() + 32)
                .sum::<usize>(),
            Page::Branch(children) => children
                .iter()
                .map(|e| e.first.len() + e.last.len() + e.root.summary.len() + 80)
                .sum::<usize>(),
        };
        if estimated as u64 > MAX_PAGE_BYTES {
            return Err(invalid("Page exceeds maximum encoded size"));
        }
        let _charge = self
            .memory
            .reserve(estimated.saturating_mul(3).saturating_add(4096))?;
        let (descriptor, bytes) = encode(&page, height)?;
        if rtdb_effects::buggify!("cow_tree::delay_page_publish") {
            rtdb_effects::yield_now().await;
        }
        let address = self.store.put_allocated(descriptor, bytes).await?;
        let root = RootRef::at(address, descriptor)?;
        let (first, last) = page.fences()?;
        Ok(Edge {
            first: first.to_vec(),
            last: last.to_vec(),
            root,
        })
    }

    /// Cuts `run` into pages (`split_step::cut_balanced`) and publishes them: leaves for rows, branches one above the
    /// edges' height for edges. An empty run publishes nothing. Only the root and its lift publish this way; every
    /// page below the root goes through `cut`.
    async fn publish(&mut self, run: Run) -> Result<Vec<Edge>> {
        let mut published = Vec::new();
        match run.items {
            Items::Rows(rows) => {
                for page in split_step::cut_balanced(rows, MAX_LEAF_ROWS) {
                    published.push(self.write(Page::Leaf(page), 0).await?);
                }
            }
            Items::Edges(edges) => {
                let Some(height) = edges.first().map(|edge| edge.root.height + 1) else {
                    return Ok(published);
                };
                for page in split_step::cut_balanced(edges, MAX_FANOUT) {
                    published.push(self.write(Page::Branch(page), height).await?);
                }
            }
        }
        Ok(published)
    }

    /// Publishes `run` as pages of height `height` below the root. The run must be `split_step::full`: of that
    /// level and at least half a page, so every page holds between half a page and a page of items one level below
    /// it (`split_step::balanced_fill`).
    async fn cut(&mut self, run: Run, height: u8) -> Result<Vec<Edge>> {
        if !split_step::full(&run.shape(), usize::from(height), run.max()) {
            return Err(invalid("A page below the root would be under half full or hold items of another level"));
        }
        self.publish(run).await
    }

    /// What the page `edge` names holds.
    async fn items_of(&self, edge: &Edge) -> Result<Run> {
        let (page, charge) = load(self.store, &edge.root, Some(edge), Some(self.memory)).await?;
        let items = match page {
            DecodedPage::Leaf(rows) => Items::Rows(rows.into_rows(None)),
            DecodedPage::Branch(children) => Items::Edges(children.into_edges(None)),
        };
        Ok(Run::new(items, charge))
    }

    /// Two neighbouring runs joined in key order (`split_step::join_step`). Runs of one level are concatenated
    /// (`split_step::join_runs`). A run below the other's level is grafted down the other's adjacent spine: it joins
    /// the items of the other's first page (for a run on the left) or last page (on the right), one level down,
    /// until the levels meet, and the cut of that join replaces the edge.
    fn join<'a>(
        &'a mut self,
        left: Run,
        right: Run,
    ) -> Pin<Box<dyn Future<Output = Result<Run>> + Send + 'a>> {
        Box::pin(async move {
            match split_step::join_step(&left.shape(), &right.shape()) {
                split_step::JoinStep::Left => Ok(left),
                split_step::JoinStep::Right => Ok(right),
                split_step::JoinStep::Concat => {
                    let mut held = left.held;
                    held.extend(right.held);
                    let items = match (left.items, right.items) {
                        (Items::Rows(left), Items::Rows(right)) => {
                            Items::Rows(split_step::join_runs(left, right, MAX_LEAF_ROWS))
                        }
                        (Items::Edges(left), Items::Edges(right)) => {
                            Items::Edges(split_step::join_runs(left, right, MAX_FANOUT))
                        }
                        _ => return Err(invalid("Runs of one level hold rows and edges")),
                    };
                    Ok(Run { items, held })
                }
                split_step::JoinStep::GraftLeft => {
                    let Run { items: Items::Edges(edges), held } = right else {
                        return Err(invalid("A run above another holds no edges"));
                    };
                    let mut rest = edges.into_iter();
                    let Some(first) = rest.next() else {
                        return Err(invalid("A run above another holds no edges"));
                    };
                    let lower = self.items_of(&first).await?;
                    let inner = self.join(left, lower).await?;
                    let mut pages = self.cut(inner, first.root.height).await?;
                    pages.extend(rest);
                    Ok(Run { items: Items::Edges(pages), held })
                }
                split_step::JoinStep::GraftRight => {
                    let Run { items: Items::Edges(mut edges), held } = left else {
                        return Err(invalid("A run above another holds no edges"));
                    };
                    let Some(last) = edges.pop() else {
                        return Err(invalid("A run above another holds no edges"));
                    };
                    let lower = self.items_of(&last).await?;
                    let inner = self.join(lower, right).await?;
                    edges.extend(self.cut(inner, last.root.height).await?);
                    Ok(Run { items: Items::Edges(edges), held })
                }
            }
        })
    }

    /// The root over `run`, the rewritten content of the old root (`split_step::top`): no item is no tree, one edge
    /// is a page cut below a root and stands as the root, and anything else is cut and lifted until one page is left.
    async fn root(&mut self, run: Run) -> Result<Option<Edge>> {
        match split_step::top(&run.shape()) {
            split_step::Top::Empty => Ok(None),
            split_step::Top::Edge => match run.items {
                Items::Edges(mut edges) => Ok(edges.pop()),
                Items::Rows(_) => Err(invalid("A run of rows is no edge")),
            },
            split_step::Top::Pages => {
                let mut edges = self.publish(run).await?;
                while edges.len() > 1 {
                    edges = self.publish(Run::new(Items::Edges(edges), None)).await?;
                }
                Ok(edges.pop())
            }
        }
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

    /// What `root`'s page holds after `edits`, uncut: its run at its own level, or, when everything under it is less
    /// than half a page, that short run at a lower level, for the parent to graft. In a branch every touched child is
    /// rewritten and placed by `split_step::placement`: a full run is cut, and a short one is carried into the next
    /// sibling's run, joined with the page before it when it is the last, or handed up when it is all there is.
    fn rewrite<'a>(
        &'a mut self,
        root: &'a RootRef,
        edge: Option<&'a Edge>,
        edits: &'a [Edit],
    ) -> Pin<Box<dyn Future<Output = Result<Run>> + Send + 'a>> {
        Box::pin(async move {
            let (page, charge) = load(self.store, root, edge, Some(self.memory)).await?;
            let children = match page {
                DecodedPage::Branch(children) => children.into_edges(None),
                DecodedPage::Leaf(rows) => {
                    let (rows, merged) = self.merge_leaf(rows.into_rows(None), edits)?;
                    return Ok(Run::new(Items::Rows(rows), charge.into_iter().chain(merged)));
                }
            };
            let mut out = Vec::new();
            let mut carry: Option<Run> = None;
            let mut remaining = edits;
            let mut children = children.into_iter().peekable();
            while let Some(child) = children.next() {
                let end = children.peek().map_or(remaining.len(), |next| {
                    remaining.partition_point(|edit| edit.key() < next.first.as_slice())
                });
                let (touching, rest) = remaining.split_at(end);
                remaining = rest;
                if touching.is_empty() && carry.is_none() {
                    out.push(child);
                    continue;
                }
                let run = if touching.is_empty() {
                    self.items_of(&child).await?
                } else {
                    self.rewrite(&child.root, Some(&child), touching).await?
                };
                let run = match carry.take() {
                    Some(short) => self.join(short, run).await?,
                    None => run,
                };
                let height = child.root.height;
                let (shape, max) = (run.shape(), run.max());
                let (next, left) = (children.peek().is_some(), !out.is_empty());
                match split_step::placement(&shape, usize::from(height), max, next, left) {
                    split_step::Placement::Skip => {}
                    split_step::Placement::Cut => out.extend(self.cut(run, height).await?),
                    split_step::Placement::Carry => carry = Some(run),
                    split_step::Placement::JoinLeft => {
                        let Some(left) = out.pop() else {
                            return Err(invalid("A short run has no page before it"));
                        };
                        let left = self.items_of(&left).await?;
                        let run = self.join(left, run).await?;
                        out.extend(self.cut(run, height).await?);
                    }
                    split_step::Placement::Return => return Ok(run),
                }
            }
            Ok(Run::new(Items::Edges(out), charge))
        })
    }
}

fn merge(rows: Vec<Row>, edits: &[Edit]) -> Vec<Row> {
    let mut merged = Vec::with_capacity(rows.len().saturating_add(edits.len()));
    let mut rows = rows.into_iter().peekable();
    for edit in edits {
        while let Some(row) = rows.next_if(|row| row.key.as_slice() < edit.key()) {
            merged.push(row);
        }
        rows.next_if(|row| row.key.as_slice() == edit.key());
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
    memory: &Arc<MemoryBudget>,
) -> Result<Option<RootRef>> {
    apply_edits(base, edits, None, memory, store).await
}

/// Applies sorted edits whose key, value and vector allocations are already admitted.
pub async fn apply_admitted(
    store: &dyn AllocatedPageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Arc<MemoryReservation>,
) -> Result<Option<RootRef>> {
    let memory = Arc::clone(input.budget());
    apply_edits(base, edits, Some(input), &memory, store).await
}

async fn apply_edits(
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Option<Arc<MemoryReservation>>,
    memory: &Arc<MemoryBudget>,
    store: &dyn AllocatedPageStore,
) -> Result<Option<RootRef>> {
    if edits.is_empty() {
        return Ok(base.cloned());
    }
    if !edits.is_sorted_by(|left, right| left.key() < right.key()) {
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
        memory,
        store,
        admit_leaf_edits,
    };
    let run = if let Some(base) = base {
        let run = writer.rewrite(base, None, &edits).await?;
        drop(edits);
        run
    } else {
        let rows = edits
            .into_iter()
            .filter_map(|edit| match edit {
                Edit::Put(row) => Some(row),
                Edit::Delete(_) => None,
            })
            .collect();
        Run::new(Items::Rows(rows), None)
    };
    drop(input);
    Ok(writer.root(run).await?.map(|edge| edge.root))
}

pub async fn scan(
    store: &dyn PageReader,
    root: &RootRef,
    range: Range<Vec<u8>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    let mut charge = memory.reserve(0)?;
    visit(store, root, range, memory, |row| collect(&mut charge, &mut rows, row)).await?;
    Ok(rows)
}

/// [`scan`] of every key that begins with `prefix`.
pub async fn scan_prefix(
    store: &dyn PageReader, root: &RootRef, prefix: Vec<u8>, memory: &Arc<MemoryBudget>,
) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    let mut charge = memory.reserve(0)?;
    visit_prefix(store, root, prefix, memory, |row| collect(&mut charge, &mut rows, row)).await?;
    Ok(rows)
}

fn collect(charge: &mut Arc<MemoryReservation>, rows: &mut Vec<Row>, row: Row) -> Result<bool> {
    let allocation = Arc::get_mut(charge).ok_or_else(|| invalid("Another holder shares the reservation of unpublished rows"))?;
    allocation.grow_to(
        allocation
            .bytes()
            .saturating_add(128)
            .saturating_add(row.key.len())
            .saturating_add(row.value.len()),
    )?;
    rows.push(row);
    Ok(true)
}

/// Visits the rows of `range` in key order, until `row` answers `false`. An empty end is no end, as in every key range.
pub async fn visit(
    store: &dyn PageReader,
    root: &RootRef,
    range: Range<Vec<u8>>,
    memory: &Arc<MemoryBudget>,
    mut row: impl FnMut(Row) -> Result<bool> + Send,
) -> Result<()> {
    let Some(keys) = Keys::of(&range) else { return Ok(()) };
    visit_page(store, root, None, keys, memory, &mut row).await?;
    Ok(())
}

/// [`visit`] of every key that begins with `prefix`.
pub async fn visit_prefix(
    store: &dyn PageReader, root: &RootRef, prefix: Vec<u8>, memory: &Arc<MemoryBudget>,
    row: impl FnMut(Row) -> Result<bool> + Send,
) -> Result<()> {
    let (start, end) = prefix_range(prefix);
    visit(store, root, start..end, memory, row).await
}

/// The keys that a visit or a comparison selects.
#[derive(Clone, Copy)]
enum Keys<'a> {
    All,
    In(&'a Range<Vec<u8>>),
    From(&'a [u8]),
}

impl<'a> Keys<'a> {
    /// The keys of `range`, or none where it holds no key. An empty end is no end, so a prefix of 0xff alone selects its keys.
    fn of(range: &'a Range<Vec<u8>>) -> Option<Self> {
        if range.end.is_empty() { return Some(Self::From(&range.start)); }
        (range.start < range.end).then_some(Self::In(range))
    }

    fn rows(self, leaf: LeafRows) -> Vec<Row> {
        match self {
            Self::All => leaf.into_rows(None),
            Self::In(range) => leaf.into_rows(Some(range)),
            Self::From(start) => leaf.into_rows(None).into_iter().filter(|row| row.key.as_slice() >= start).collect(),
        }
    }

    fn edges(self, branch: BranchRows) -> Vec<Edge> {
        match self {
            Self::All => branch.into_edges(None),
            Self::In(range) => branch.into_edges(Some(range)),
            Self::From(start) => branch.into_edges(None).into_iter().filter(|child| child.last.as_slice() >= start).collect(),
        }
    }
}

/// Visits every leaf row in key order without collecting the tree into memory.
pub async fn visit_all(
    store: &dyn PageReader, root: &RootRef, memory: &Arc<MemoryBudget>,
    mut row: impl FnMut(Row) -> Result<bool> + Send,
) -> Result<()> {
    visit_page(store, root, None, Keys::All, memory, &mut row).await?;
    Ok(())
}

fn visit_page<'a, F: FnMut(Row) -> Result<bool> + Send + 'a>(
    store: &'a dyn PageReader,
    root: &'a RootRef,
    edge: Option<&'a Edge>,
    keys: Keys<'a>,
    memory: &'a Arc<MemoryBudget>,
    row: &'a mut F,
) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        let (page, _charge) = load(store, root, edge, Some(memory)).await?;
        match page {
            DecodedPage::Leaf(rows) => {
                // Release the page owner's storage reservation before the visitor does its own admission.
                for value in keys.rows(rows) {
                    if !row(value)? {
                        return Ok(false);
                    }
                }
            }
            DecodedPage::Branch(children) => {
                // Child fetches may need the cache reservation released by consuming the branch.
                let children = keys.edges(children);
                if rtdb_effects::buggify!("cow_tree::pause_branch_descent") {
                    rtdb_effects::yield_now().await;
                }
                for child in &children {
                    if !visit_page(store, &child.root, Some(child), keys, memory, row)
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

/// One key in a range whose row differs between a base tree and a head tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Difference {
    /// Only the base holds the key.
    Removed(Row),
    /// Only the head holds the key.
    Inserted(Row),
    /// Both hold the key with different values.
    Replaced { key: Vec<u8>, before: Vec<u8>, after: Vec<u8> },
}

impl Difference {
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Removed(row) | Self::Inserted(row) => &row.key,
            Self::Replaced { key, .. } => key,
        }
    }

    /// The key and the head's value for it, absent where the head no longer holds the key.
    pub fn into_head(self) -> (Vec<u8>, Option<Vec<u8>>) {
        match self {
            Self::Removed(row) => (row.key, None),
            Self::Inserted(row) => (row.key, Some(row.value)),
            Self::Replaced { key, after, .. } => (key, Some(after)),
        }
    }
}

/// Visits, in key order, every key in `range` whose row differs between `base` and `head` (an absent root is the empty tree).
///
/// Two references to pages with the same descriptor authenticate the same rows, so a subtree both trees share is skipped
/// without being read.
/// Trees that share every page outside the edits separating them are compared by reading O(changes × height) pages.
pub async fn diff(
    store: &dyn PageReader,
    base: Option<&RootRef>,
    head: Option<&RootRef>,
    range: Range<Vec<u8>>,
    memory: &Arc<MemoryBudget>,
    mut difference: impl FnMut(Difference) -> Result<bool> + Send,
) -> Result<()> {
    let Some(keys) = Keys::of(&range) else { return Ok(()) };
    let mut base = DiffCursor::new(base);
    let mut head = DiffCursor::new(head);
    loop {
        let next = match (base.front(), head.front()) {
            (None, None) => return Ok(()),
            (Some(DiffItem::Row(row)), other) if other.is_none_or(|other| other.starts_after(&row.key)) => {
                Some(Difference::Removed(base.pop_row()?))
            }
            (other, Some(DiffItem::Row(row))) if other.is_none_or(|other| other.starts_after(&row.key)) => {
                Some(Difference::Inserted(head.pop_row()?))
            }
            (Some(DiffItem::Row(before)), Some(DiffItem::Row(after))) => {
                debug_assert_eq!(before.key, after.key);
                let before = base.pop_row()?;
                let after = head.pop_row()?;
                (before.value != after.value)
                    .then_some(Difference::Replaced { key: before.key, before: before.value, after: after.value })
            }
            (Some(left), Some(right)) if left.shares_page(right) => {
                base.pending.pop();
                head.pending.pop();
                None
            }
            (left, right) => {
                if DiffItem::expands_before(left, right) {
                    base.expand(store, keys, memory).await?;
                } else {
                    head.expand(store, keys, memory).await?;
                }
                None
            }
        };
        if let Some(next) = next
            && !difference(next)?
        {
            return Ok(());
        }
    }
}

enum DiffItem {
    /// A whole tree, whose fences are known only once its page is read.
    Root(RootRef),
    Subtree(Edge),
    Row(Row),
}

impl DiffItem {
    fn page(&self) -> Option<&RootRef> {
        match self {
            Self::Root(root) | Self::Subtree(Edge { root, .. }) => Some(root),
            Self::Row(_) => None,
        }
    }

    /// The smallest key this item can hold, absent for a whole tree.
    fn first(&self) -> Option<&[u8]> {
        match self {
            Self::Root(_) => None,
            Self::Subtree(edge) => Some(&edge.first),
            Self::Row(row) => Some(&row.key),
        }
    }

    fn starts_after(&self, key: &[u8]) -> bool {
        self.first().is_some_and(|first| first > key)
    }

    fn shares_page(&self, other: &Self) -> bool {
        self.page().zip(other.page()).is_some_and(|(left, right)| left.descriptor() == right.descriptor())
    }

    /// Whether the base front expands before the head front: the higher page first, so a lower page the other tree shares
    /// can meet it at its own height, then the page whose keys start first.
    fn expands_before(base: Option<&Self>, head: Option<&Self>) -> bool {
        let (Some(base_page), Some(head_page)) = (base.and_then(Self::page), head.and_then(Self::page)) else {
            return base.and_then(Self::page).is_some();
        };
        match base_page.height.cmp(&head_page.height) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => base.and_then(Self::first) <= head.and_then(Self::first),
        }
    }
}

/// The unvisited part of one tree in a diff, nearest item last.
/// Rows wait only at the front, so at most one leaf's rows are pending, held under that leaf's read charge.
struct DiffCursor {
    pending: Vec<DiffItem>,
    leaf: Option<Arc<MemoryReservation>>,
}

impl DiffCursor {
    fn new(root: Option<&RootRef>) -> Self {
        Self { pending: root.cloned().map(DiffItem::Root).into_iter().collect(), leaf: None }
    }

    fn front(&self) -> Option<&DiffItem> {
        self.pending.last()
    }

    fn pop_row(&mut self) -> Result<Row> {
        let Some(DiffItem::Row(row)) = self.pending.pop() else { return Err(invalid("The front of a diff is not a row")) };
        if !matches!(self.pending.last(), Some(DiffItem::Row(_))) {
            self.leaf = None;
        }
        Ok(row)
    }

    async fn expand(&mut self, store: &dyn PageReader, keys: Keys<'_>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (root, edge) = match self.pending.pop() {
            Some(DiffItem::Root(root)) => (root, None),
            Some(DiffItem::Subtree(edge)) => (edge.root.clone(), Some(edge)),
            Some(DiffItem::Row(_)) | None => return Err(invalid("The front of a diff is not a page")),
        };
        let (page, charge) = load(store, &root, edge.as_ref(), Some(memory)).await?;
        match page {
            DecodedPage::Branch(children) => {
                self.pending.extend(keys.edges(children).into_iter().rev().map(DiffItem::Subtree));
            }
            DecodedPage::Leaf(rows) => {
                let rows = keys.rows(rows);
                if !rows.is_empty() {
                    self.leaf = charge;
                }
                self.pending.extend(rows.into_iter().rev().map(DiffItem::Row));
            }
        }
        Ok(())
    }
}

pub async fn reachable(store: &dyn PageReader, root: &RootRef) -> Result<Vec<RootRef>> {
    reachable_many(store, [root.clone()]).await
}

async fn reachable_many(store: &dyn PageReader, roots: impl IntoIterator<Item = RootRef>) -> Result<Vec<RootRef>> {
    let mut visited = BTreeMap::new();
    let mut pending: Vec<_> = roots.into_iter().map(|root| (root, None)).collect();
    while let Some((reference, edge)) = pending.pop() {
        let Entry::Vacant(entry) =
            visited.entry((reference.address, reference.digest, reference.length, reference.height))
        else {
            continue;
        };
        if rtdb_effects::buggify!("cow_tree::pause_reachability_walk") {
            rtdb_effects::yield_now().await;
        }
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

/// The names of the pages below `roots` that are not in `closed`. Every page below a page of `closed` must be in it too, so
/// the walk stops there. A leaf names no page, so it is named and not read.
///
/// An answer is whole or an error: a caller adds it to `closed` only when the walk came to its end.
pub async fn unclosed_pages(
    store: &dyn PageReader, roots: impl IntoIterator<Item = RootRef>, closed: &BTreeSet<PhysicalObjectName>,
) -> Result<BTreeSet<PhysicalObjectName>> {
    let mut found = BTreeSet::new();
    let mut pending: Vec<_> = roots.into_iter().map(|root| (root, None)).collect();
    while let Some((reference, edge)) = pending.pop() {
        if closed.contains(&reference.address) || !found.insert(reference.address) || reference.height == 0 { continue; }
        if let (DecodedPage::Branch(children), _) = load(store, &reference, edge.as_ref(), None).await? {
            pending.extend(children.into_edges(None).into_iter().map(|edge| (edge.root.clone(), Some(edge))));
        }
    }
    Ok(found)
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
        let page = bytes.get(start..end).ok_or_else(|| invalid("Packed page lies outside its object"))?;
        Ok(Bytes::copy_from_slice(page))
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

#[cfg(test)]
mod packed_tests {
    use super::*;

    #[tokio::test]
    async fn packed_bytes_with_a_trailer_read_back_through_from_bytes() {
        let memory = MemoryBudget::new(16 << 20);
        let packed = PackedPageStore::default();
        let edits: Vec<_> = (0u32..40)
            .map(|i| Edit::Put(Row { key: i.to_be_bytes().to_vec(), value: vec![i as u8; 8] }))
            .collect();
        let root = apply(&packed, None, edits, &memory).await.unwrap().unwrap();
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
    use rtdb_format::cow_page::{digest, page_children};
    use uuid::Uuid;

    #[derive(Default)]
    struct AllocatedPages {
        allocated: Mutex<BTreeMap<PhysicalObjectName, Bytes>>,
        next: std::sync::atomic::AtomicU64,
        reads: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl PageReader for AllocatedPages {
        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
        let first = apply(&store, None, vec![put(0)], &memory)
            .await
            .unwrap()
            .unwrap();
        let second = apply(&store, None, vec![put(0)], &memory)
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
        let (descriptor, bytes) = encode(&page, 0).unwrap();
        let address = store.put_allocated(descriptor, bytes.clone()).await.unwrap();
        let root = RootRef::at(address, descriptor).unwrap();
        let page_only = MemoryBudget::new(bytes.len() * 4 + 4096);
        assert!(
            scan(&store, &root, key(1)..key(3), &page_only)
                .await
                .is_err()
        );
        assert_eq!(page_only.used_bytes(), 0);
    }

    /// A prefix whose last bytes are 0xff ends below its next sibling, and one of 0xff alone ends with the tree.
    #[tokio::test]
    async fn a_prefix_selects_exactly_the_keys_it_begins() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let firsts: [&[u8]; 6] = [&[1, 0], &[1, 0xff], &[1, 0xff, 0xff], &[2], &[0xfe, 0xff], &[0xff]];
        let count = MAX_LEAF_ROWS as u32;
        let keys: BTreeSet<Vec<u8>> = firsts.iter()
            .flat_map(|first| (0..count).map(move |i| [*first, &i.to_be_bytes()[..]].concat()))
            .chain([vec![0xff], vec![0xff, 0xff, 0xff]]).collect();
        let rows = keys.iter().map(|key| Edit::Put(Row { key: key.clone(), value: vec![7] })).collect();
        let root = apply(&store, None, rows, &memory).await.unwrap().unwrap();
        let prefixes: [&[u8]; 9] = [&[], &[1], &[1, 0xff], &[1, 0xff, 0xff], &[2], &[3], &[0xfe, 0xff], &[0xff], &[0xff, 0xff]];
        for prefix in prefixes {
            let found: Vec<_> = scan_prefix(&store, &root, prefix.to_vec(), &memory).await.unwrap().into_iter().map(|row| row.key).collect();
            let expected: Vec<_> = keys.iter().filter(|key| key.starts_with(prefix)).cloned().collect();
            assert_eq!(found, expected, "{prefix:?}");
        }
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
        assert_eq!(exact.first().unwrap().key, cutoff);
        assert_eq!(exact.last().unwrap().key, key(count - 1));
        let next = apply(
            &store,
            Some(&root),
            vec![Edit::Put(Row {
                key: key(0),
                value: key(11),
            })],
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
    async fn new_references_leave_summary_bytes_empty_and_reused_references_keep_them() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        // A leaf below this joins its sibling at the next write.
        let least = MAX_LEAF_ROWS / 2;
        let mut children = Vec::new();
        for index in 0..2 {
            let rows = index * least..(index + 1) * least;
            let (first, last) = (key(rows.start), key(rows.end - 1));
            let root = apply(&store, None, rows.map(put).collect(), &memory)
                .await
                .unwrap()
                .unwrap();
            assert!(root.summary.is_empty());
            children.push(Edge {
                first,
                last,
                root: root.with_summary(vec![index as u8]),
            });
        }
        let (descriptor, bytes) = encode(&Page::Branch(children), 1).unwrap();
        let address = store.put_allocated(descriptor, bytes).await.unwrap();
        let root = RootRef::at(address, descriptor).unwrap().with_summary(vec![2]);
        let root = RootRef::decode(&root.encode()).unwrap();
        assert_eq!(root.summary, [2]);
        let rows = scan(&store, &root, key(0)..key(2), &memory).await.unwrap();
        assert_eq!(rows.len(), 2);

        let next = apply(
            &store,
            Some(&root),
            vec![Edit::Put(Row {
                key: key(0),
                value: key(2),
            })],
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(next.summary.is_empty());
        let bytes = store.get_page(&next).await.unwrap();
        let children = page_children(bytes, next.descriptor()).unwrap();
        assert_eq!(children.len(), 2);
        assert!(children[0].summary.is_empty());
        assert_eq!(children[1].summary, [1]);
    }

    #[tokio::test]
    async fn two_short_leaves_become_one_root_leaf_with_every_row() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let mut children = Vec::new();
        for index in 0..2 {
            let root = apply(&store, None, vec![put(index)], &memory).await.unwrap().unwrap();
            children.push(Edge { first: key(index), last: key(index), root });
        }
        let (descriptor, bytes) = encode(&Page::Branch(children), 1).unwrap();
        let root = RootRef::at(store.put_allocated(descriptor, bytes).await.unwrap(), descriptor).unwrap();
        for (edited, expected) in [(0, [key(2), key(1)]), (1, [key(0), key(2)])] {
            let edit = Edit::Put(Row { key: key(edited), value: key(2) });
            let next = apply(&store, Some(&root), vec![edit], &memory).await.unwrap().unwrap();
            assert_eq!(next.height, 0);
            let rows = scan(&store, &next, key(0)..key(2), &memory).await.unwrap();
            assert_eq!(rows.iter().map(|row| &row.key).collect::<Vec<_>>(), [&key(0), &key(1)]);
            assert_eq!(rows.into_iter().map(|row| row.value).collect::<Vec<_>>(), expected);
        }
    }

    #[tokio::test]
    async fn deletes_merge_leaves_and_remove_an_empty_root() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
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
            &memory,
        )
        .await
        .unwrap();
        assert!(root.is_none());
    }

    /// Every page below `root` is at least half full: leaves of `MAX_LEAF_ROWS / 2` rows or more, branches of
    /// `MAX_FANOUT / 2` children or more.
    async fn pages_half_full(store: &AllocatedPages, root: &RootRef) {
        for page in reachable(store, root).await.unwrap() {
            if page.address == root.address {
                continue;
            }
            let bytes = store.get_page(&page).await.unwrap();
            match decode_referenced(bytes, &page).unwrap() {
                DecodedPage::Leaf(rows) => assert!(rows.row_count() >= MAX_LEAF_ROWS / 2),
                DecodedPage::Branch(children) => assert!(children.into_edges(None).len() >= MAX_FANOUT / 2),
            }
        }
    }

    #[tokio::test]
    async fn a_short_page_joins_its_sibling_at_every_height() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(1 << 30);
        // 65 leaves (33 of 2,017 rows, then 32 of 2,016) under two branches of 33 and 32 leaves.
        let count = MAX_LEAF_ROWS * MAX_FANOUT + 1;
        let second = 33 * 2017;
        let root = apply(&store, None, (0..count).map(put).collect(), &memory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(root.height, 2);
        pages_half_full(&store, &root).await;
        // Keep only the last 100 rows of the second branch: its one short leaf joins the first branch's last leaf,
        // and the root, left with one child, is that branch.
        let root = apply(
            &store,
            Some(&root),
            (second..count - 100).map(|i| Edit::Delete(key(i))).collect(),
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(root.height, 1);
        let bytes = store.get_page(&root).await.unwrap();
        assert_eq!(page_children(bytes, root.descriptor()).unwrap().len(), 34);
        pages_half_full(&store, &root).await;
        let rows = scan(&store, &root, key(0)..key(count), &memory).await.unwrap();
        assert_eq!(
            rows.into_iter().map(|row| row.key).collect::<Vec<_>>(),
            (0..second).chain(count - 100..count).map(key).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_balanced_cut_never_leaves_a_lone_tail() {
        let pages = split_step::cut_balanced((0..4033).collect::<Vec<_>>(), MAX_FANOUT);
        assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [64].into_iter().chain([63; 63]).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_tampered_child_is_rejected_when_walked() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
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

    async fn differences(
        store: &AllocatedPages, base: Option<&RootRef>, head: Option<&RootRef>, range: Range<Vec<u8>>, memory: &Arc<MemoryBudget>,
    ) -> Vec<Difference> {
        let mut found = Vec::new();
        diff(store, base, head, range, memory, |difference| {
            found.push(difference);
            Ok(true)
        })
        .await
        .unwrap();
        found
    }

    async fn naive_differences(
        store: &AllocatedPages, base: Option<&RootRef>, head: Option<&RootRef>, range: Range<Vec<u8>>, memory: &Arc<MemoryBudget>,
    ) -> Vec<Difference> {
        let mut rows = BTreeMap::<Vec<u8>, (Option<Vec<u8>>, Option<Vec<u8>>)>::new();
        if let Some(base) = base {
            for row in scan(store, base, range.clone(), memory).await.unwrap() {
                rows.entry(row.key).or_default().0 = Some(row.value);
            }
        }
        if let Some(head) = head {
            for row in scan(store, head, range, memory).await.unwrap() {
                rows.entry(row.key).or_default().1 = Some(row.value);
            }
        }
        rows.into_iter()
            .filter_map(|(key, sides)| match sides {
                (Some(value), None) => Some(Difference::Removed(Row { key, value })),
                (None, Some(value)) => Some(Difference::Inserted(Row { key, value })),
                (Some(before), Some(after)) if before != after => Some(Difference::Replaced { key, before, after }),
                _ => None,
            })
            .collect()
    }

    fn reads(store: &AllocatedPages) -> u64 {
        store.reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[tokio::test]
    async fn diff_reads_only_the_unshared_spine_of_an_edited_tree() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(256 << 20);
        let count = MAX_LEAF_ROWS * (MAX_FANOUT + 1);
        let base = apply(&store, None, (0..count).map(put).collect(), &memory).await.unwrap().unwrap();
        assert_eq!(base.height, 2);
        let head = apply(
            &store,
            Some(&base),
            vec![Edit::Put(Row { key: key(5), value: b"replaced".to_vec() }), Edit::Delete(key(6))],
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        let pages = reachable(&store, &base).await.unwrap().len() as u64;

        let before = reads(&store);
        let found = differences(&store, Some(&base), Some(&head), Vec::new()..vec![u8::MAX; 5], &memory).await;
        assert_eq!(found, [
            Difference::Replaced { key: key(5), before: key(5), after: b"replaced".to_vec() },
            Difference::Removed(Row { key: key(6), value: key(6) }),
        ]);
        let spine = reads(&store) - before;
        assert_eq!(spine, 2 * (u64::from(base.height) + 1));
        assert!(pages > 10 * spine);

        let before = reads(&store);
        assert!(differences(&store, Some(&base), Some(&base), Vec::new()..vec![u8::MAX; 5], &memory).await.is_empty());
        assert_eq!(reads(&store), before);
    }

    #[tokio::test]
    async fn diff_agrees_with_full_scans_for_shared_and_independently_built_trees() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(256 << 20);
        let count = 3 * MAX_LEAF_ROWS + 100;
        let base = apply(&store, None, (0..count).map(put).collect(), &memory).await.unwrap().unwrap();
        let mut head = Some(base.clone());
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move |bound: usize| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % bound
        };
        for round in 0..24 {
            let mut edits = BTreeMap::new();
            for _ in 0..1 + next(40) {
                let index = next(count + 200);
                let edit = match next(3) {
                    0 => Edit::Delete(key(index)),
                    1 => Edit::Put(Row { key: key(index), value: vec![round as u8; 1 + next(6)] }),
                    _ => Edit::Put(Row { key: [key(index), vec![0]].concat(), value: key(round) }),
                };
                edits.insert(edit.key().to_vec(), edit);
            }
            head = apply(&store, head.as_ref(), edits.into_values().collect(), &memory).await.unwrap();
        }
        let head = head.unwrap();
        let rebuilt = apply(
            &store,
            None,
            scan(&store, &head, Vec::new()..vec![u8::MAX; 6], &memory).await.unwrap().into_iter().map(Edit::Put).collect(),
            &memory,
        )
        .await
        .unwrap()
        .unwrap();

        for range in [Vec::new()..vec![u8::MAX; 6], key(17)..Vec::new(), key(17)..key(MAX_LEAF_ROWS + 3), key(count)..key(count + 300)] {
            let expected = naive_differences(&store, Some(&base), Some(&head), range.clone(), &memory).await;
            assert_eq!(differences(&store, Some(&base), Some(&head), range.clone(), &memory).await, expected);
            assert_eq!(differences(&store, Some(&base), Some(&rebuilt), range.clone(), &memory).await, expected);
            let reversed = naive_differences(&store, Some(&head), Some(&base), range.clone(), &memory).await;
            assert_eq!(differences(&store, Some(&head), Some(&base), range, &memory).await, reversed);
        }
        assert!(!naive_differences(&store, Some(&base), Some(&head), Vec::new()..vec![u8::MAX; 6], &memory).await.is_empty());
    }

    #[tokio::test]
    async fn diff_against_an_empty_tree_reports_every_row_and_stops_when_asked() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(&store, None, (0..MAX_LEAF_ROWS + 1).map(put).collect(), &memory).await.unwrap().unwrap();
        let everything = Vec::new()..vec![u8::MAX; 5];

        let inserted = differences(&store, None, Some(&root), everything.clone(), &memory).await;
        assert_eq!(inserted, (0..MAX_LEAF_ROWS + 1).map(|i| Difference::Inserted(Row { key: key(i), value: key(i) })).collect::<Vec<_>>());
        let removed = differences(&store, Some(&root), None, key(3)..key(5), &memory).await;
        assert_eq!(removed, (3..5).map(|i| Difference::Removed(Row { key: key(i), value: key(i) })).collect::<Vec<_>>());
        assert!(differences(&store, None, None, everything.clone(), &memory).await.is_empty());
        assert!(differences(&store, Some(&root), None, key(5)..key(5), &memory).await.is_empty());

        let mut seen = Vec::new();
        diff(&store, Some(&root), None, everything, &memory, |difference| {
            seen.push(difference.into_head());
            Ok(seen.len() < 2)
        })
        .await
        .unwrap();
        assert_eq!(seen, [(key(0), None), (key(1), None)]);
    }
}
