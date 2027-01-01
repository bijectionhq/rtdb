#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod cow_page;
pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cow_tree_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod split_step;

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    future::Future,
    ops::{Deref, Range},
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use rtdb_storage_encoding::{index_key::prefix_range, object::PhysicalObjectName};
use crate::cow_page::{
    BranchRows, ChildFences, DecodedPage, Edge, LeafEntry, LeafRows, MAX_FANOUT, MAX_LEAF_ROWS, MAX_PAGE_BYTES, Page,
    PageDescriptor, RootRef, Row, RowRef, decode_referenced, encode, encode_leaf, leaf_fences,
};
use {
    rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::{PaidEntries, PaidVec}},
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
}

/// A page store that tracks the keys protecting staged bodies.
#[async_trait::async_trait]
pub trait StagedPageStore: AllocatedPageStore {
    /// Records the units protected by a staged body's key before writing its immutable page.
    async fn put_staged_payload(
        &self, page: PageDescriptor, bytes: Bytes, units: &rtdb_storage_encoding::key_id::ProtectedUnits,
    ) -> Result<PhysicalObjectName>;
}

async fn load(
    store: &dyn PageReader,
    root: &RootRef,
    expected: Option<ChildFences<'_>>,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<(DecodedPage, Option<Arc<MemoryReservation>>)> {
    let charge = memory
        .map(|memory| memory.reserve(cow_tree_step::load_reserve_bytes(root.length as usize)))
        .transpose()?;
    if rtdb_buggify::buggify!("cow_tree::delay_reserved_page_read") {
        rtdb_effects::yield_now().await;
    }
    let page = decode_referenced(store.get_page(root).await?, root)?;
    if let Some(expected) = expected && page.fences() != expected {
        return Err(invalid("Child contents differ from their branch fences"));
    }
    Ok((page, charge))
}

/// What a page holds once rewritten, before it is cut into pages: rows for a leaf, or child edges of one height for a
/// branch. It keeps the combined charge of the pages it was read from until it is cut.
struct Run {
    items: Items,
    held: Option<Arc<MemoryReservation>>,
}

enum Items {
    Rows(LeafEdits),
    Edges(Vec<Edge>),
}

/// A pending run owns each input page once, even when almost all of its rows survive.
/// Only when the run is ready to cut do the stored coordinates become borrowed cells.
struct LeafEdits {
    sources: Vec<LeafRows>,
    slots: Vec<LeafSlot<StoredCell>>,
}

struct StoredCell {
    page: usize,
    row: usize,
}

enum LeafSlot<S> {
    Stored(S),
    Put(Row),
}

impl LeafEdits {
    fn join(mut self, mut right: Self) -> Self {
        let offset = self.sources.len();
        self.sources.append(&mut right.sources);
        for slot in &mut right.slots {
            if let LeafSlot::Stored(cell) = slot {
                // The appended page now lies at this index in the combined sources.
                cell.page += offset;
            }
        }
        self.slots = split_step::join_runs(self.slots, right.slots, MAX_LEAF_ROWS);
        self
    }
}

impl LeafSlot<StoredCell> {
    fn bind(self, sources: &[LeafRows]) -> Result<LeafSlot<RowRef<'_>>> {
        match self {
            Self::Put(row) => Ok(LeafSlot::Put(row)),
            Self::Stored(cell) => {
                let page = sources.get(cell.page).filter(|page| cell.row < page.row_count())
                    .ok_or_else(|| invalid("A rewritten row is outside its source page"))?;
                Ok(LeafSlot::Stored(page.row(cell.row)))
            }
        }
    }
}

impl LeafEntry for LeafSlot<RowRef<'_>> {
    fn cells(&self) -> RowRef<'_> {
        match self {
            Self::Stored(row) => *row,
            Self::Put(row) => row.cells(),
        }
    }

    fn into_key(self) -> Vec<u8> {
        match self {
            Self::Stored(row) => row.key.to_vec(),
            Self::Put(row) => row.into_key(),
        }
    }
}

impl Run {
    /// The run's length and level as the writer's rules see it (`split_step::Shape`): 0 for rows, `h + 1` for edges
    /// to pages of height `h`.
    fn shape(&self) -> split_step::Shape {
        match &self.items {
            Items::Rows(rows) => split_step::Shape { len: rows.slots.len(), level: 0 },
            Items::Edges(edges) => split_step::Shape {
                len: edges.len(),
                level: cow_tree_step::edge_run_level(
                    edges.first().is_some(),
                    edges.first().map_or(0, |edge| edge.root.height),
                ),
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
}

impl Writer<'_> {
    fn reserve_page(&self, estimated: usize) -> Result<Arc<MemoryReservation>> {
        if !cow_tree_step::page_within_limit(estimated, MAX_PAGE_BYTES) {
            return Err(invalid("Page exceeds maximum encoded size"));
        }
        self.memory.reserve(cow_tree_step::write_reserve_bytes(estimated))
    }

    async fn write_leaf(&self, rows: Vec<impl LeafEntry>) -> Result<Edge> {
        let estimated = rows.iter().map(|row| {
            let row = row.cells();
            cow_tree_step::leaf_row_estimate(row.key.len(), row.value.len())
        }).sum();
        let _charge = self.reserve_page(estimated)?;
        let encoded = encode_leaf(&rows)?;
        self.store_page(encoded, leaf_fences(rows)?).await
    }

    async fn write_branch(&self, edges: Vec<Edge>, height: u8) -> Result<Edge> {
        let estimated = edges.iter()
            .map(|edge| cow_tree_step::branch_edge_estimate(edge.first.len(), edge.last.len(), edge.root.summary.len()))
            .sum();
        let _charge = self.reserve_page(estimated)?;
        let page = Page::Branch(edges);
        let encoded = encode(&page, height)?;
        self.store_page(encoded, page.into_fences()?).await
    }

    async fn store_page(&self, (descriptor, bytes): (PageDescriptor, Bytes), (first, last): (Vec<u8>, Vec<u8>)) -> Result<Edge> {
        if rtdb_buggify::buggify!("cow_tree::delay_page_publish") {
            rtdb_effects::yield_now().await;
        }
        let address = self.store.put_allocated(descriptor, bytes).await?;
        let root = RootRef::at(address, descriptor)?;
        Ok(Edge { first, last, root })
    }

    /// Cuts `run` into pages (`split_step::cut_balanced`) and publishes them: leaves for rows, branches one above the
    /// edges' height for edges. An empty run publishes nothing. Only the root and its lift publish this way; every
    /// page below the root goes through `cut`.
    async fn publish(&mut self, run: Run) -> Result<Vec<Edge>> {
        match run.items {
            Items::Rows(LeafEdits { sources, slots }) => {
                let rows = slots.into_iter().map(|slot| slot.bind(&sources)).collect::<Result<Vec<_>>>()?;
                self.publish_leaves(rows).await
            }
            Items::Edges(edges) => self.publish_edges(edges).await,
        }
    }

    async fn publish_leaves(&self, rows: Vec<impl LeafEntry>) -> Result<Vec<Edge>> {
        let pages = split_step::cut_balanced(rows, MAX_LEAF_ROWS);
        let mut published = Vec::with_capacity(pages.len());
        for page in pages {
            published.push(self.write_leaf(page).await?);
        }
        Ok(published)
    }

    async fn publish_edges(&mut self, edges: Vec<Edge>) -> Result<Vec<Edge>> {
        let Some(height) = edges.first().map(|edge| edge.root.height + 1) else { return Ok(Vec::new()) };
        let pages = split_step::cut_balanced(edges, MAX_FANOUT);
        let mut published = Vec::with_capacity(pages.len());
        for page in pages {
            published.push(self.write_branch(page, height).await?);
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
        let (page, charge) = load(self.store, &edge.root, Some(edge.fences()), Some(self.memory)).await?;
        let items = match page {
            DecodedPage::Leaf(rows) => Items::Rows(merge(rows, &mut [])),
            DecodedPage::Branch(children) => Items::Edges(children.into_edges(None)),
        };
        Ok(Run { items, held: charge })
    }

    fn join_concat(left: Run, right: Run) -> Result<Run> {
        // Every load makes a private, independent reservation on the writer's budget.
        let held = match (left.held, right.held) {
            (one, None) | (None, one) => one,
            (Some(mut first), Some(mut second)) => {
                let shared = || invalid("A rewritten page shares its reservation");
                let destination = Arc::get_mut(&mut first).ok_or_else(shared)?;
                destination.absorb(Arc::get_mut(&mut second).ok_or_else(shared)?)?;
                Some(first)
            }
        };
        let items = match (left.items, right.items) {
            (Items::Rows(left), Items::Rows(right)) => Items::Rows(left.join(right)),
            (Items::Edges(left), Items::Edges(right)) => {
                Items::Edges(split_step::join_runs(left, right, MAX_FANOUT))
            }
            _ => return Err(invalid("Runs of one level hold rows and edges")),
        };
        Ok(Run { items, held })
    }

    async fn join_graft_left(&mut self, left: Run, right: Run) -> Result<Run> {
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

    async fn join_graft_right(&mut self, left: Run, right: Run) -> Result<Run> {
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
                split_step::JoinStep::Concat => Self::join_concat(left, right),
                split_step::JoinStep::GraftLeft => self.join_graft_left(left, right).await,
                split_step::JoinStep::GraftRight => self.join_graft_right(left, right).await,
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
                let edges = self.publish(run).await?;
                self.lift(edges).await
            }
        }
    }

    async fn lift(&mut self, mut edges: Vec<Edge>) -> Result<Option<Edge>> {
        while cow_tree_step::needs_parent(edges.len()) {
            edges = self.publish(Run { items: Items::Edges(edges), held: None }).await?;
        }
        Ok(edges.pop())
    }

    async fn join_left(&mut self, out: &mut Vec<Edge>, run: Run, height: u8) -> Result<()> {
        let left = out.pop().ok_or_else(|| invalid("A short run has no page before it"))?;
        let left = self.items_of(&left).await?;
        let run = self.join(left, run).await?;
        out.extend(self.cut(run, height).await?);
        Ok(())
    }

    async fn place_rewritten_child(
        &mut self,
        run: Run,
        height: u8,
        has_next: bool,
        out: &mut Vec<Edge>,
        carry: &mut Option<Run>,
    ) -> Result<Option<Run>> {
        let (shape, max) = (run.shape(), run.max());
        match split_step::placement(&shape, usize::from(height), max, has_next, !out.is_empty()) {
            split_step::Placement::Skip => {}
            split_step::Placement::Cut => out.extend(self.cut(run, height).await?),
            split_step::Placement::Carry => *carry = Some(run),
            split_step::Placement::JoinLeft => self.join_left(out, run, height).await?,
            split_step::Placement::Return => return Ok(Some(run)),
        }
        Ok(None)
    }

    async fn rewrite_child_run(&mut self, child: &Edge, touching: &mut [Edit], carry: Option<Run>) -> Result<Run> {
        let run = if touching.is_empty() {
            self.items_of(child).await?
        } else {
            self.rewrite(&child.root, Some(child.fences()), touching).await?
        };
        match carry {
            Some(short) => self.join(short, run).await,
            None => Ok(run),
        }
    }

    /// What `root`'s page holds after `edits`, uncut: its run at its own level, or, when everything under it is less
    /// than half a page, that short run at a lower level, for the parent to graft. In a branch every touched child is
    /// rewritten and placed by `split_step::placement`: a full run is cut, and a short one is carried into the next
    /// sibling's run, joined with the page before it when it is the last, or handed up when it is all there is.
    fn rewrite<'a>(
        &'a mut self,
        root: &'a RootRef,
        expected: Option<ChildFences<'a>>,
        edits: &'a mut [Edit],
    ) -> Pin<Box<dyn Future<Output = Result<Run>> + Send + 'a>> {
        Box::pin(async move {
            let (page, charge) = load(self.store, root, expected, Some(self.memory)).await?;
            let children = match page {
                DecodedPage::Branch(children) => children.into_edges(None),
                DecodedPage::Leaf(rows) => {
                    return Ok(Run { items: Items::Rows(merge(rows, edits)), held: charge });
                }
            };
            self.rewrite_edges(children, edits, charge).await
        })
    }

    async fn rewrite_edges(&mut self, children: Vec<Edge>, edits: &mut [Edit], charge: Option<Arc<MemoryReservation>>) -> Result<Run> {
        let mut out = Vec::with_capacity(children.len());
        let mut carry: Option<Run> = None;
        let mut remaining = edits;
        let mut children = children.into_iter().peekable();
        while let Some(child) = children.next() {
            let (touching, rest) = split_edits_for_child(remaining, children.peek());
            remaining = rest;
            if cow_tree_step::should_skip_child(touching.is_empty(), carry.is_some()) {
                out.push(child);
                continue;
            }
            let height = child.root.height;
            let run = self.rewrite_child_run(&child, touching, carry.take()).await?;
            if let Some(short) = self.place_rewritten_child(run, height, children.peek().is_some(), &mut out, &mut carry).await? {
                return Ok(short);
            }
        }
        Ok(Run { items: Items::Edges(out), held: charge })
    }
}

fn split_edits_for_child<'a>(remaining: &'a mut [Edit], next_child: Option<&Edge>) -> (&'a mut [Edit], &'a mut [Edit]) {
    let end = next_child.map_or(remaining.len(), |next| {
        let Some((first, rest)) = remaining.split_first() else { return 0 };
        if first.key() >= next.first.as_slice() { return 0; }
        1 + rest.partition_point(|edit| edit.key() < next.first.as_slice())
    });
    remaining.split_at_mut(end)
}

/// Each edit belongs to one disjoint child slice and is consumed at its leaf.
/// Keep surviving rows in their original Arrow buffers until the cut.
fn merge(leaf: LeafRows, edits: &mut [Edit]) -> LeafEdits {
    let mut slots = Vec::with_capacity(leaf.row_count().saturating_add(edits.len()));
    let stored = |row| LeafSlot::Stored(StoredCell { page: 0, row });
    let mut remaining = 0..leaf.row_count();
    for edit in edits {
        while !remaining.is_empty() {
            let at = remaining.start;
            match leaf.key_at(at).cmp(edit.key()) {
                std::cmp::Ordering::Less => slots.push(stored(at)),
                std::cmp::Ordering::Equal => {
                    remaining.start += 1;
                    break;
                }
                std::cmp::Ordering::Greater => break,
            }
            remaining.start += 1;
        }
        if let Edit::Put(row) = edit {
            slots.push(LeafSlot::Put(Row { key: std::mem::take(&mut row.key), value: std::mem::take(&mut row.value) }));
        }
    }
    slots.extend(remaining.map(stored));
    let sources = if slots.iter().any(|slot| matches!(slot, LeafSlot::Stored(_))) { vec![leaf] } else { Vec::new() };
    LeafEdits { sources, slots }
}

fn edit_workspace_bytes(edits: &[Edit]) -> usize {
    let acc = edits.iter().fold(4096usize, |bytes, edit| {
        let value_len = match edit {
            Edit::Put(row) => row.value.len(),
            Edit::Delete(_) => 0,
        };
        cow_tree_step::edit_workspace_step(bytes, edit.key().len(), value_len)
    });
    cow_tree_step::edit_workspace_total(acc)
}

fn fresh_edit_rows(edits: Vec<Edit>) -> Vec<Row> {
    edits
        .into_iter()
        .filter_map(|edit| match edit {
            Edit::Put(row) => Some(row),
            Edit::Delete(_) => None,
        })
        .collect()
}

pub async fn apply(
    store: &dyn AllocatedPageStore,
    base: Option<&RootRef>,
    mut edits: Vec<Edit>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<RootRef>> {
    if edits.is_empty() {
        return Ok(base.cloned());
    }
    if !edits.is_sorted_by(|left, right| left.key() < right.key()) {
        return Err(invalid("Edits must be strictly ordered by key"));
    }
    let _workspace = memory.reserve(edit_workspace_bytes(&edits))?;
    let mut writer = Writer { memory, store };
    let root = if let Some(base) = base {
        let run = writer.rewrite(base, None, &mut edits).await?;
        drop(edits);
        writer.root(run).await?
    } else {
        let edges = writer.publish_leaves(fresh_edit_rows(edits)).await?;
        writer.lift(edges).await?
    };
    Ok(root.map(|edge| edge.root))
}

/// Rows that were read out of a tree, with the claim that pays for them. They serve a reader that needs them side by side;
/// a list without a known end is read with [`visit`], which holds one path of pages however long the list is.
pub struct Rows { rows: PaidVec<Row>, bytes: MemoryReservation }

/// The rows of [`Rows`] on their way out. They are paid for until the last one is out.
pub struct IntoRows { rows: PaidEntries<Row>, _bytes: MemoryReservation }

impl Rows {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = Arc::into_inner(memory.reserve(0)?).ok_or_else(|| invalid("Another holder shares the reservation of unpublished rows"))?;
        Ok(Self { rows: PaidVec::new(memory), bytes })
    }

    fn push(&mut self, row: Row) -> Result<bool> {
        self.bytes.extend(cow_tree_step::row_capacity_charge(row.key.capacity(), row.value.capacity()))?;
        self.rows.push(row)?;
        Ok(true)
    }

    pub fn as_slice(&self) -> &[Row] { &self.rows }
}

impl Deref for Rows {
    type Target = [Row];
    fn deref(&self) -> &[Row] { &self.rows }
}

impl IntoIterator for Rows {
    type Item = Row;
    type IntoIter = IntoRows;
    fn into_iter(self) -> IntoRows { IntoRows { rows: self.rows.into_iter(), _bytes: self.bytes } }
}

impl Iterator for IntoRows {
    type Item = Row;
    fn next(&mut self) -> Option<Row> { self.rows.next() }
    fn size_hint(&self) -> (usize, Option<usize>) { self.rows.size_hint() }
}

pub async fn scan(
    store: &dyn PageReader,
    root: &RootRef,
    range: Range<Vec<u8>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Rows> {
    let mut rows = Rows::new(memory)?;
    visit(store, root, range, memory, |row| rows.push(row)).await?;
    Ok(rows)
}

/// [`scan`] of every key that begins with `prefix`.
pub async fn scan_prefix(
    store: &dyn PageReader, root: &RootRef, prefix: Vec<u8>, memory: &Arc<MemoryBudget>,
) -> Result<Rows> {
    let mut rows = Rows::new(memory)?;
    visit_prefix(store, root, prefix, memory, |row| rows.push(row)).await?;
    Ok(rows)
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
        match cow_tree_step::keys_range_mode(range.end.is_empty(), range.start < range.end) {
            cow_tree_step::KeysRangeMode::Empty => None,
            cow_tree_step::KeysRangeMode::FromStart if range.start.is_empty() => Some(Self::All),
            cow_tree_step::KeysRangeMode::FromStart => Some(Self::From(&range.start)),
            cow_tree_step::KeysRangeMode::Bounded => Some(Self::In(range)),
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
    expected: Option<ChildFences<'a>>,
    keys: Keys<'a>,
    memory: &'a Arc<MemoryBudget>,
    row: &'a mut F,
) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        let (page, _charge) = load(store, root, expected, Some(memory)).await?;
        match page {
            DecodedPage::Leaf(rows) => visit_rows(&rows, keys, row),
            DecodedPage::Branch(children) => visit_children(store, children, keys, memory, row).await,
        }
    })
}

fn visit_rows(rows: &LeafRows, keys: Keys<'_>, row: &mut impl FnMut(Row) -> Result<bool>) -> Result<bool> {
    for value in rows.rows(keys) {
        if !row(value.into_owned())? { return Ok(false); }
    }
    Ok(true)
}

async fn visit_children(
    store: &dyn PageReader, children: BranchRows, keys: Keys<'_>, memory: &Arc<MemoryBudget>,
    row: &mut (impl FnMut(Row) -> Result<bool> + Send),
) -> Result<bool> {
    if rtdb_buggify::buggify!("cow_tree::pause_branch_descent") {
        rtdb_effects::yield_now().await;
    }
    for (root, fences) in children.links(keys) {
        if !visit_page(store, &root, Some(fences), keys, memory, row).await? { return Ok(false); }
    }
    Ok(true)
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

async fn diff_step(
    store: &dyn PageReader,
    keys: Keys<'_>,
    memory: &Arc<MemoryBudget>,
    base: &mut DiffCursor,
    head: &mut DiffCursor,
) -> Result<Option<Option<Difference>>> {
    let action = diff_classify_fronts(base.front(), head.front());
    match action {
        cow_tree_step::DiffAction::Done => Ok(None),
        cow_tree_step::DiffAction::Rows(action) => diff_rows(action, base, head).map(Some),
        cow_tree_step::DiffAction::SkipShared => {
            base.pending.pop();
            head.pending.pop();
            Ok(Some(None))
        }
        cow_tree_step::DiffAction::Expand => {
            let cursor = expansion_cursor(base, head);
            cursor.expand(store, keys, memory).await?;
            Ok(Some(None))
        }
    }
}

fn expansion_cursor<'a>(base: &'a mut DiffCursor, head: &'a mut DiffCursor) -> &'a mut DiffCursor {
    if DiffItem::expands_before(base.front(), head.front()) { base } else { head }
}

fn diff_rows(action: cow_tree_step::RowAction, base: &mut DiffCursor, head: &mut DiffCursor) -> Result<Option<Difference>> {
    match action {
        cow_tree_step::RowAction::EmitRemoved => base.pop_row(|row| Some(Difference::Removed(row.into_owned()))),
        cow_tree_step::RowAction::EmitInserted => head.pop_row(|row| Some(Difference::Inserted(row.into_owned()))),
        cow_tree_step::RowAction::CompareRows => base.pop_row(|before| head.pop_row(|after| diff_compare_rows(before, after)))?,
    }
}

fn diff_classify_fronts(base: Option<DiffItem<'_>>, head: Option<DiffItem<'_>>) -> cow_tree_step::DiffAction {
    let (head_after_base, base_after_head) = match (base, head) {
        (Some(DiffItem::Row(left)), Some(DiffItem::Row(right))) => {
            let order = left.cmp(right);
            (order.is_lt(), order.is_gt())
        }
        (Some(DiffItem::Row(key)), other) => (other.and_then(DiffItem::first).is_some_and(|first| first > key), false),
        (other, Some(DiffItem::Row(key))) => (false, other.and_then(DiffItem::first).is_some_and(|first| first > key)),
        (Some(DiffItem::Page(_)) | None, Some(DiffItem::Page(_)) | None) => (false, false),
    };
    let same_page = base.and_then(DiffItem::page).zip(head.and_then(DiffItem::page))
        .is_some_and(|(left, right)| left.descriptor() == right.descriptor());
    cow_tree_step::diff_step_action(
        DiffItem::front_kind(base),
        DiffItem::front_kind(head),
        head_after_base,
        base_after_head,
        same_page,
    )
}

fn diff_compare_rows(before: RowRef<'_>, after: RowRef<'_>) -> Option<Difference> {
    debug_assert_eq!(before.key, after.key);
    cow_tree_step::diff_row_replaced(before.value == after.value).then(|| Difference::Replaced {
        key: before.key.to_vec(),
        before: before.value.to_vec(),
        after: after.value.to_vec(),
    })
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
    while let Some(next) = diff_step(store, keys, memory, &mut base, &mut head).await? {
        if !emit_difference(next, &mut difference)? { return Ok(()); }
    }
    Ok(())
}

fn emit_difference(next: Option<Difference>, difference: &mut impl FnMut(Difference) -> Result<bool>) -> Result<bool> {
    match next {
        Some(change) => difference(change),
        None => Ok(true),
    }
}

/// A root has no parent fences. A child carries its one reference inside the edge that authenticates it.
enum PendingPage {
    Root(RootRef),
    Child(Edge),
}

impl PendingPage {
    fn parts(&self) -> (&RootRef, Option<ChildFences<'_>>) {
        match self {
            Self::Root(root) => (root, None),
            Self::Child(edge) => (&edge.root, Some(edge.fences())),
        }
    }

    fn into_root(self) -> RootRef {
        match self {
            Self::Root(root) => root,
            Self::Child(edge) => edge.root,
        }
    }
}

#[derive(Clone, Copy)]
enum DiffItem<'a> {
    Page(&'a PendingPage),
    Row(&'a [u8]),
}

impl<'a> DiffItem<'a> {
    fn page(self) -> Option<&'a RootRef> {
        match self {
            Self::Page(page) => Some(page.parts().0),
            Self::Row(_) => None,
        }
    }

    fn first(self) -> Option<&'a [u8]> {
        match self {
            Self::Page(PendingPage::Root(_)) => None,
            Self::Page(PendingPage::Child(edge)) => Some(&edge.first),
            Self::Row(key) => Some(key),
        }
    }

    fn front_kind(item: Option<Self>) -> cow_tree_step::DiffFrontKind {
        match item {
            None => cow_tree_step::DiffFrontKind::Empty,
            Some(Self::Row(_)) => cow_tree_step::DiffFrontKind::Row,
            Some(Self::Page(_)) => cow_tree_step::DiffFrontKind::Page,
        }
    }

    /// Expand the higher page first so a shared subtree can meet its peer at its own height.
    fn expands_before(base: Option<Self>, head: Option<Self>) -> bool {
        let base_page = base.and_then(Self::page);
        let head_page = head.and_then(Self::page);
        cow_tree_step::diff_expand_base_first(
            base_page.is_some(),
            head_page.is_some(),
            base_page.map_or(0, |p| p.height),
            head_page.map_or(0, |p| p.height),
            base.and_then(Self::first) <= head.and_then(Self::first),
        )
    }
}

/// The one active leaf keeps its page charge until its last selected row is consumed.
struct DiffLeaf {
    rows: LeafRows,
    remaining: Range<usize>,
    _charge: Option<Arc<MemoryReservation>>,
}

struct DiffCursor {
    pending: Vec<PendingPage>,
    leaf: Option<DiffLeaf>,
}

impl DiffCursor {
    fn new(root: Option<&RootRef>) -> Self {
        Self { pending: root.cloned().map(PendingPage::Root).into_iter().collect(), leaf: None }
    }

    fn front(&self) -> Option<DiffItem<'_>> {
        match &self.leaf {
            Some(leaf) => Some(DiffItem::Row(leaf.rows.row(leaf.remaining.start).key)),
            None => self.pending.last().map(DiffItem::Page),
        }
    }

    fn pop_row<T>(&mut self, consume: impl FnOnce(RowRef<'_>) -> T) -> Result<T> {
        let leaf = self.leaf.as_mut().ok_or_else(|| invalid("The front of a diff is not a row"))?;
        let row = leaf.remaining.next().ok_or_else(|| invalid("The front of a diff is not a row"))?;
        let result = consume(leaf.rows.row(row));
        if leaf.remaining.is_empty() {
            self.leaf = None;
        }
        Ok(result)
    }

    async fn expand(&mut self, store: &dyn PageReader, keys: Keys<'_>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let pending = self.pending.pop().ok_or_else(|| invalid("The front of a diff is not a page"))?;
        let (root, fences) = pending.parts();
        let (page, charge) = load(store, root, fences, Some(memory)).await?;
        match page {
            DecodedPage::Branch(children) => {
                self.pending.extend(children.edges(keys).rev().map(PendingPage::Child));
            }
            DecodedPage::Leaf(rows) => {
                let remaining = rows.selected(keys);
                if !remaining.is_empty() {
                    self.leaf = Some(DiffLeaf { rows, remaining, _charge: charge });
                }
            }
        }
        Ok(())
    }
}

pub async fn reachable(store: &dyn PageReader, root: &RootRef) -> Result<Vec<RootRef>> {
    reachable_many(store, [root.clone()]).await
}

async fn queue_children(store: &dyn PageReader, page: &PendingPage, pending: &mut Vec<PendingPage>) -> Result<()> {
    let (reference, fences) = page.parts();
    if let (DecodedPage::Branch(children), _) = load(store, reference, fences, None).await? {
        pending.extend(children.edges(Keys::All).map(PendingPage::Child));
    }
    Ok(())
}

async fn reachable_many(store: &dyn PageReader, roots: impl IntoIterator<Item = RootRef>) -> Result<Vec<RootRef>> {
    let mut visited = BTreeMap::new();
    let mut pending: Vec<_> = roots.into_iter().map(PendingPage::Root).collect();
    while let Some(page) = pending.pop() {
        let (reference, _) = page.parts();
        let Entry::Vacant(entry) =
            visited.entry((reference.address, reference.digest, reference.length, reference.height))
        else {
            continue;
        };
        if rtdb_buggify::buggify!("cow_tree::pause_reachability_walk") {
            rtdb_effects::yield_now().await;
        }
        queue_children(store, &page, &mut pending).await?;
        entry.insert(page.into_root());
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
    let mut pending: Vec<_> = roots.into_iter().map(PendingPage::Root).collect();
    while let Some(page) = pending.pop() {
        let (reference, _) = page.parts();
        let is_closed = closed.contains(&reference.address);
        let is_new = !is_closed && found.insert(reference.address);
        if !cow_tree_step::unclosed_page_descend(is_closed, is_new, reference.height) { continue; }
        queue_children(store, &page, &mut pending).await?;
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
        let Some(pending) = self.pending.pop().map(PendingPage::Child).or_else(|| self.root.take().map(PendingPage::Root)) else {
            return Ok(None);
        };
        let (root, fences) = pending.parts();
        let (page, _) = load(store, root, fences, None).await?;
        let rows = match page {
            DecodedPage::Branch(children) => {
                self.pending.extend(children.edges(Keys::All).rev());
                None
            }
            DecodedPage::Leaf(rows) => Some(rows),
        };
        Ok(Some((pending.into_root(), rows)))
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
}

/// The pages stay in memory without encryption, so there is no key to record.
#[async_trait::async_trait]
impl StagedPageStore for PackedPageStore {
    async fn put_staged_payload(
        &self, page: PageDescriptor, bytes: Bytes, _units: &rtdb_storage_encoding::key_id::ProtectedUnits,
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
        assert!(memory.used_bytes() >= 7 * (size_of::<Row>() + 4 + 8), "the rows stay paid for");
        assert_eq!(rows.into_iter().count(), 7);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    use super::*;
    use crate::cow_page::{digest, page_children};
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

    #[test]
    fn a_rewrite_moves_put_buffers_and_keeps_only_surviving_old_rows() {
        let rows = [2, 4, 6, 8].map(|i| Row { key: key(i), value: key(i) });
        let (descriptor, bytes) = encode(&Page::Leaf(rows.into()), 0).unwrap();
        let address = PhysicalObjectName { database_id: Uuid::nil(), sequence: 0 };
        let root = RootRef::at(address, descriptor).unwrap();
        let DecodedPage::Leaf(leaf) = decode_referenced(bytes, &root).unwrap() else { panic!("expected leaf") };
        let replace = Row { key: key(4), value: vec![7; 4096] };
        let buffers = (replace.key.as_ptr(), replace.value.as_ptr());
        let kept = (leaf.row(2).key.as_ptr(), leaf.row(2).value.as_ptr());
        let mut edits = [put(1), Edit::Delete(key(2)), Edit::Put(replace), Edit::Delete(key(5)), put(7), Edit::Delete(key(8))];
        let LeafEdits { sources, slots } = merge(leaf, &mut edits);
        let merged: Vec<_> = slots.into_iter().map(|slot| slot.bind(&sources).unwrap()).collect();
        assert_eq!(merged.iter().map(|row| row.cells().key.to_vec()).collect::<Vec<_>>(), [key(1), key(4), key(6), key(7)]);
        assert_eq!((merged[1].cells().key.as_ptr(), merged[1].cells().value.as_ptr()), buffers);
        assert_eq!(merged[1].cells().value, &[7; 4096]);
        assert_eq!((merged[2].cells().key.as_ptr(), merged[2].cells().value.as_ptr()), kept);
        assert_eq!(merged[2].cells().value, key(6).as_slice());
        let fences = (merged[0].cells().key.as_ptr(), merged[3].cells().key.as_ptr());
        let (first, last) = leaf_fences(merged).unwrap();
        assert_eq!((first.as_ptr(), last.as_ptr()), fences);
    }

    #[test]
    fn a_cut_after_joining_siblings_borrows_each_surviving_cell_from_its_own_page() {
        let source = |start: usize| {
            let rows = (start..start + 3).map(|i| Row { key: key(i), value: vec![i as u8; 8000] }).collect();
            let (page, bytes) = encode(&Page::Leaf(rows), 0).unwrap();
            let root = RootRef::at(PhysicalObjectName { database_id: Uuid::nil(), sequence: 0 }, page).unwrap();
            let DecodedPage::Leaf(leaf) = decode_referenced(bytes, &root).unwrap() else { panic!("expected leaf") };
            leaf
        };
        let replaced = merge(source(1), &mut [put(1), Edit::Delete(key(2)), put(3)]);
        assert!(replaced.sources.is_empty());
        assert_eq!(replaced.slots.len(), 2);
        let left = merge(source(1), &mut [Edit::Delete(key(2))]);
        let middle = merge(source(4), &mut [put(5)]);
        let right = merge(source(7), &mut []);
        let LeafEdits { sources, slots } = left.join(middle.join(right));
        assert_eq!(sources.len(), 3);
        let rows: Vec<_> = slots.into_iter().map(|slot| slot.bind(&sources).unwrap()).collect();
        let pages = split_step::cut_balanced(rows, 4);
        assert_eq!(pages.len(), 2);
        let expected = [1, 3, 4, 5, 6, 7, 8, 9];
        for (row, i) in pages.iter().flatten().zip(expected) {
            assert_eq!(row.cells().key, key(i).as_slice());
            if i == 5 {
                assert_eq!(row.cells().value, key(i).as_slice());
            } else {
                let original = sources[(i - 1) / 3].row((i - 1) % 3);
                assert_eq!(row.cells().value.as_ptr(), original.value.as_ptr());
            }
        }
        for page in pages {
            assert_eq!(page.len(), 4);
            let copied = Page::Leaf(page.iter().map(|row| row.cells().into_owned()).collect());
            assert_eq!(encode_leaf(&page).unwrap(), encode(&copied, 0).unwrap());
            assert_eq!(leaf_fences(page).unwrap(), copied.into_fences().unwrap());
        }
    }

    #[test]
    fn joined_runs_keep_one_charge_without_reacquiring_their_pages() {
        for charges in [[0, 0, 0], [1, 0, 0], [0, 2, 0], [1, 2, 4]] {
            let total = charges.iter().sum::<usize>();
            let parent = MemoryBudget::new(total);
            let memory = parent.scope();
            let [left, middle, right] = [0, 1, 2].map(|i| Run {
                items: Items::Rows(LeafEdits {
                    sources: Vec::new(),
                    slots: vec![LeafSlot::Put(Row { key: key(i), value: Vec::new() })],
                }),
                held: (charges[i] != 0).then(|| memory.reserve(charges[i]).unwrap()),
            });
            let first = Writer::join_concat(left, middle).unwrap();
            assert_eq!(memory.used_bytes(), total);
            let joined = Writer::join_concat(first, right).unwrap();
            assert_eq!(joined.held.as_deref().map(MemoryReservation::bytes), (total != 0).then_some(total));
            let Items::Rows(rows) = &joined.items else { panic!("expected rows") };
            let keys = rows.slots.iter().map(|slot| match slot {
                LeafSlot::Put(row) => &row.key,
                LeafSlot::Stored(_) => panic!("a new row changed its source"),
            });
            assert_eq!(keys.collect::<Vec<_>>(), [&key(0), &key(1), &key(2)]);
            assert_eq!((parent.used_bytes(), parent.peak_bytes()), (total, total));
            drop(joined);
            assert_eq!((memory.used_bytes(), parent.used_bytes()), (0, 0));
        }
    }

    #[test]
    fn extracting_fences_distinguishes_empty_and_singleton_pages() {
        assert!(Page::Leaf(Vec::new()).into_fences().is_err());
        assert!(Page::Branch(Vec::new()).into_fences().is_err());
        let single = Page::Leaf(vec![Row { key: key(1), value: Vec::new() }]);
        assert_eq!(single.into_fences().unwrap(), (key(1), key(1)));
        let address = PhysicalObjectName { database_id: Uuid::nil(), sequence: 0 };
        let root = RootRef::at(address, PageDescriptor::of(&[1], 0).unwrap()).unwrap();
        let edge = Edge { first: key(2), last: key(8), root };
        assert_eq!(Page::Branch(vec![edge]).into_fences().unwrap(), (key(2), key(8)));
    }

    #[tokio::test]
    async fn fresh_deletes_do_not_publish_pages_and_rewrites_preserve_the_old_root() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        assert!(apply(&store, None, vec![Edit::Delete(key(1))], &memory).await.unwrap().is_none());
        assert!(store.allocated.lock().unwrap().is_empty());
        let original = apply(&store, None, vec![put(1), put(3), put(5)], &memory).await.unwrap().unwrap();
        let edits = vec![put(0), Edit::Delete(key(3)), Edit::Put(Row { key: key(5), value: vec![8; 5000] })];
        let rewritten = apply(&store, Some(&original), edits, &memory).await.unwrap().unwrap();
        for (root, wanted, last) in [(original, [1, 3, 5], key(5)), (rewritten, [0, 1, 5], vec![8; 5000])] {
            let rows = scan(&store, &root, key(0)..key(6), &memory).await.unwrap();
            assert_eq!(rows.iter().map(|row| row.key.clone()).collect::<Vec<_>>(), wanted.map(key));
            assert_eq!(rows.last().unwrap().value, last);
        }
        assert_eq!(memory.used_bytes(), 0);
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
    async fn a_visit_checks_borrowed_fences_before_exposing_a_child_row() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let left = apply(&store, None, vec![put(2)], &memory).await.unwrap().unwrap();
        let right = apply(&store, None, vec![put(4)], &memory).await.unwrap().unwrap();
        let branch = Page::Branch(vec![
            Edge { first: key(1), last: key(2), root: left },
            Edge { first: key(4), last: key(4), root: right },
        ]);
        let (descriptor, bytes) = encode(&branch, 1).unwrap();
        let address = store.put_allocated(descriptor, bytes).await.unwrap();
        let root = RootRef::at(address, descriptor).unwrap();
        let error = visit_all(&store, &root, &memory, |_| panic!("unexpected row")).await.unwrap_err();
        assert_eq!(error.code, crate::errors::COW_TREE_ERROR);
        assert_eq!(memory.used_bytes(), 0);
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
        let mut visited = 0;
        visit(&store, &root, key(1)..key(3), &page_only, |_| { visited += 1; Ok(true) }).await.unwrap();
        assert_eq!((visited, page_only.used_bytes()), (2, 0), "a visit needs its pages alone");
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
        assert!(pages.iter().all(|page| page.capacity() <= MAX_FANOUT));
        assert!(pages.into_iter().flatten().eq(0..4033));
    }

    #[test]
    fn a_single_page_keeps_its_buffer_and_an_empty_run_publishes_nothing() {
        assert!(split_step::cut_balanced(Vec::<Row>::new(), MAX_LEAF_ROWS).is_empty());
        for count in [1, MAX_LEAF_ROWS / 2, MAX_LEAF_ROWS] {
            let rows = (0..count).collect::<Vec<_>>();
            let buffer = rows.as_ptr();
            let pages = split_step::cut_balanced(rows, MAX_LEAF_ROWS);
            assert_eq!(pages.len(), 1);
            assert_eq!(pages[0].as_ptr(), buffer);
            assert!(pages[0].iter().copied().eq(0..count));
        }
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
    async fn an_open_ended_visit_seeks_the_first_leaf_and_stops_before_the_next() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(&store, None, (0..3 * MAX_LEAF_ROWS).map(put).collect(), &memory).await.unwrap().unwrap();
        let first = 2 * MAX_LEAF_ROWS - 2;
        let before = reads(&store);
        let mut seen = Vec::new();
        visit(&store, &root, key(first)..Vec::new(), &memory, |row| {
            seen.push(row.key);
            Ok(false)
        }).await.unwrap();
        assert_eq!(seen, [key(first)]);
        assert_eq!(reads(&store) - before, 2);
        assert_eq!(memory.used_bytes(), 0);

        let before = reads(&store);
        let past = key(3 * MAX_LEAF_ROWS)..Vec::new();
        visit(&store, &root, past, &memory, |_| panic!("unexpected row")).await.unwrap();
        assert_eq!(reads(&store) - before, 1);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_diff_borrows_one_leaf_until_its_last_selected_row() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let root = apply(&store, None, (0..32).map(put).collect(), &memory).await.unwrap().unwrap();
        let range = key(3)..key(5);
        let mut cursor = DiffCursor::new(Some(&root));
        cursor.expand(&store, Keys::In(&range), &memory).await.unwrap();
        assert!(cursor.pending.is_empty());
        let charge = cow_tree_step::load_reserve_bytes(root.length as usize);
        assert_eq!(memory.used_bytes(), charge);
        let stored = cursor.leaf.as_ref().unwrap().rows.row(3).value.as_ptr();
        cursor.pop_row(|row| assert_eq!(row.value.as_ptr(), stored)).unwrap();
        assert_eq!(memory.used_bytes(), charge);
        cursor.pop_row(|row| assert_eq!(row.key, key(4).as_slice())).unwrap();
        assert!(cursor.front().is_none());
        assert_eq!(memory.used_bytes(), 0);

        let empty = key(99)..key(100);
        let mut cursor = DiffCursor::new(Some(&root));
        cursor.expand(&store, Keys::In(&empty), &memory).await.unwrap();
        assert!(cursor.front().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn page_walks_preserve_child_summaries_and_stop_at_closed_names() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let mut edges = Vec::new();
        for i in 0..2 {
            let child = apply(&store, None, vec![put(i)], &memory).await.unwrap().unwrap().with_summary(key(i));
            edges.push(Edge { first: key(i), last: key(i), root: child });
        }
        let children: Vec<_> = edges.iter().map(|edge| edge.root.clone()).collect();
        let (descriptor, bytes) = encode(&Page::Branch(edges), 1).unwrap();
        let root = RootRef::at(store.put_allocated(descriptor, bytes).await.unwrap(), descriptor).unwrap();
        let pages = reachable(&store, &root).await.unwrap();
        assert_eq!(pages.len(), 3);
        let mut walk = ReachablePages::new(&root);
        assert_eq!(walk.next(&store).await.unwrap().unwrap().0, root);
        for child in &children {
            assert!(pages.contains(child));
            let (page, rows) = walk.next(&store).await.unwrap().unwrap();
            assert_eq!(&page, child);
            assert_eq!(rows.unwrap().row_count(), 1);
        }
        assert!(walk.next(&store).await.unwrap().is_none());
        let closed = BTreeSet::from([children[0].address]);
        let before = reads(&store);
        let names = unclosed_pages(&store, [root.clone(), root.clone()], &closed).await.unwrap();
        assert_eq!(names, BTreeSet::from([root.address, children[1].address]));
        assert_eq!(reads(&store) - before, 1);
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
