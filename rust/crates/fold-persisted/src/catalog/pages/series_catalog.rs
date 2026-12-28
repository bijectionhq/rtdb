//! A compressed binary radix tree over domain-separated record addresses.
//! The resident routing index holds names and prefixes only. The first
//! prefix in any nonempty interval is the root of that interval. Parent
//! pages therefore need neither a resident body nor an I/O on the write path.
use super::{BTreeMap, BTreeSet, Bytes, Digest, ObjectName, PageRef, PageStore, Result, RootImage,
    SeriesPages, corrupt, decode, encode, sha256};
use crate::{history::InstantSeriesManifest, persisted::timeseries_store::{DecodeBudget, SeriesRecords}};
use imbl::OrdMap;
use super::series::Buffered;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use std::sync::Arc;
use serde::{Deserialize, Serialize};
use std::ops::Range;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_catalog_step;
use series_catalog_step as step;

#[allow(clippy::indexing_slicing, reason = "The radix step proves each digest index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_catalog_w43_step;
use series_catalog_w43_step as radix;

const WIDTH: usize = 256 << 10;
const CHUNK: usize = WIDTH - 12;
const FANOUT: usize = 2048;
const BITS: u16 = 256;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
struct Path {
    key: Digest,
    // Above BITS, an overflow page of the leaf with this key.
    depth: u16,
}

impl Path {
    fn leaf(key: Digest) -> Self { Self { key, depth: BITS } }

    fn prefix(mut key: Digest, depth: u16) -> Self {
        for (index, byte) in key.iter_mut().enumerate() {
            *byte &= step::prefix_mask(depth, index as u16);
        }
        Self { key, depth }
    }

    fn child(mut self, right: bool) -> Self {
        if right && let Some(byte) = self.key.get_mut(usize::from(self.depth / 8)) {
            *byte |= radix::branch_mask(self.depth);
        }
        self.depth += 1;
        self
    }

    fn covers(self, path: Self) -> bool {
        radix::covers(self.depth, path.depth, Self::prefix(path.key, self.depth) == self)
    }
}

fn value_key(id: Digest) -> Digest {
    use sha2::{Digest as _, Sha256};
    Sha256::new_with_prefix(b"rtdb.series.value/v1").chain_update(id).finalize().into()
}

#[derive(Serialize, Deserialize)]
enum Node {
    Branch(Path, [PageRef; 2]),
    Record(Vec<u8>),
    Value(Digest, u64, u64, Vec<PageRef>),
    Parts(Vec<PageRef>),
}

impl Node {
    fn children(&self) -> &[PageRef] {
        match self {
            Self::Branch(_, pair) => pair,
            Self::Parts(parts) | Self::Value(.., parts) => parts,
            Self::Record(_) => &[],
        }
    }

    fn valid_shape(&self) -> bool {
        match self {
            Self::Branch(path, _) => radix::valid_branch(path.depth, *path == Path::prefix(path.key, path.depth)),
            Self::Record(chunk) => step::is_filled(chunk.len(), CHUNK),
            Self::Value(_, _, count, pages) => radix::valid_directory(*count, pages.len(), FANOUT),
            Self::Parts(parts) => step::needs_level(parts.len()) && parts.len() <= FANOUT,
        }
    }

    fn shift_children(&mut self, moved: &BTreeMap<PageRef, PageRef>, shift: &impl Fn(PageRef) -> Result<PageRef>) -> Result<()> {
        let children: &mut [PageRef] = match self {
            Self::Branch(_, pair) => pair,
            Self::Parts(parts) => parts,
            Self::Value(.., pages) => {
                for page in pages { *page = shift(*page)?; }
                return Ok(());
            }
            Self::Record(_) => return Ok(()),
        };
        for page in children {
            if shift(*page)? != *page {
                *page = *moved.get(&*page).ok_or_else(|| corrupt("Missing shifted series child"))?;
            }
        }
        Ok(())
    }

    fn open(page: PageRef, bytes: &[u8]) -> Result<Self> {
        if step::exceeds_width(bytes.len(), WIDTH) { return Err(corrupt("Oversized series metadata page")); }
        let node: Self = decode(bytes)?;
        if !node.valid_shape() || node.children().iter().any(|child| !rtdb_catalog::page_names::readback::nested(
            page.name.seq, child.name.space == page.name.space, child.name.seq,
        )) { return Err(corrupt("Invalid series metadata children")); }
        Ok(node)
    }
}

type Link = (Path, PageRef);

#[derive(Clone, Debug, Default)]
pub(super) struct SeriesCatalog {
    paths: OrdMap<Path, PageRef>,
    names: OrdMap<PageRef, Path>,
    // Only unpublished pages and pages explicitly requested for republication.
    pending: OrdMap<PageRef, Bytes>,
    index: InstantSeriesManifest,
}

impl SeriesCatalog {
    pub(super) fn root(&self) -> Option<PageRef> { self.paths.get_min().map(|(_, p)| *p) }
    pub(super) fn changes<'a>(&'a self, next: &'a Self) -> impl Iterator<Item = (PageRef, bool)> + 'a {
        use imbl::ordmap::DiffItem;
        self.names.diff(&next.names).filter_map(|change| match change {
            DiffItem::Add(page, _) => Some((*page, true)),
            DiffItem::Remove(page, _) => Some((*page, false)),
            DiffItem::Update { .. } => None,
        })
    }

    pub(super) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ { self.names.keys().copied() }
    pub(super) fn index(&self) -> &InstantSeriesManifest { &self.index }
    pub(super) fn stored(&mut self) { self.pending = OrdMap::new(); }
    pub(super) fn held_bytes(&self) -> usize {
        step::resident_bytes(self.index.is_empty(), self.index.catalog_bytes())
    }

    fn child(&self, prefix: Path) -> Result<Link> {
        let (&path, &page) = self.paths.range(prefix..).next().filter(|(path, _)| prefix.covers(**path))
            .ok_or_else(|| corrupt("Missing series radix child"))?;
        Ok((path, page))
    }

    fn forget(&mut self, (path, page): Link) {
        self.paths.remove(&path);
        self.names.remove(&page);
        self.pending.remove(&page);
    }

    fn put(&mut self, root: &mut RootImage, path: Path, node: &Node) -> Result<Link> {
        let raw = encode(node)?;
        if step::exceeds_width(raw.len(), WIDTH) { return Err(corrupt("Oversized series node")); }
        let digest = sha256(&raw);
        if let Some(&old) = self.paths.get(&path) {
            if old.digest == digest { return Ok((path, old)); }
            self.forget((path, old));
        }
        let page = root.rename(digest)?;
        self.paths.insert(path, page);
        self.names.insert(page, path);
        self.pending.insert(page, raw);
        Ok((path, page))
    }

    fn write_parts(&mut self, root: &mut RootImage, key: Digest, chunks: impl Iterator<Item = Node>) -> Result<Node> {
        let mut parts = Vec::new();
        for node in chunks {
            if step::is_full(parts.len(), FANOUT) { return Err(corrupt("Oversized series record")); }
            let depth = BITS + 1 + parts.len() as u16;
            parts.push(self.put(root, Path { key, depth }, &node)?.1);
        }
        self.trim_parts(key, parts.len());
        Ok(Node::Parts(parts))
    }

    fn overflow(&mut self, root: &mut RootImage, key: Digest, node: Option<Node>) -> Result<Option<Node>> {
        match node {
            Some(Node::Record(bytes)) if bytes.len() > CHUNK => {
                let chunks = bytes.chunks(CHUNK).map(|chunk| Node::Record(chunk.to_vec()));
                self.write_parts(root, key, chunks).map(Some)
            }
            Some(Node::Value(id, length, count, pages)) if pages.len() > FANOUT => {
                let chunks = pages.chunks(FANOUT).map(|chunk| Node::Value(id, length, count, chunk.to_vec()));
                self.write_parts(root, key, chunks).map(Some)
            }
            single => {
                self.trim_parts(key, 0);
                Ok(single)
            }
        }
    }

    fn trim_parts(&mut self, key: Digest, kept: usize) {
        let mut tail = Path { key, depth: BITS + 1 + kept as u16 };
        while let Some(&page) = self.paths.get(&tail) {
            self.forget((tail, page));
            tail.depth += 1;
        }
    }

    fn leaf(&mut self, root: &mut RootImage, key: Digest, node: Option<Node>) -> Result<Option<Link>> {
        let path = Path::leaf(key);
        let node = self.overflow(root, key, node)?;
        if let Some(node) = node { return self.put(root, path, &node).map(Some); }
        if let Some(&page) = self.paths.get(&path) { self.forget((path, page)); }
        Ok(None)
    }

    fn prior_children(&self, path: Path, old: Option<Link>) -> Result<(Option<Link>, Option<Link>)> {
        match old {
            Some((prior, _)) if prior == path => Ok((Some(self.child(path.child(false))?), Some(self.child(path.child(true))?))),
            Some((prior, _)) if radix::bit(&prior.key, path.depth) => Ok((None, old)),
            Some(_) | None => Ok((old, None)),
        }
    }

    /// Partition the sorted batch once at each fork. A split can be above
    /// the old root, and removal of the last sibling collapses a fork.
    fn apply(&mut self, root: &mut RootImage, old: Option<Link>, edits: &mut [(Digest, Option<Node>)]) -> Result<Option<Link>> {
        let Some((first, _)) = edits.first() else { return Ok(old) };
        let key = *first;
        let mut depth = edits.last().map_or(BITS, |(last, _)| radix::common(&key, last));
        if let Some((path, _)) = old {
            depth = radix::split_depth(depth, path.depth, radix::common(&key, &path.key));
        }
        if depth == BITS {
            let item = edits.first_mut().ok_or_else(|| corrupt("Missing series edit"))?;
            return self.leaf(root, key, item.1.take());
        }
        let path = Path::prefix(key, depth);
        let (left, right) = self.prior_children(path, old)?;
        let split = edits.partition_point(|(k, _)| !radix::bit(k, depth));
        let (a, b) = edits.split_at_mut(split);
        let a = self.apply(root, left, a)?;
        let b = self.apply(root, right, b)?;
        self.combine(root, path, old, a, b)
    }

    fn combine(
        &mut self, root: &mut RootImage, path: Path, old: Option<Link>, a: Option<Link>, b: Option<Link>,
    ) -> Result<Option<Link>> {
        if let (Some((_, l)), Some((_, r))) = (a, b) {
            return self.put(root, path, &Node::Branch(path, [l, r])).map(Some);
        }
        if let Some(link) = old.filter(|(prior, _)| *prior == path) { self.forget(link); }
        Ok(a.or(b))
    }

    pub(super) fn revised(
        &self, root: &mut RootImage, index: InstantSeriesManifest, values: &SeriesPages, dirty: Vec<Digest>,
    ) -> Result<Self> {
        let mut edits = index.records_since(&self.index)?.into_iter()
            .map(|(key, item)| (key, item.map(Node::Record))).collect::<BTreeMap<_, _>>();
        for id in dirty {
            let item = values.directory(&id).map(|(length, count, pages)| Node::Value(id, length, count, pages.to_vec()));
            if edits.insert(value_key(id), item).is_some() { return Err(corrupt("Conflicting series addresses")); }
        }
        let mut next = self.clone();
        let old = self.paths.get_min().copied();
        next.apply(root, old, &mut edits.into_iter().collect::<Vec<_>>())?;
        next.index = index;
        Ok(next)
    }

    pub(super) fn localized(&self, root: &mut RootImage, values: &SeriesPages, budget: &Arc<MemoryBudget>) -> Result<Self> {
        // Rebuilding the radix keeps both the record patch and encoded pages
        // alive. Once built, each output page owns just its stored length.
        let mut grant = reserve(budget, step::patch_charge(self.held_bytes()))?;
        let mut next = Self::default().revised(root, self.index.clone(), values, values.ids().copied().collect())?;
        let total = next.pending.values().map(Bytes::len).fold(0, usize::saturating_add);
        grant.settle_to(total)?;
        for (page, raw) in next.pending.clone().iter() {
            next.pending.insert(*page, Buffered::hold(raw.clone(), grant.split_off(raw.len())?));
        }
        Ok(next)
    }

    pub(super) async fn read(store: &PageStore, root: Option<PageRef>, held: usize) -> Result<(Self, SeriesPages)> {
        let mut catalog = Self::default();
        let mut values = SeriesPages::default();
        let require = |index, scratch| require_open(store, held, index, scratch);
        let Some(root) = root else {
            require(0, 0)?;
            return Ok((catalog, values));
        };
        let budget = DecodeBudget::Opening { held: 0, require: &require };
        let mut reader = Reader { store, budget, seen: BTreeSet::new(), records: SeriesRecords::default() };
        let mut stack = vec![(root, Path { key: [0; 32], depth: 0 })];
        while let Some((page, expected)) = stack.pop() {
            let (node, _buffer) = reader.open(page, expected.depth).await?;
            let path = match node {
                Node::Branch(path, [left, right]) => {
                    stack.push((right, path.child(true)));
                    stack.push((left, path.child(false)));
                    path
                }
                Node::Parts(parts) => catalog.install_parts(&mut reader, &mut values, parts).await?,
                leaf => Path::leaf(reader.install(leaf, &mut values)?),
            };
            if !expected.covers(path) { return Err(corrupt("Misplaced series radix page")); }
            catalog.remember(path, page)?;
        }
        drop(reader.seen);
        catalog.index = reader.records.finish(&mut reader.budget)?;
        // The catalog price includes the radix, value directory and decoded
        // index. Replace the construction estimate instead of adding it again.
        require(catalog.held_bytes(), 0)?;
        catalog.index.check_directory(&values)?;
        Ok((catalog, values))
    }

    async fn install_parts(&mut self, reader: &mut Reader<'_>, values: &mut SeriesPages, parts: Vec<PageRef>) -> Result<Path> {
        let (leaf, _buffer) = reader.join(&parts).await?;
        let key = reader.install(leaf, values)?;
        for (i, part) in parts.into_iter().enumerate() {
            self.remember(Path { key, depth: BITS + 1 + i as u16 }, part)?;
        }
        Ok(Path::leaf(key))
    }

    fn remember(&mut self, path: Path, page: PageRef) -> Result<()> {
        if self.paths.insert(path, page).is_some() { return Err(corrupt("Repeated series radix path")); }
        self.names.insert(page, path);
        Ok(())
    }

    pub(super) async fn recheck(&self, store: &PageStore) -> Result<()> {
        for page in self.pages() { fetch(store, page).await?; }
        Ok(())
    }

    pub(super) async fn prepare(&mut self, store: &PageStore, range: Range<PageRef>, budget: &Arc<MemoryBudget>) -> Result<()> {
        for (&page, _) in self.names.range(range) {
            if !self.pending.contains_key(&page) {
                let _scratch = budget.reserve(WIDTH)?;
                let raw = store.fetch(page).await?;
                if step::exceeds_width(raw.len(), WIDTH) { return Err(corrupt("Oversized series metadata page")); }
                let retained = budget.reserve(raw.len())?;
                self.pending.insert(page, Buffered::hold(raw, retained));
            }
        }
        Ok(())
    }

    /// The allocation interval is child-first. Remove the entire old interval
    /// before inserting moved names since the two intervals may overlap.
    pub(super) fn shifted(
        &self, range: Range<PageRef>, shift: impl Fn(PageRef) -> Result<PageRef>, budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut next = self.clone();
        let mut moved = BTreeMap::<PageRef, PageRef>::new();
        for (&page, _) in self.names.range(range.clone()) {
            next.names.remove(&page);
            next.pending.remove(&page);
        }
        for (&page, &path) in self.names.range(range) {
            let raw = self.pending.get(&page).ok_or_else(|| corrupt("Unprepared series metadata shift"))?;
            // A shift replaces fixed-width child names and digests.
            let retained = budget.reserve(raw.len())?;
            let _scratch = budget.reserve(step::patch_charge(raw.len()))?;
            let mut node = Node::open(page, raw)?;
            node.shift_children(&moved, &shift)?;
            let bytes = encode(&node)?;
            let new = PageRef { digest: sha256(&bytes), ..shift(page)? };
            moved.insert(page, new);
            next.names.insert(new, path);
            next.paths.insert(path, new);
            next.pending.insert(new, Buffered::hold(bytes, retained));
        }
        Ok(next)
    }

    pub(super) fn write(&self, range: Range<PageRef>, out: &mut Vec<(ObjectName, Bytes)>) -> Result<()> {
        for (&page, _) in self.names.range(range) {
            let raw = self.pending.get(&page).ok_or_else(|| corrupt("Unprepared series metadata page"))?;
            out.push((page.name, raw.clone()));
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn life_edges(root: PageRef, pages: &BTreeMap<ObjectName, &Bytes>,
        edges: &mut BTreeMap<ObjectName, Vec<super::ObjectRef>>) -> Result<()> {
        let mut pending = vec![root];
        while let Some(page) = pending.pop() {
            let Some(bytes) = super::delta_bytes(pages, page)? else { continue };
            let node = Node::open(page, bytes)?;
            if edges.insert(page.name, node.children().iter().copied().map(PageRef::edge).collect()).is_some() {
                return Err(corrupt("Repeated series metadata page"));
            }
            for &child in node.children() {
                if matches!(node, Node::Value(..)) {
                    if super::delta_bytes(pages, child)?.is_some() { edges.insert(child.name, Vec::new()); }
                } else { pending.push(child); }
            }
        }
        Ok(())
    }
}

fn require_open(store: &PageStore, held: usize, index: usize, scratch: usize) -> Result<()> {
    let (_, peak) = step::read_charge(held, index, scratch);
    store.memory.as_ref().map_or(Ok(()), |memory| memory.require(peak, None))
}

fn reserve_overflow<T>(items: &mut Vec<T>, more: usize, buffer: &mut Option<MemoryReservation>) -> Result<()> {
    if let Some(grant) = buffer {
        let count = step::held_with(items.len(), more);
        grant.cover(step::buffer_bytes(count, size_of::<T>()))?;
    }
    items.reserve_exact(more);
    Ok(())
}

fn reserve(budget: &Arc<MemoryBudget>, bytes: usize) -> Result<MemoryReservation> {
    Arc::try_unwrap(budget.reserve(bytes)?).map_err(|_| {
        rtdb_value::error::Anomaly::from_code(rtdb_catalog::errors::ADMISSION, "A fresh series reservation is shared")
    })
}

async fn fetch(store: &PageStore, page: PageRef) -> Result<(Option<MemoryReservation>, Bytes)> {
    let scratch = store.memory.as_ref().map(|memory| reserve(memory.series_budget(), 3 * WIDTH)).transpose()?;
    let raw = store.fetch(page).await?;
    if step::exceeds_width(raw.len(), WIDTH) { return Err(corrupt("Oversized series metadata page")); }
    Ok((scratch, raw))
}

struct Reader<'a> {
    store: &'a PageStore,
    budget: DecodeBudget<'a>,
    seen: BTreeSet<ObjectName>,
    records: SeriesRecords,
}

impl Reader<'_> {
    async fn open(&mut self, page: PageRef, depth: u16) -> Result<(Node, Option<MemoryReservation>)> {
        self.budget.charge(6 * size_of::<Link>(), 0)?;
        if !step::may_open(self.seen.insert(page.name), depth as usize, BITS as usize + 1) {
            return Err(corrupt("Repeated or overdeep series page"));
        }
        let (mut scratch, raw) = fetch(self.store, page).await?;
        let node = Node::open(page, &raw)?;
        drop(raw);
        if let Some(buffer) = &mut scratch {
            let bytes = match &node {
                Node::Record(bytes) => bytes.capacity(),
                Node::Value(.., pages) | Node::Parts(pages) => step::buffer_bytes(pages.capacity(), size_of::<PageRef>()),
                Node::Branch(..) => 0,
            };
            buffer.settle_to(bytes)?;
        }
        Ok((node, scratch))
    }

    fn install(&mut self, node: Node, values: &mut SeriesPages) -> Result<Digest> {
        match node {
            Node::Record(bytes) => self.records.take(&bytes, &mut self.budget),
            Node::Value(id, length, count, pages) => {
                self.budget.charge(step::directory_charge(pages.len(), size_of::<PageRef>()), 0)?;
                if pages.iter().any(|page| !self.seen.insert(page.name)) { return Err(corrupt("Repeated series extent")); }
                values.install(id, length, count, pages)?;
                Ok(value_key(id))
            }
            Node::Branch(..) | Node::Parts(_) => Err(corrupt("Expected series leaf")),
        }
    }

    async fn join(&mut self, parts: &[PageRef]) -> Result<(Node, Option<MemoryReservation>)> {
        let (&first, rest) = parts.split_first().ok_or_else(|| corrupt("Empty series overflow"))?;
        let (mut node, mut buffer) = self.open(first, BITS + 1).await?;
        // The last part determines the exact length. Reserve the assembled
        // buffer before reading the interior, including for value directories.
        let (&last, middle) = rest.split_last().ok_or_else(|| corrupt("Short series overflow"))?;
        let (tail, _tail_buffer) = self.open(last, BITS + 1).await?;
        match (&mut node, &tail) {
            (Node::Record(bytes), Node::Record(end)) if bytes.len() == CHUNK => {
                let more = step::overflow_room(middle.len(), CHUNK, end.len());
                reserve_overflow(bytes, more, &mut buffer)?;
            }
            (Node::Value(id, length, count, pages), Node::Value(other, size, refs, end))
                if radix::starts_directory_step(*id == *other, (*length, *count), (*size, *refs), pages.len(), FANOUT) =>
            {
                let more = step::overflow_room(middle.len(), FANOUT, end.len());
                reserve_overflow(pages, more, &mut buffer)?;
            }
            _ => return Err(corrupt("Inconsistent series overflow pages")),
        }
        for &page in middle {
            let (part, _part_buffer) = self.open(page, BITS + 1).await?;
            Self::append_part(&mut node, part, false)?;
        }
        Self::append_part(&mut node, tail, true)?;
        Ok((node, buffer))
    }

    fn append_part(node: &mut Node, part: Node, last: bool) -> Result<()> {
        match (node, part) {
            (Node::Record(bytes), Node::Record(chunk)) if step::may_append_record(bytes.len(), CHUNK) => {
                if !step::accepts_part(last, chunk.len(), CHUNK) { return Err(corrupt("Short interior series chunk")); }
                bytes.extend(chunk);
            }
            (Node::Value(id, length, count, pages), Node::Value(other, size, refs, chunk))
                if radix::extends_directory(
                    radix::same_directory_step(*id == other, (*length, *count), (size, refs)), pages.len(), chunk.len(), FANOUT,
                ) =>
            {
                if !step::accepts_part(last, chunk.len(), FANOUT) { return Err(corrupt("Short interior value directory")); }
                pages.extend(chunk);
            }
            _ => return Err(corrupt("Inconsistent series overflow pages")),
        }
        Ok(())
    }
}

#[test]
fn series_catalog_page_and_record_boundaries() {
    assert!(!step::exceeds_width(WIDTH, WIDTH));
    assert!(step::exceeds_width(WIDTH + 1, WIDTH));
    assert!(step::may_append_record(2 * CHUNK, CHUNK));
    assert!(!step::may_append_record(2 * CHUNK - 1, CHUNK));
    assert!(step::accepts_part(true, 1, CHUNK));
    assert!(!step::accepts_part(false, FANOUT - 1, FANOUT));
    assert!(step::accepts_part(false, FANOUT, FANOUT));
    assert_eq!(step::overflow_room(2, CHUNK, 7), 2 * CHUNK + 7);
    assert_eq!(step::overflow_room(usize::MAX, FANOUT, 1), usize::MAX);
    assert_eq!(step::patch_charge(usize::MAX / 2 + 1), usize::MAX);
    assert_eq!(step::buffer_bytes(5, 8), 40);
    assert_eq!(step::buffer_bytes(usize::MAX, 2), usize::MAX);
    assert_eq!(step::directory_charge(2, 8), 2048 + 80);
    assert_eq!(step::directory_charge(usize::MAX, 1), usize::MAX);
    assert_eq!(step::read_charge(10, 5, 3), (15, 18));
    assert_eq!(step::read_charge(1, 2, usize::MAX), (3, usize::MAX));
}

#[test]
fn directory_overflow_needs_a_full_first_page_and_one_value_identity() {
    let first = (9000, 3);
    assert!(radix::starts_directory_step(true, first, first, 2, 2));
    assert!(!radix::starts_directory_step(true, first, first, 1, 2));
    assert!(!radix::starts_directory_step(false, first, first, 2, 2));
    assert!(!radix::starts_directory_step(true, first, (9001, 3), 2, 2));
    assert!(!radix::starts_directory_step(true, first, (9000, 4), 2, 2));
}

#[test]
fn a_partial_prefix_keeps_only_the_high_bits_of_its_last_byte() {
    for index in 0..32u16 {
        for bits in 1..8u16 {
            let depth = index * 8 + bits;
            assert_eq!(step::prefix_mask(depth, index), !(u8::MAX >> bits));
        }
    }
}

#[test]
fn every_radix_split_selects_opposite_children() {
    let zero = [0; 32];
    assert_eq!(radix::common(&zero, &zero), BITS);
    for depth in 0..BITS {
        let mut key = zero;
        *key.get_mut(usize::from(depth / 8)).unwrap() = 128 >> (depth % 8);
        let prefix = Path::prefix(key, depth);
        assert_eq!(radix::common(&zero, &key), depth);
        assert!(!radix::bit(&zero, depth));
        assert!(radix::bit(&key, depth));
        assert!(prefix.child(true).covers(Path::leaf(key)));
        assert!(!prefix.child(false).covers(Path::leaf(key)));
        assert!(!prefix.child(true).covers(prefix));
    }
    assert!(!radix::bit(&zero, BITS));
}

#[test]
fn overflow_pages_are_bounded_and_removing_a_sibling_promotes_the_old_leaf() -> Result<()> {
    let mut root = RootImage::empty(super::SpaceId([1; 32]));
    let mut catalog = SeriesCatalog::default();
    let a = [0; 32];
    let mut b = a;
    b[31] = 1;
    let first = catalog.apply(&mut root, None, &mut [(a, Some(Node::Record(vec![9; CHUNK + 1])))])?.unwrap();
    assert_eq!(catalog.pending.len(), 3);
    for (&page, bytes) in catalog.pending.iter() {
        assert!(bytes.len() <= WIDTH);
        Node::open(page, bytes)?;
    }
    catalog.stored();
    assert!(catalog.pending.is_empty());
    let fork = catalog.apply(&mut root, Some(first), &mut [(b, Some(Node::Record(vec![7])))])?.unwrap();
    assert_eq!(fork.0.depth, BITS - 1);
    assert_eq!(catalog.pending.len(), 2);
    assert_eq!(catalog.root(), Some(fork.1));
    let collapsed = catalog.apply(&mut root, Some(fork), &mut [(b, None)])?;
    assert_eq!(collapsed, Some(first));
    assert!(catalog.pending.is_empty());
    assert_eq!(catalog.root(), Some(first.1));
    catalog.apply(&mut root, collapsed, &mut [(a, None)])?;
    assert_eq!(catalog.pages().count(), 0);
    assert_eq!(catalog.root(), None);
    Ok(())
}
