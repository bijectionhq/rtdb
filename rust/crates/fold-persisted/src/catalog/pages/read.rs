use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, HashMap}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_blob::key::ObjectKey;
use {rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, lru::Lru}, rtdb_value::object::ObjectRef, rtdb_keys::lineage::ObjectNameKey, rtdb_value::error::Result};

use super::{LeafPage, PageRef, TableCat, TopMeta, WireRef,
    census_pages::CensusPage, corrupt, decode, decode_table, decode_top, known_format, masks::MaskPage, root::InstalledImage, stored_key,
    tables::{TableBody, TableSlot}};

/// The store pages are read from, with the key of the lineage whose top pages it names.
#[derive(Clone)]
pub(super) struct PageStore {
    pub(super) objects: Arc<UnitStore>,
    pub(super) names: ObjectNameKey,
}

impl PageStore {
    pub(super) fn cache_key(&self, page: PageRef) -> CacheKey {
        CacheKey { page, lineage: self.names.name(&page.digest) }
    }

    pub(super) fn key(&self, page: PageRef) -> Result<ObjectKey> { stored_key(page, &self.names) }

    /// A page by the digest its parent records, which lets the store read it from a zone peer and verify any copy.
    pub(super) async fn fetch(&self, page: PageRef) -> Result<Bytes> {
        Ok(self.objects.read_object(&self.key(page)?, ObjectRead::Expecting(&page.digest)).await?)
    }

    pub(super) async fn load_table(&self, table: &rtdb_value::id::TableRef, slot: &TableSlot, cache: &PageCache) -> Result<Arc<TableBody>> {
        let bytes = self.fetch(slot.page).await?;
        let mut weight = bytes.len();
        let page = decode_table(&bytes)?;
        let mut cat = TableCat {
            leaves: OrdMap::new(), flushed: slot.scalars.flushed, last_write: slot.scalars.last_write,
            last_erase: slot.scalars.last_erase, floor: slot.scalars.floor,
            retired: slot.scalars.retired,
        };
        let mut leaves = OrdMap::new();
        for (prefix, wire) in page.leaves {
            let reference = wire.into_ref();
            let raw = self.fetch(reference).await?;
            weight = weight.saturating_add(raw.len());
            let leaf: LeafPage = decode(&raw)?;
            cat.leaves.insert(prefix.clone(), Arc::new(leaf.into_leaf(table)?));
            leaves.insert(prefix, reference);
        }
        // Each masked leaf's masks (SHARD-v2 R60 P1 §5), from the mask page the table page names beside it.
        let mut masks = OrdMap::new();
        for (prefix, wire) in page.masks {
            let reference = wire.into_ref();
            let raw = self.fetch(reference).await?;
            weight = weight.saturating_add(raw.len());
            let mask: MaskPage = decode(&raw)?;
            let leaf = cat.leaves.get_mut(&prefix).ok_or_else(|| corrupt("A table page names a mask page of no leaf"))?;
            mask.restore(Arc::make_mut(leaf))?;
            masks.insert(prefix, reference);
        }
        let body = Arc::new(TableBody { cat, leaves, masks });
        cache.insert_table(self.cache_key(slot.page), &body, weight);
        Ok(body)
    }
}

impl std::fmt::Debug for PageStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("PageStore") }
}

/// The object key of every page `root` reaches: the top page, its fold-metadata, schema and stats pages, and each
/// table page with its
/// leaf pages. Leaf pages are named by their table page and never fetched, and a table page is read from `cache` when
/// resident, so the walk holds one table page's references at a time.
/// `names` is the key of the lineage `root` belongs to.
pub fn reachable_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>)
    -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
{
    walk_pages(root, store, names, cache, true)
}

/// The catalog pages needed to find a root's files, independently of its sketches.
pub fn reachable_index_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>)
    -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
{
    walk_pages(root, store, names, cache, false)
}

fn walk_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, sketches: bool)
    -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
{
    let store = PageStore { objects: store, names };
    let walk = ReachWalk { roots: vec![root], ready: Vec::new(), census: Vec::new(), tables: Vec::new().into_iter() };
    futures::stream::try_unfold(walk, move |walk| {
        let (store, cache) = (store.clone(), Arc::clone(&cache));
        async move { walk.step(&store, &cache, sketches).await }
    })
}

struct ReachWalk {
    /// The roots still to walk: the one asked for, then each shard root a root of roots lists.
    roots: Vec<ObjectRef>,
    ready: Vec<PageRef>,
    census: Vec<PageRef>,
    tables: std::vec::IntoIter<PageRef>,
}

impl ReachWalk {
    async fn step(mut self, store: &PageStore, cache: &PageCache, sketches: bool) -> Result<Option<(ObjectKey, Self)>> {
        loop {
            if let Some(page) = self.ready.pop() { return Ok(Some((store.key(page)?, self))); }
            if let Some(page) = self.census.pop() {
                let body: CensusPage = decode(&store.fetch(page).await?)?;
                self.census.extend(body.children().into_iter().map(|(_, page)| page));
                return Ok(Some((store.key(page)?, self)));
            }
            if let Some(table) = self.tables.next() {
                self.ready = match cache.table(&store.cache_key(table)) {
                    Some(body) => body.leaves.values().chain(body.masks.values()).copied().collect(),
                    None => {
                        let page = decode_table(&store.fetch(table).await?)?;
                        page.leaves.into_iter().chain(page.masks).map(|(_, page)| page.into_ref()).collect()
                    }
                };
                self.ready.push(table);
                continue;
            }
            let Some(root) = self.roots.pop() else { return Ok(None); };
            let mut top = decode_top(&store.fetch(PageRef { name: root.name, digest: root.digest }).await?)?;
            if !known_format(top.format) || top.database_id != root.name.space.bytes() {
                return Err(corrupt("The catalog root belongs to another database id or page format"));
            }
            // A root of roots reaches every shard root it lists, and so each of their pages (SHARD-v1 §8).
            self.roots.extend(top.shard_roots()?.into_iter().map(|shard| shard.root));
            if let TopMeta::Paged(pages) = top.head {
                self.ready.extend(pages.into_iter().map(WireRef::into_ref));
            }
            self.census.extend(top.census.map(WireRef::into_ref));
            self.ready.extend(top.schema.map(WireRef::into_ref));
            self.ready.extend(top.stats.map(WireRef::into_ref));
            // The anchor table's page is the root's own (SHARD-v2 §5.1 §2): it is collected once no retained root names it.
            self.ready.extend(top.anchors.map(WireRef::into_ref));
            if sketches {
                self.ready.extend(top.sketches.into_iter().map(|sketch| sketch.page.into_ref()));
            }
            self.ready.push(PageRef { name: root.name, digest: root.digest });
            self.tables = top.tables.into_iter().map(|table| table.page.into_ref()).collect::<Vec<_>>().into_iter();
        }
    }
}

/// An LRU of decoded catalog images and table leaves, bounded in the bytes of the pages they were decoded from.
/// A table whose leaves a caller still holds stays reachable after eviction, so a view taken by `tries` keeps deciding against the same state.
/// Each cached page holds a reservation on the cache's share of the node's memory budget; when the budget has no
/// room, the cache evicts, and a page it still cannot fit is left uncached rather than refused.
#[derive(Debug)]
pub struct PageCache {
    share: Arc<MemoryBudget>,
    /// What a read the catalog holds only while it folds an event, such as an output's meta file, is funded from.
    pub(super) reads: Arc<MemoryBudget>,
    /// How many sketch pages an install fetches at once.
    pub(super) sketch_fetches: usize,
    inner: Mutex<CacheInner>,
}

/// How many sketch pages an install fetches at once, unless its cache is configured otherwise.
pub const DEFAULT_SKETCH_FETCHES: usize = 16;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct CacheKey {
    pub(super) page: PageRef,
    pub(super) lineage: [u8; 32],
}

const HELD_TABLES: usize = 4096;

#[derive(Debug)]
struct CacheInner {
    bytes: usize,
    tick: u64,
    entries: HashMap<CacheKey, CachedPage>,
    order: BTreeMap<u64, CacheKey>,
    held: Lru<CacheKey, Weak<TableBody>>,
}

#[derive(Debug)]
struct CachedPage { page: DecodedPage, _charge: Arc<MemoryReservation>, bytes: usize, last: u64 }

#[derive(Clone, Debug)]
enum DecodedPage {
    Image(Arc<InstalledImage>),
    Table(Arc<TableBody>),
}

impl Default for CacheInner {
    fn default() -> Self {
        Self { bytes: 0, tick: 0, entries: HashMap::new(), order: BTreeMap::new(), held: Lru::new(HELD_TABLES) }
    }
}

impl CacheInner {
    fn get(&mut self, reference: &CacheKey) -> Option<DecodedPage> {
        let entry = self.entries.get_mut(reference)?;
        self.tick += 1;
        let previous = std::mem::replace(&mut entry.last, self.tick);
        self.order.remove(&previous);
        self.order.insert(self.tick, *reference);
        Some(entry.page.clone())
    }

    fn evict(&mut self, reference: &CacheKey) -> bool {
        let Some(evicted) = self.entries.remove(reference) else { return false; };
        self.order.remove(&evicted.last);
        self.bytes -= evicted.bytes;
        true
    }

    fn evict_oldest(&mut self) -> bool {
        let Some((_, &oldest)) = self.order.first_key_value() else { return false; };
        self.evict(&oldest)
    }
}

impl PageCache {
    /// `share` is the cache's scope of the writer's budget; its limit is the cache's size.
    /// Its transient reads are funded from `share` too.
    pub fn new(share: Arc<MemoryBudget>) -> Arc<Self> { Self::funding_reads_from(Arc::clone(&share), share) }

    /// A cache whose transient reads are funded from `reads`, the writer's budget, so that a cache sized at nothing
    /// still folds an event that reads one.
    pub fn funding_reads_from(share: Arc<MemoryBudget>, reads: Arc<MemoryBudget>) -> Arc<Self> {
        Self::fetching_sketches(share, reads, std::num::NonZeroUsize::new(DEFAULT_SKETCH_FETCHES).expect("the default is not zero"))
    }

    /// A cache whose installs fetch up to `sketch_fetches` sketch pages at once.
    pub fn fetching_sketches(share: Arc<MemoryBudget>, reads: Arc<MemoryBudget>, sketch_fetches: std::num::NonZeroUsize) -> Arc<Self> {
        Arc::new(Self { share, reads, sketch_fetches: sketch_fetches.get(), inner: Mutex::default() })
    }
    pub fn retained_bytes(&self) -> usize { self.inner.lock().bytes }

    pub(super) fn table(&self, reference: &CacheKey) -> Option<Arc<TableBody>> {
        let mut inner = self.inner.lock();
        if let Some(DecodedPage::Table(body)) = inner.get(reference) {
            return Some(body);
        }
        let body = inner.held.get_mut(reference).and_then(|held| held.upgrade());
        if body.is_none() { inner.held.remove(reference); }
        body
    }


    pub(super) async fn installed_image(&self, store: &PageStore, root: PageRef) -> Result<Arc<InstalledImage>> {
        let reference = store.cache_key(root);
        let cached = self.inner.lock().get(&reference);
        if let Some(DecodedPage::Image(image)) = cached {
            if let Err(error) = image.recheck(store, root).await {
                self.inner.lock().evict(&reference);
                return Err(error);
            }
            return Ok(image);
        }
        let (image, bytes) = InstalledImage::read(store, root).await?;
        let mut inner = self.inner.lock();
        if let Some(DecodedPage::Image(held)) = inner.get(&reference) {
            return Ok(held);
        }
        let image = Arc::new(image);
        self.insert(&mut inner, reference, DecodedPage::Image(Arc::clone(&image)), bytes);
        Ok(image)
    }

    pub(super) fn insert_table(&self, reference: CacheKey, body: &Arc<TableBody>, bytes: usize) {
        let mut inner = self.inner.lock();
        inner.held.insert(reference, Arc::downgrade(body), 1);
        self.insert(&mut inner, reference, DecodedPage::Table(Arc::clone(body)), bytes);
    }

    fn insert(&self, inner: &mut CacheInner, reference: CacheKey, page: DecodedPage, bytes: usize) {
        let bytes = bytes.max(1);
        if bytes > self.share.limit_bytes() || inner.entries.contains_key(&reference) { return; }
        while inner.bytes > self.share.limit_bytes() - bytes {
            if !inner.evict_oldest() { break; }
        }
        let charge = loop {
            if let Some(charge) = self.share.try_reserve(bytes) { break charge; }
            if !inner.evict_oldest() { return; }
        };
        inner.tick += 1;
        let tick = inner.tick;
        inner.order.insert(tick, reference);
        inner.entries.insert(reference, CachedPage { page, _charge: charge, bytes, last: tick });
        inner.bytes += bytes;
    }
}
