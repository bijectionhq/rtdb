use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, HashMap}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_types::store::ObjectKey;
use rtdb_storage::ObjectStore;
use rtdb_types::{MemoryBudget, MemoryReservation, ObjectNameKey, Result, kernel::ObjectRef};

use super::{LeafPage, PAGE_FORMAT, PageRef, TableCat, TablePage, TopMeta, TopPage, WireRef,
    corrupt, decode, stored_key, tables::{TableBody, TableSlot}};

/// The store pages are read from, with the key of the lineage whose top pages it names.
#[derive(Clone)]
pub(super) struct PageStore {
    pub(super) objects: Arc<dyn ObjectStore>,
    pub(super) names: ObjectNameKey,
}

impl PageStore {
    pub(super) fn key(&self, page: PageRef) -> Result<ObjectKey> { stored_key(page, &self.names) }

    /// A page by the digest its parent records, which lets the store read it from a zone peer and verify any copy.
    pub(super) async fn fetch(&self, page: PageRef) -> Result<Bytes> {
        Ok(self.objects.read_object(&self.key(page)?, ObjectRead::Expecting(&page.digest)).await?)
    }

    pub(super) async fn load_table(&self, slot: &TableSlot, cache: &PageCache) -> Result<Arc<TableBody>> {
        let page: TablePage = decode(&self.fetch(slot.page).await?)?;
        let mut cat = TableCat {
            leaves: OrdMap::new(), flushed: slot.scalars.flushed, last_write: slot.scalars.last_write,
            last_erase: slot.scalars.last_erase, revocations: slot.revocations.clone(), floor: slot.scalars.floor,
            retired: slot.scalars.retired,
        };
        let mut leaves = OrdMap::new();
        let mut bytes = 0usize;
        for (prefix, wire) in page.leaves {
            let reference = wire.into_ref();
            let raw = self.fetch(reference).await?;
            bytes = bytes.saturating_add(raw.len());
            let leaf: LeafPage = decode(&raw)?;
            cat.leaves.insert(prefix.clone(), Arc::new(leaf.into_leaf()?));
            leaves.insert(prefix, reference);
        }
        let body = Arc::new(TableBody { cat, leaves });
        cache.insert_table(slot.page, &body, bytes);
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
pub fn reachable_pages(root: ObjectRef, store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>)
    -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
{
    let store = PageStore { objects: Arc::clone(store), names };
    let walk = ReachWalk { root: Some(root), ready: Vec::new(), tables: Vec::new().into_iter() };
    futures::stream::try_unfold(walk, move |walk| {
        let (store, cache) = (store.clone(), Arc::clone(&cache));
        async move { walk.step(&store, &cache).await }
    })
}

struct ReachWalk {
    root: Option<ObjectRef>,
    ready: Vec<PageRef>,
    tables: std::vec::IntoIter<PageRef>,
}

impl ReachWalk {
    async fn step(mut self, store: &PageStore, cache: &PageCache) -> Result<Option<(ObjectKey, Self)>> {
        loop {
            if let Some(page) = self.ready.pop() { return Ok(Some((store.key(page)?, self))); }
            if let Some(root) = self.root.take() {
                let top: TopPage = decode(&store.fetch(PageRef { name: root.name, digest: root.digest }).await?)?;
                if top.format != PAGE_FORMAT || top.database_id != root.name.database_id.0 {
                    return Err(corrupt("The catalog root belongs to another database id or page format"));
                }
                if let TopMeta::Paged(pages) = top.fold_meta {
                    self.ready.extend(pages.into_iter().map(WireRef::into_ref));
                }
                self.ready.extend(top.schema.map(WireRef::into_ref));
                self.ready.extend(top.stats.map(WireRef::into_ref));
                self.ready.extend(top.sketches.into_iter().map(|sketch| sketch.page.into_ref()));
                self.ready.push(PageRef { name: root.name, digest: root.digest });
                self.tables = top.tables.into_iter().map(|table| table.page.into_ref()).collect::<Vec<_>>().into_iter();
                continue;
            }
            let Some(table) = self.tables.next() else { return Ok(None); };
            self.ready = match cache.table(&table) {
                Some(body) => body.leaves.values().copied().collect(),
                None => {
                    let page: TablePage = decode(&store.fetch(table).await?)?;
                    page.leaves.into_iter().map(|(_, leaf)| leaf.into_ref()).collect()
                }
            };
            self.ready.push(table);
        }
    }
}

/// An LRU of decoded table leaves, bounded in the bytes of the pages they were decoded from. A table whose leaves a
/// caller still holds stays reachable after eviction, so a view taken by `tries` keeps deciding against the same state.
/// Each cached page holds a reservation on the cache's share of the writer's memory budget; when the budget has no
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

#[derive(Debug, Default)]
struct CacheInner {
    bytes: usize,
    tick: u64,
    entries: HashMap<PageRef, CachedTable>,
    order: BTreeMap<u64, PageRef>,
    held: HashMap<PageRef, Weak<TableBody>>,
}

#[derive(Debug)]
struct CachedTable { body: Arc<TableBody>, _charge: Arc<MemoryReservation>, bytes: usize, last: u64 }

impl CacheInner {
    fn evict_oldest(&mut self) -> bool {
        let Some((_, oldest)) = self.order.pop_first() else { return false; };
        if let Some(evicted) = self.entries.remove(&oldest) { self.bytes -= evicted.bytes; }
        true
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

    pub(super) fn table(&self, reference: &PageRef) -> Option<Arc<TableBody>> {
        let mut inner = self.inner.lock();
        inner.tick += 1;
        let tick = inner.tick;
        if let Some(entry) = inner.entries.get_mut(reference) {
            let body = Arc::clone(&entry.body);
            let previous = std::mem::replace(&mut entry.last, tick);
            inner.order.remove(&previous);
            inner.order.insert(tick, *reference);
            return Some(body);
        }
        inner.held.get(reference).and_then(Weak::upgrade)
    }


    pub(super) fn insert_table(&self, reference: PageRef, body: &Arc<TableBody>, bytes: usize) {
        let mut inner = self.inner.lock();
        inner.held.retain(|_, weak| weak.strong_count() > 0);
        inner.held.insert(reference, Arc::downgrade(body));
        if bytes > self.share.limit_bytes() || inner.entries.contains_key(&reference) { return; }
        while inner.bytes + bytes > self.share.limit_bytes() {
            if !inner.evict_oldest() { break; }
        }
        let charge = loop {
            if let Some(charge) = self.share.try_reserve(bytes) { break charge; }
            if !inner.evict_oldest() { return; }
        };
        inner.tick += 1;
        let tick = inner.tick;
        inner.order.insert(tick, reference);
        inner.entries.insert(reference, CachedTable { body: Arc::clone(body), _charge: charge, bytes, last: tick });
        inner.bytes += bytes;
    }
}
