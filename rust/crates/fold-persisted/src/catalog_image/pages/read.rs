#![allow(clippy::disallowed_types, reason = "The page cache is looked up by key. Eviction follows the ordered index beside it, and only dropping a whole turn walks the map.")]

use futures::{StreamExt as _, TryStreamExt as _};
use rtdb_unit_store::{recovery_point::{Reached, Recorded}, unit_store::UnitStore};
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet, HashMap}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_blob::key::ObjectKey;
use {rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, lru::Lru}, rtdb_storage_encoding::object::ObjectRef, rtdb_keys::lineage::ObjectNameKey, rtdb_value::error::Result};

use crate::HeadExtension;

use super::{HeadMemory, LeafPage, PageRef, TableCat, TopPage,
    census_pages::CensusPage, page_age, corrupt, decode, decode_table, decode_top_at, root::InstalledImage, stored_key,
    tables::{TableBody, TableSlot}, walk::{self, Task}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leaf_step {
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    pub(super) const ESTIMATE: usize = 64 << 10;

    /// The largest speculative prefix after the demand read that fits both limits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= available / ESTIMATE,
        out > 0 ==> out < leaves && out < lookahead,
        out + 1 >= leaves || out + 1 >= lookahead || out == available / ESTIMATE,
    ))]
    pub(super) fn extra_leaves(leaves: usize, lookahead: usize, available: usize) -> usize {
        let width = if leaves < lookahead { leaves } else { lookahead };
        let extra = if width == 0 { 0 } else { width - 1 };
        let affordable = available / ESTIMATE;
        if extra < affordable { extra } else { affordable }
    }
}

/// The store pages are read from, with the key of the lineage whose top pages it names.
#[derive(Clone)]
pub(super) struct PageStore {
    pub(super) objects: Arc<UnitStore>,
    pub(super) names: ObjectNameKey,
    pub(super) codec: &'static dyn HeadExtension,
    /// Pays for the root that is opened through this store, `None` where a walk reads a root and keeps no head.
    pub(super) memory: Option<Arc<HeadMemory>>,
}

#[async_trait::async_trait]
impl crate::series_pages::SeriesPageReader for PageStore {
    async fn fetch(&self, page: PageRef) -> Result<Bytes> { PageStore::fetch(self, page).await }
}

impl PageStore {
    pub(super) fn series_reader(&self) -> Arc<dyn crate::series_pages::SeriesPageReader> {
        Arc::new(Self { memory: None, ..self.clone() })
    }

    pub(super) fn cache_key(&self, page: PageRef) -> CacheKey {
        CacheKey::new(page, self.names.name(&page.digest), self.codec)
    }

    pub(super) fn key(&self, page: PageRef) -> Result<ObjectKey> { stored_key(page, &self.names) }

    /// A page by the digest its parent records, which lets the store read it from a zone peer and verify any copy.
    pub(super) async fn fetch(&self, page: PageRef) -> Result<Bytes> {
        Ok(self.objects.read_object(&self.key(page)?, ObjectRead::Expecting(&page.digest)).await?)
    }

    pub(super) async fn read_top(&self, root: PageRef) -> Result<(TopPage, usize)> {
        let bytes = self.fetch(root).await?;
        let top = decode_top_at(&bytes, root)?;
        Ok((top, bytes.len()))
    }

    pub(super) async fn load_table(&self, table: &rtdb_storage_encoding::id::TableRef, slot: &TableSlot, cache: &PageCache) -> Result<Arc<TableBody>> {
        let bytes = self.fetch(slot.page).await?;
        let mut weight = bytes.len();
        let page = decode_table(slot.page, &bytes)?;
        let mut partitions = OrdMap::new();
        let mut leaves = OrdMap::new();
        let (width, ahead) = cache.leaf_window(page.leaves.len());
        // Consume in prefix order even when later reads finish first.
        let mut fetched = futures::stream::iter(page.leaves.into_iter().map(|(prefix, reference)| async move {
            self.fetch(reference).await.map(|raw| (prefix, reference, raw))
        })).buffered(width);
        while let Some((prefix, reference, raw)) = fetched.try_next().await? {
            weight = read_step::add_weight(weight, raw.len());
            let leaf: LeafPage = decode(&raw)?;
            partitions.insert(prefix.clone(), Arc::new(leaf.into_leaf(table)?));
            leaves.insert(prefix, reference);
        }
        drop(ahead);
        let cat = TableCat {
            leaves: super::TableLeaves::from_pages(partitions)?,
            flushed: slot.scalars.flushed, last_erase: slot.scalars.last_erase,
            forgotten: slot.scalars.forgotten,
        };
        let body = Arc::new(TableBody::indexed(cat, leaves, None));
        if body.counts != slot.scalars.counts {
            return Err(corrupt("A table's leaves disagree with the counts on its top page"));
        }
        weight = read_step::indexed_weight(weight, body.objects.len(), size_of::<(rtdb_storage_encoding::object::ObjectName, usize)>());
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
pub fn reachable_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension)
    -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
{
    recorded_pages(root, store, names, cache, codec).map_ok(|page| page.key)
}

/// The same pages, each with the digest that its parent records: a sketch page's is of its stored bytes, and any other's of
/// what it opens to.
pub fn recorded_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension)
    -> impl futures::Stream<Item = Result<Reached>> + Send + 'static
{
    walk_pages(root, store, names, cache, codec, true)
}

/// The catalog pages needed to find a root's files, independently of its sketches.
pub fn reachable_index_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension)
    -> impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static
{
    walk_pages(root, store, names, cache, codec, false).map_ok(|page| page.key)
}

fn walk_pages(root: ObjectRef, store: Arc<UnitStore>, names: ObjectNameKey, cache: Arc<PageCache>, codec: &'static dyn HeadExtension, sketches: bool)
    -> impl futures::Stream<Item = Result<Reached>> + Send + 'static
{
    let store = PageStore { objects: store, names, codec, memory: None };
    let walk = (vec![(Task::Top, PageRef::from(root))], Arc::default());
    futures::stream::try_unfold(walk, move |(mut pending, stored): Walk| {
        let (store, cache) = (store.clone(), Arc::clone(&cache));
        async move {
            let Some((task, page)) = pending.pop() else { return Ok::<_, super::Anomaly>(None); };
            let stored = store.schedule_children(&cache, (task, page), sketches, &mut pending).await?.unwrap_or(stored);
            let recorded = if stored.contains(&page) { Recorded::Stored(page.digest) } else { Recorded::Opened(page.digest) };
            Ok(Some((Reached { key: store.key(page)?, recorded }, (pending, stored))))
        }
    })
}

/// The pages that a walk still has to visit, and those among all pages whose digest is of their stored bytes.
type Walk = (Vec<(Task, PageRef)>, Arc<BTreeSet<PageRef>>);

impl PageStore {
    /// Adds what `page` names to `pending`. Only the top page, which comes first, answers the pages known by their stored bytes.
    async fn schedule_children(
        &self, cache: &PageCache, (task, page): (Task, PageRef), sketches: bool, pending: &mut Vec<(Task, PageRef)>,
    ) -> Result<Option<Arc<BTreeSet<PageRef>>>> {
        match task {
            Task::Top => {
                let checked = self.checked_top(page).await?;
                let mut edges = checked.top.dependencies();
                // Metadata was authenticated during register admission. Emit its full
                // closure without issuing a second fetch or opening any value leaf.
                edges.series = checked.series_catalog.pages().chain(checked.series.pages()).collect();
                *pending = edges.schedule(sketches);
                return Ok(Some(Arc::new(edges.sketches.into_iter().collect())));
            }
            Task::Census(_) => {
                let body: CensusPage = decode(&self.fetch(page).await?)?;
                if !walk::descend(pending, &body.children(page)?, task) {
                    return Err(corrupt("A census branch exceeds the row key width"));
                }
            }
            Task::Table => self.schedule_leaves(cache, page, pending).await?,
            Task::Page => {}
        }
        Ok(None)
    }

    /// Adds the leaves of the table page `page`, which is read only where `cache` does not hold it.
    async fn schedule_leaves(&self, cache: &PageCache, page: PageRef, pending: &mut Vec<(Task, PageRef)>) -> Result<()> {
        if let Some(body) = cache.table(&self.cache_key(page)) {
            pending.extend(body.leaves.values().map(|leaf| (Task::Page, *leaf)));
            return Ok(());
        }
        let table = decode_table(page, &self.fetch(page).await?)?;
        if !walk::descend(pending, &table.leaves, Task::Table) {
            return Err(corrupt("A catalog table cannot schedule its leaves"));
        }
        Ok(())
    }
}

/// An LRU of decoded catalog images and table leaves, bounded in the bytes of the pages they were decoded from.
/// A table whose leaves a caller still holds stays reachable after eviction, until its age ends.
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

pub(super) use super::cache_key::CacheKey;

const HELD_TABLES: usize = 4096;

/// The longest a page stays in a [`PageCache::ageing`] cache after it was read. A page carries row bounds and sketches,
/// so it is a copy of the rows it was made from: no erase waits for it, and this is what removes it.
pub const PAGE_AGE: std::time::Duration = std::time::Duration::from_secs(600);
const _: () = assert!(rtdb_domain::plaintext_hold::fits(PAGE_AGE, rtdb_domain::plaintext_hold::PlaintextPlace::CatalogPage));

#[derive(Debug)]
struct CacheInner {
    bytes: usize,
    tick: u64,
    entries: HashMap<CacheKey, CachedPage>,
    order: BTreeMap<u64, CacheKey>,
    /// How many times [`PageCache::turn_over`] ran.
    turn: u64,
    /// Tables that some reader may still hold, each with the turn in which it was read.
    held: Lru<CacheKey, (u64, Weak<TableBody>)>,
}

#[derive(Debug)]
struct CachedPage { page: DecodedPage, _charge: Arc<MemoryReservation>, bytes: usize, last: u64, turn: u64 }

#[derive(Clone, Debug)]
enum DecodedPage {
    Image(Arc<InstalledImage>),
    Table(Arc<TableBody>),
}

impl Default for CacheInner {
    fn default() -> Self {
        Self { bytes: 0, tick: 0, entries: HashMap::new(), order: BTreeMap::new(), turn: 0, held: Lru::new(HELD_TABLES) }
    }
}

impl CacheInner {
    fn get(&mut self, reference: &CacheKey) -> Option<DecodedPage> {
        if rtdb_buggify::buggify!("cache.catalog.bypass_hit", 120_000) {
            return None;
        }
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
    /// Leaf references omit lengths. Use the same 64 KiB estimate as persisted scan lookahead.
    /// The demanded leaf can still be read when the cache has no room for speculative work.
    fn leaf_window(&self, leaves: usize) -> (usize, Option<Arc<MemoryReservation>>) {
        let extra = leaf_step::extra_leaves(
            leaves, crate::persisted::DEFAULT_PREFETCH_LOOKAHEAD_PAGES, self.reads.available_bytes(),
        );
        for count in (1..=extra).rev() {
            if let Some(charge) = self.reads.try_reserve(count * leaf_step::ESTIMATE) {
                return (count + 1, Some(charge));
            }
        }
        (1, None)
    }

    /// `share` is the cache's scope of the writer's budget; its limit is the cache's size.
    /// Its transient reads are funded from `share` too.
    pub fn new(share: Arc<MemoryBudget>) -> Arc<Self> { Self::funding_reads_from(Arc::clone(&share), share) }

    /// A cache whose transient reads are funded from `reads`, the writer's budget, so that a cache sized at nothing
    /// still folds an event that reads one.
    pub fn funding_reads_from(share: Arc<MemoryBudget>, reads: Arc<MemoryBudget>) -> Arc<Self> {
        Self::fetching_sketches(share, reads, std::num::NonZeroUsize::MIN.saturating_add(DEFAULT_SKETCH_FETCHES - 1))
    }

    /// A cache whose installs fetch up to `sketch_fetches` sketch pages at once.
    pub fn fetching_sketches(share: Arc<MemoryBudget>, reads: Arc<MemoryBudget>, sketch_fetches: std::num::NonZeroUsize) -> Arc<Self> {
        Arc::new(Self { share, reads, sketch_fetches: sketch_fetches.get(), inner: Mutex::default() })
    }
    pub fn retained_bytes(&self) -> usize { self.inner.lock().bytes }

    /// Drops the pages that were already here at the last call, however often they were used since, and forgets those
    /// that a reader still holds. A page comes back only from storage, under a key that is still live. Two calls apart,
    /// no page is older than the time between them.
    pub fn turn_over(&self) {
        let mut inner = self.inner.lock();
        let old: Vec<CacheKey> = inner.entries.iter().filter(|(_, page)| page_age::leaves(page.turn, inner.turn)).map(|(key, _)| *key).collect();
        for key in &old { inner.evict(key); }
        let turn = inner.turn;
        inner.held.retain(|_, (read_in, _)| !page_age::leaves(*read_in, turn));
        inner.turn += 1;
    }

    /// The process drives this future on its own runtime for each long-lived cache.
    /// The weak reference lets the next tick end the work after the cache is gone.
    pub fn ageing(self: &Arc<Self>, monotonic: Arc<dyn bijection_effects::Monotonic>) -> impl Future<Output = ()> + Send + 'static {
        let cache = Arc::downgrade(self);
        async move {
            loop {
                monotonic.sleep(PAGE_AGE / 2).await;
                let Some(cache) = cache.upgrade() else { return };
                cache.turn_over();
            }
        }
    }

    pub(super) fn table(&self, reference: &CacheKey) -> Option<Arc<TableBody>> {
        let mut inner = self.inner.lock();
        if let Some(DecodedPage::Table(body)) = inner.get(reference) {
            return Some(body);
        }
        let body = inner.held.get_mut(reference).and_then(|(_, held)| held.upgrade());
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
        let turn = inner.turn;
        inner.held.insert(reference, (turn, Arc::downgrade(body)), 1);
        self.insert(&mut inner, reference, DecodedPage::Table(Arc::clone(body)), bytes);
    }

    fn insert(&self, inner: &mut CacheInner, reference: CacheKey, page: DecodedPage, bytes: usize) {
        let (bytes, limit) = (read_step::page_charge(bytes), self.share.limit_bytes());
        if !read_step::is_taken(bytes, limit, inner.entries.contains_key(&reference)) { return; }
        while read_step::must_evict(inner.bytes, bytes, limit) {
            if !inner.evict_oldest() { break; }
        }
        let charge = loop {
            if let Some(charge) = self.share.try_reserve(bytes) { break charge; }
            if !inner.evict_oldest() { return; }
        };
        inner.tick += 1;
        let (tick, turn) = (inner.tick, inner.turn);
        inner.order.insert(tick, reference);
        inner.entries.insert(reference, CachedPage { page, _charge: charge, bytes, last: tick, turn });
        inner.bytes += bytes;
    }
}

#[test]
fn leaf_lookahead_shares_transient_memory_and_always_allows_the_demand_read() {
    let reads = MemoryBudget::new(128 << 10);
    let cache = PageCache::funding_reads_from(MemoryBudget::new(0), Arc::clone(&reads));
    assert_eq!(cache.leaf_window(1).0, 1);
    let (width, charge) = cache.leaf_window(12);
    assert_eq!((width, reads.used_bytes()), (3, 128 << 10));
    assert_eq!(cache.leaf_window(12).0, 1);
    drop(charge);
    assert_eq!(reads.used_bytes(), 0);
    assert_eq!(cache.leaf_window(2).0, 2);
}
