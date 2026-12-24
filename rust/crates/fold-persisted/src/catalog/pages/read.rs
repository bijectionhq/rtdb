#![allow(clippy::disallowed_types, reason = "The page cache is looked up by key. Eviction follows the ordered index beside it, and only dropping a whole turn walks the map.")]

use futures::TryStreamExt as _;
use rtdb_unit_store::{recovery_point::{Reached, Recorded}, unit_store::UnitStore};
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet, HashMap}, sync::{Arc, Weak}};

use bytes::Bytes;
use imbl::OrdMap;
use parking_lot::Mutex;
use rtdb_blob::key::ObjectKey;
use {rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, lru::Lru}, rtdb_value::object::ObjectRef, rtdb_keys::lineage::ObjectNameKey, rtdb_value::error::Result};

use crate::HeadExtension;

use super::{HeadMemory, LeafPage, PageRef, TableCat, TopPage,
    census_pages::CensusPage, corrupt, decode, decode_table, decode_top_at, masks::MaskPage, root::InstalledImage, stored_key,
    tables::{TableBody, TableSlot}, walk::{self, Task}};

/// The store pages are read from, with the key of the lineage whose top pages it names.
#[derive(Clone)]
pub(super) struct PageStore {
    pub(super) objects: Arc<UnitStore>,
    pub(super) names: ObjectNameKey,
    pub(super) codec: &'static dyn HeadExtension,
    /// Pays for the root that is opened through this store, `None` where a walk reads a root and keeps no head.
    pub(super) memory: Option<Arc<HeadMemory>>,
}

impl PageStore {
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

    pub(super) async fn load_table(&self, table: &rtdb_value::id::TableRef, slot: &TableSlot, cache: &PageCache) -> Result<Arc<TableBody>> {
        let bytes = self.fetch(slot.page).await?;
        let mut weight = bytes.len();
        let page = decode_table(slot.page, &bytes)?;
        page.require_masks(&slot.masks)?;
        let mut partitions = OrdMap::new();
        let mut leaves = OrdMap::new();
        for (prefix, reference) in page.leaves {
            let raw = self.fetch(reference).await?;
            weight = weight.saturating_add(raw.len());
            let leaf: LeafPage = decode(&raw)?;
            partitions.insert(prefix.clone(), Arc::new(leaf.into_leaf(table)?));
            leaves.insert(prefix, reference);
        }
        let mut masks = OrdMap::new();
        for (prefix, reference) in slot.masks.iter() {
            let reference = PageRef::from(*reference);
            let raw = self.fetch(reference).await?;
            weight = weight.saturating_add(raw.len());
            let mask: MaskPage = decode(&raw)?;
            let leaf = partitions.get_mut(prefix).ok_or_else(|| corrupt("A table page names a mask page of no leaf"))?;
            mask.restore(Arc::make_mut(leaf))?;
            masks.insert(prefix.clone(), reference);
        }
        let cat = TableCat {
            leaves: super::TableLeaves::from_pages(partitions)?,
            flushed: slot.scalars.flushed, last_erase: slot.scalars.last_erase,
            floor: slot.scalars.floor, retired: slot.scalars.retired,
        };
        let body = Arc::new(TableBody::indexed(cat, leaves, masks, None));
        if body.counts != slot.scalars.counts {
            return Err(corrupt("A table's leaves disagree with the counts on its top page"));
        }
        weight = weight.saturating_add(body.objects.len().saturating_mul(size_of::<(rtdb_value::object::ObjectName, usize)>()));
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
    futures::stream::try_unfold(walk, move |(mut pending, mut stored): (Vec<(Task, PageRef)>, Arc<BTreeSet<PageRef>>)| {
        let (store, cache) = (store.clone(), Arc::clone(&cache));
        async move {
            let Some((task, page)) = pending.pop() else { return Ok::<_, super::Anomaly>(None); };
            match task {
                Task::Top => {
                    let edges = store.checked_top(page).await?.top.dependencies();
                    pending = edges.schedule(sketches);
                    stored = Arc::new(edges.sketches.into_iter().collect());
                }
                Task::Census(_) => {
                    let body: CensusPage = decode(&store.fetch(page).await?)?;
                    if !walk::descend(&mut pending, &body.children(page)?, task) {
                        return Err(corrupt("A census branch exceeds the row key width"));
                    }
                }
                Task::Table => match cache.table(&store.cache_key(page)) {
                    Some(body) if body.masks.is_empty() => {
                        pending.extend(body.leaves.values().map(|leaf| (Task::Page, *leaf)));
                    }
                    _ => {
                        let table = decode_table(page, &store.fetch(page).await?)?;
                        if !walk::descend(&mut pending, &table.leaves, task) {
                            return Err(corrupt("A catalog table cannot schedule its leaves"));
                        }
                    }
                },
                Task::Page => {}
            }
            let recorded = if stored.contains(&page) { Recorded::Stored(page.digest) } else { Recorded::Opened(page.digest) };
            Ok(Some((Reached { key: store.key(page)?, recorded }, (pending, stored))))
        }
    })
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
    codec: std::any::TypeId,
}

impl CacheKey {
    pub(super) fn new(page: PageRef, lineage: [u8; 32], codec: &'static dyn HeadExtension) -> Self {
        Self { page, lineage, codec: codec.type_id() }
    }
}

const HELD_TABLES: usize = 4096;

/// The longest a page stays in a [`PageCache::ageing`] cache after it was read. A page carries row bounds and sketches,
/// so it is a copy of the rows it was made from: no erase waits for it, and this is what removes it.
pub const PAGE_AGE: std::time::Duration = std::time::Duration::from_secs(600);
const _: () = assert!(rtdb_effects::plaintext_hold::fits(PAGE_AGE, rtdb_effects::plaintext_hold::PlaintextPlace::CatalogPage));

#[derive(Debug)]
struct CacheInner {
    bytes: usize,
    tick: u64,
    entries: HashMap<CacheKey, CachedPage>,
    order: BTreeMap<u64, CacheKey>,
    /// How many times [`PageCache::turn_over`] ran.
    turn: u64,
    held: Lru<CacheKey, Weak<TableBody>>,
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
        if rtdb_effects::buggify!("cache.catalog.bypass_hit", 120_000) {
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

    /// Drops the pages that were already here at the last call, however often they were used since. A page comes back
    /// only from storage, under a key that is still live. Two calls apart, no page is older than the time between them.
    pub fn turn_over(&self) {
        let mut inner = self.inner.lock();
        let old: Vec<CacheKey> = inner.entries.iter().filter(|(_, page)| page.turn < inner.turn).map(|(key, _)| *key).collect();
        for key in &old { inner.evict(key); }
        inner.turn += 1;
    }

    /// Keeps every page out of this cache once it is [`PAGE_AGE`] old, used or not, until the cache is dropped. Every
    /// cache a process keeps past one operation is made with this. It has to be called on the process's own runtime:
    /// a runtime that ends takes the task with it.
    pub fn ageing(self: Arc<Self>, monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>) -> Arc<Self> {
        let cache = Arc::downgrade(&self);
        tokio::spawn(async move {
            loop {
                monotonic.sleep(PAGE_AGE / 2).await;
                let Some(cache) = cache.upgrade() else { return };
                cache.turn_over();
            }
        });
        self
    }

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
        let (tick, turn) = (inner.tick, inner.turn);
        inner.order.insert(tick, reference);
        inner.entries.insert(reference, CachedPage { page, _charge: charge, bytes, last: tick, turn });
        inner.bytes += bytes;
    }
}
