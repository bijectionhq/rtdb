//! Process-local S3-FIFO ciphertext cache. Only the RAM index supplies trusted checksums.
//! A racing overwrite can cost a hit but can never authenticate different bytes.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File, io, ops::Range, path::Path,
    sync::{Arc, atomic::{AtomicU8, AtomicU64, Ordering::Relaxed}, mpsc},
};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{key::ObjectKey, sha256};
use sha2::{Digest, Sha256};

use crate::nvme_cache_step::{hit, placement, pressure, promote, second_chance, small_budget};

// Keep tiny header reads from growing the RAM index in proportion to device size.
const MAX_ENTRIES: usize = 262_144;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision {
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    const MAX_FILL_BYTES: usize = 4 << 20;
    const MAX_SLICE_SOURCE: usize = 256 << 10;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (0 < len && len <= MAX_FILL_BYTES && len as int <= capacity as int
            && match range {
                None => true,
                Some((start, end)) => start as int + len as int == end as int,
            }),
    ))]
    pub(super) fn accepts_fill(len: usize, capacity: u64, range: Option<(u64, u64)>) -> bool {
        if len == 0 || len > MAX_FILL_BYTES || len as u64 > capacity { return false; }
        match range {
            None => true,
            Some((start, end)) => start <= end && end - start == len as u64,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (queued == current && !duplicate),
    ))]
    pub(super) fn needs_write(queued: u64, current: u64, duplicate: bool) -> bool {
        queued == current && !duplicate
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (!failed && queued == current),
    ))]
    pub(super) fn publish(failed: bool, queued: u64, current: u64) -> bool {
        !failed && queued == current
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (end as int <= len as int && len <= MAX_SLICE_SOURCE),
    ))]
    pub(super) fn can_slice(end: u64, len: usize) -> bool {
        end <= len as u64 && len <= MAX_SLICE_SOURCE
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (actual == expected && digest_matches == Some(true)),
    ))]
    pub(super) fn valid_read(actual: usize, expected: usize, digest_matches: Option<bool>) -> bool {
        actual == expected && matches!(digest_matches, Some(true))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if whole { requested } else { None }),
    ))]
    pub(super) fn slice_range(whole: bool, requested: Option<(u64, u64)>) -> Option<(u64, u64)> {
        if whole { requested } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> start as int + len as int > usize::MAX as int,
            out matches Some(end) ==> end as int == start as int + len as int,
    ))]
    pub(super) fn extent_end(start: usize, len: usize) -> Option<usize> {
        start.checked_add(len)
    }
}

const QUEUE_DEPTH: usize = 16;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Address {
    scope: ObjectKey,
    object: ObjectKey,
    range: Option<(u64, u64)>,
}

/// A slot is meaningful only for this scoped sealed object, physical range and SHA-256.
/// Only the unit store can construct a block or submit a fill.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Block {
    address: Address,
    digest: [u8; 32],
    offset: u64,
    length: usize,
}

impl Block {
    pub fn offset(&self) -> u64 { self.offset }
    pub fn length(&self) -> usize { self.length }
    pub fn digest(&self) -> &[u8; 32] { &self.digest }
    pub fn scope(&self) -> &ObjectKey { &self.address.scope }
    pub fn object(&self) -> &ObjectKey { &self.address.object }
    pub fn range(&self) -> Option<(u64, u64)> { self.address.range }
}

/// Media below the trusted index. Writes run serially on the populate worker or
/// inline on a deterministic in-memory machine. A short read counts as corruption.
#[async_trait]
pub trait NvmeCachePort: Send + Sync {
    async fn read(&self, block: &Block) -> io::Result<Bytes>;
    fn write(&self, block: &Block, ciphertext: &Bytes) -> io::Result<()>;
}

#[derive(Default)]
pub struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    mismatches: AtomicU64,
    errors: AtomicU64,
    dropped: AtomicU64,
}

impl Counters {
    pub fn hits(&self) -> u64 { self.hits.load(Relaxed) }
    pub fn misses(&self) -> u64 { self.misses.load(Relaxed) }
    pub fn checksum_mismatches(&self) -> u64 { self.mismatches.load(Relaxed) }
    pub fn errors(&self) -> u64 { self.errors.load(Relaxed) }
    pub fn dropped(&self) -> u64 { self.dropped.load(Relaxed) }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CacheHint {
    #[default]
    Normal,
    /// Serve resident hits but submit no fills.
    Bypass,
}

struct Resident {
    block: Block,
    identity: [u8; 32],
    frequency: AtomicU8,
}

impl Resident {
    fn serve(&self, bytes: Bytes, requested: Option<(u64, u64)>) -> Option<Bytes> {
        let _ = self.frequency.fetch_update(Relaxed, Relaxed, |freq| Some(hit(freq)));
        if let Some((start, end)) = decision::slice_range(self.block.address.range.is_none(), requested) {
            return Some(Bytes::copy_from_slice(bytes.get(start as usize..end as usize)?));
        }
        Some(bytes)
    }
}

impl Address {
    // Ghost remembers a scoped page identity, even when two pages have equal bytes.
    fn identity(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        for key in [&self.scope, &self.object] {
            let bytes = key.as_str().as_bytes();
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        if let Some((start, end)) = self.range {
            hash.update(start.to_le_bytes());
            hash.update(end.to_le_bytes());
        }
        hash.finalize().into()
    }
}

// Both indexes support removal on forget or failed reads without FIFO tombstones.
struct Fifo<K, V> {
    next: u128,
    order: BTreeMap<u128, K>,
    items: BTreeMap<K, (u128, V)>,
}

impl<K, V> Default for Fifo<K, V> {
    fn default() -> Self {
        Self { next: 0, order: BTreeMap::new(), items: BTreeMap::new() }
    }
}

impl<K: Ord + Clone, V> Fifo<K, V> {
    fn push(&mut self, key: K, value: V) {
        self.next += 1;
        self.order.insert(self.next, key.clone());
        if let Some((old, _)) = self.items.insert(key, (self.next, value)) {
            self.order.remove(&old);
        }
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let (ticket, value) = self.items.remove(key)?;
        self.order.remove(&ticket);
        Some(value)
    }

    fn pop(&mut self) -> Option<V> {
        let (_, key) = self.order.pop_first()?;
        self.items.remove(&key).map(|(_, value)| value)
    }
}

#[derive(Default)]
struct Queue {
    fifo: Fifo<Address, Arc<Resident>>,
    bytes: u64,
}

impl Queue {
    fn push(&mut self, entry: Arc<Resident>) {
        self.bytes += entry.block.length as u64;
        self.fifo.push(entry.block.address.clone(), entry);
    }

    fn take(&mut self, key: Option<&Address>) -> Option<Arc<Resident>> {
        let entry = match key {
            Some(key) => self.fifo.remove(key)?,
            None => self.fifo.pop()?,
        };
        self.bytes -= entry.block.length as u64;
        Some(entry)
    }

    fn full(&self, len: u64, budget: u64, limit: usize) -> bool {
        pressure(self.bytes, len, budget, self.fifo.items.len(), limit)
    }
}

// Best fit keeps promotions and second chances entirely in RAM.
#[derive(Default)]
struct Free {
    ends: BTreeMap<u64, u64>,
    sizes: BTreeSet<(u64, u64)>,
}

impl Free {
    fn remove(&mut self, start: u64, end: u64) {
        self.ends.remove(&start);
        self.sizes.remove(&(end - start, start));
    }

    fn release(&mut self, mut start: u64, mut end: u64) {
        if start == end { return; }
        if let Some((&left, &right)) = self.ends.range(..start).next_back() && right == start {
            self.remove(left, right);
            start = left;
        }
        if let Some(&right) = self.ends.get(&end) {
            self.remove(end, right);
            end = right;
        }
        self.ends.insert(start, end);
        self.sizes.insert((end - start, start));
    }

    fn reserve(&mut self, len: u64) -> Option<u64> {
        let &(_, start) = self.sizes.range((len, 0)..).next()?;
        let end = *self.ends.get(&start)?;
        let next = placement(start, end, len)?;
        self.remove(start, end);
        self.release(next, end);
        Some(start)
    }
}

const SMALL_ENTRIES: usize = MAX_ENTRIES / 10;
const MAIN_ENTRIES: usize = MAX_ENTRIES - SMALL_ENTRIES;

#[derive(Default)]
struct Index {
    small: Queue,
    main: Queue,
    ghost: Fifo<[u8; 32], ()>,
    free: Free,
    generation: u64,
}

impl Index {
    fn candidate(&self, address: &Address) -> Option<Arc<Resident>> {
        self.get(address).or_else(|| {
            let (_, end) = address.range?;
            let whole = self.get(&Address { range: None, ..address.clone() })?;
            decision::can_slice(end, whole.block.length).then_some(whole)
        }).cloned()
    }

    fn remove_if_current(&mut self, entry: &Arc<Resident>) {
        let address = &entry.block.address;
        if self.get(address).is_some_and(|current| Arc::ptr_eq(current, entry)) {
            self.remove(address);
        }
    }

    fn get(&self, key: &Address) -> Option<&Arc<Resident>> {
        self.small.fifo.items.get(key).or_else(|| self.main.fifo.items.get(key)).map(|(_, entry)| entry)
    }

    fn release(&mut self, block: &Block) {
        self.free.release(block.offset, block.offset + block.length as u64);
    }

    fn remove(&mut self, key: &Address) {
        if let Some(entry) = self.small.take(Some(key)).or_else(|| self.main.take(Some(key))) {
            self.release(&entry.block);
        }
    }

    fn evict_main(&mut self) -> Option<()> {
        loop {
            let entry = self.main.take(None)?;
            if entry.frequency.fetch_update(Relaxed, Relaxed, second_chance).is_ok() {
                self.main.push(entry);
            } else {
                self.release(&entry.block);
                return Some(());
            }
        }
    }

    fn make_room(&mut self, len: u64, budget: u64) -> Option<()> {
        while self.main.full(len, budget, MAIN_ENTRIES) {
            self.evict_main()?;
        }
        Some(())
    }

    fn reserve(&mut self, len: u64, capacity: u64, from_ghost: bool) -> Option<u64> {
        let small = small_budget(capacity);
        let main = capacity - small;
        if from_ghost {
            self.make_room(len, main)?;
            loop {
                if let Some(offset) = self.free.reserve(len) { return Some(offset); }
                self.evict_main()?;
            }
        }
        loop {
            if !self.small.full(len, small, SMALL_ENTRIES)
                && let Some(offset) = self.free.reserve(len)
            {
                return Some(offset);
            }
            // Fragmentation can cost a cold admission, never an unrelated Main page.
            let entry = self.small.take(None)?;
            if promote(entry.frequency.swap(0, Relaxed)) {
                self.make_room(entry.block.length as u64, main)?;
                self.main.push(entry);
            } else {
                self.release(&entry.block);
                self.ghost.push(entry.identity, ());
                if self.ghost.items.len() > MAIN_ENTRIES { self.ghost.pop(); }
            }
        }
    }
}

struct Ring {
    capacity: u64,
    port: Arc<dyn NvmeCachePort>,
    index: Mutex<Index>,
    counters: Counters,
}

struct Fill {
    address: Address,
    generation: u64,
    ciphertext: Bytes,
}

impl Ring {
    // Exactly one writer. Retire overlapping slots before the first byte can change.
    fn populate(&self, fill: Fill) {
        let Fill { address, generation, ciphertext } = fill;
        let length = ciphertext.len();
        let digest = sha256(&ciphertext);
        let identity = address.identity();
        let mut index = self.index.lock();
        let duplicate = index.get(&address).is_some_and(|old| old.block.digest == digest);
        if !decision::needs_write(generation, index.generation, duplicate) { return; }
        index.remove(&address);
        let from_ghost = index.ghost.items.contains_key(&identity);
        let Some(offset) = index.reserve(length as u64, self.capacity, from_ghost) else {
            self.counters.dropped.fetch_add(1, Relaxed);
            return;
        };
        let block = Block { address, digest, offset, length };
        drop(index);
        let failed = self.port.write(&block, &ciphertext).is_err();
        let mut index = self.index.lock();
        if failed { self.counters.errors.fetch_add(1, Relaxed); }
        if !decision::publish(failed, generation, index.generation) {
            index.release(&block);
            return;
        }
        let entry = Arc::new(Resident { block, identity, frequency: AtomicU8::new(0) });
        if from_ghost {
            index.ghost.remove(&identity);
            index.main.push(entry);
        } else {
            index.small.push(entry);
        }
    }
}

enum Writer {
    Background(mpsc::SyncSender<Fill>),
    Deterministic(Mutex<()>),
}

pub struct NvmeCache {
    ring: Arc<Ring>,
    writer: Writer,
}

impl NvmeCache {
    fn ring(capacity: u64, port: Arc<dyn NvmeCachePort>) -> Arc<Ring> {
        let mut index = Index::default();
        index.free.release(0, capacity);
        Arc::new(Ring { capacity, port, index: Mutex::new(index), counters: Counters::default() })
    }

    /// The simulator controls all progress, including the completion of a write.
    pub fn simulated(capacity: u64, port: Arc<dyn NvmeCachePort>) -> Arc<Self> {
        Arc::new(Self { ring: Self::ring(capacity, port), writer: Writer::Deterministic(Mutex::new(())) })
    }

    /// An anonymous file cannot be reopened under a different domain or after a restart.
    #[cfg(unix)]
    pub fn open(directory: &Path, capacity: u64) -> io::Result<Arc<Self>> {
        use std::os::unix::fs::OpenOptionsExt;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        std::fs::create_dir_all(directory)?;
        let path = directory.join(format!(".rtdb-nvme-{}-{}", std::process::id(), NEXT.fetch_add(1, Relaxed)));
        let file = File::options().create_new(true).read(true).write(true).mode(0o600).open(&path)?;
        std::fs::remove_file(path)?;
        file.set_len(capacity)?;
        let ring = Self::ring(capacity, Arc::new(Local(Arc::new(file))));
        let worker = ring.clone();
        let (sender, receiver) = mpsc::sync_channel(QUEUE_DEPTH);
        std::thread::Builder::new().name("rtdb-nvme".into()).spawn(move || {
            for fill in receiver { worker.populate(fill); }
        })?;
        Ok(Arc::new(Self { ring, writer: Writer::Background(sender) }))
    }

    #[cfg(not(unix))]
    pub fn open(_: &Path, _: u64) -> io::Result<Arc<Self>> { Err(io::ErrorKind::Unsupported.into()) }

    pub fn counters(&self) -> &Counters { &self.ring.counters }

    async fn lookup(&self, address: Address) -> Option<Bytes> {
        let entry = self.ring.index.lock().candidate(&address)?;
        let block = &entry.block;
        match self.ring.port.read(block).await {
            Ok(bytes) if decision::valid_read(
                bytes.len(), block.length, (bytes.len() == block.length).then(|| sha256(&bytes) == block.digest),
            ) => {
                return entry.serve(bytes, address.range);
            }
            Ok(_) => { self.counters().mismatches.fetch_add(1, Relaxed); }
            Err(_) => { self.counters().errors.fetch_add(1, Relaxed); }
        }
        self.ring.index.lock().remove_if_current(&entry);
        None
    }
}

#[derive(Clone)]
pub(crate) struct Scoped {
    pub(crate) cache: Arc<NvmeCache>,
    pub(crate) scope: ObjectKey,
}

impl Scoped {
    fn address(&self, object: &ObjectKey, range: Option<Range<u64>>) -> Address {
        Address { scope: self.scope.clone(), object: object.clone(), range: range.map(|r| (r.start, r.end)) }
    }

    pub(crate) async fn get(&self, object: &ObjectKey, range: Option<Range<u64>>) -> Option<Bytes> {
        let bytes = self.cache.lookup(self.address(object, range)).await;
        let counters = self.cache.counters();
        let count = if bytes.is_some() { &counters.hits } else { &counters.misses };
        count.fetch_add(1, Relaxed);
        bytes
    }

    pub(crate) fn keep(&self, object: &ObjectKey, range: Option<Range<u64>>, ciphertext: &Bytes, hint: CacheHint) {
        if hint == CacheHint::Bypass { return; }
        // Bound both the number and size of outstanding writes.
        let address = self.address(object, range);
        if !decision::accepts_fill(ciphertext.len(), self.cache.ring.capacity, address.range) { return; }
        let fill = Fill {
            address, ciphertext: ciphertext.clone(),
            generation: self.cache.ring.index.lock().generation,
        };
        match &self.cache.writer {
            Writer::Background(sender) => if sender.try_send(fill).is_err() {
                self.cache.counters().dropped.fetch_add(1, Relaxed);
            },
            Writer::Deterministic(lock) => {
                let _guard = lock.lock();
                self.cache.ring.populate(fill);
            }
        }
    }

    pub(crate) fn forget(&self, object: &ObjectKey) {
        let mut index = self.cache.ring.index.lock();
        index.generation = index.generation.wrapping_add(1);
        let first = self.address(object, None);
        let keys: Vec<_> = index.small.fifo.items.range(first.clone()..)
            .take_while(|(key, _)| key.scope == self.scope && &key.object == object)
            .chain(index.main.fifo.items.range(first..)
                .take_while(|(key, _)| key.scope == self.scope && &key.object == object))
            .map(|(key, _)| key.clone()).collect();
        for key in keys { index.remove(&key); }
    }
}

#[cfg(unix)]
struct Local(Arc<File>);

#[cfg(unix)]
#[async_trait]
impl NvmeCachePort for Local {
    async fn read(&self, block: &Block) -> io::Result<Bytes> {
        use std::os::unix::fs::FileExt;
        let (file, length, offset) = (self.0.clone(), block.length, block.offset);
        let runtime = tokio::runtime::Handle::try_current().map_err(io::Error::other)?;
        runtime.spawn_blocking(move || {
            let mut bytes = vec![0; length];
            file.read_exact_at(&mut bytes, offset)?;
            Ok(Bytes::from(bytes))
        }).await.map_err(io::Error::other)?
    }

    fn write(&self, block: &Block, ciphertext: &Bytes) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.0.write_all_at(ciphertext, block.offset)
    }
}

/// Deterministic cache-only faults leave the authoritative provider operational.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NvmeFault {
    #[default]
    Healthy,
    Torn,
    Corrupt,
    ReadError,
    NoSpace,
}

#[derive(Default)]
pub struct MemoryDisk {
    bytes: Mutex<Vec<u8>>,
    fault: Mutex<NvmeFault>,
}

impl MemoryDisk {
    pub fn inject(&self, fault: NvmeFault) { *self.fault.lock() = fault; }

    pub fn holds(&self, needle: &[u8]) -> bool {
        !needle.is_empty() && self.bytes.lock().windows(needle.len()).any(|window| window == needle)
    }

    fn extent(block: &Block) -> io::Result<Range<usize>> {
        let start = usize::try_from(block.offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        Ok(start..decision::extent_end(start, block.length).ok_or(io::ErrorKind::InvalidInput)?)
    }
}

#[async_trait]
impl NvmeCachePort for MemoryDisk {
    async fn read(&self, block: &Block) -> io::Result<Bytes> {
        let mut bytes = self.bytes.lock().get(Self::extent(block)?).ok_or(io::ErrorKind::UnexpectedEof)?.to_vec();
        match *self.fault.lock() {
            NvmeFault::Healthy | NvmeFault::NoSpace => {}
            NvmeFault::ReadError => return Err(io::ErrorKind::Other.into()),
            NvmeFault::Torn => { bytes.pop(); }
            NvmeFault::Corrupt => if let Some(first) = bytes.first_mut() { *first ^= 1; },
        }
        Ok(bytes.into())
    }

    fn write(&self, block: &Block, ciphertext: &Bytes) -> io::Result<()> {
        if *self.fault.lock() == NvmeFault::NoSpace { return Err(io::ErrorKind::StorageFull.into()); }
        let extent = Self::extent(block)?;
        let mut bytes = self.bytes.lock();
        if bytes.len() < extent.end { bytes.resize(extent.end, 0); }
        bytes.get_mut(extent).ok_or(io::ErrorKind::InvalidInput)?.copy_from_slice(ciphertext);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(cache: Arc<NvmeCache>, name: &str) -> Scoped {
        Scoped { cache, scope: ObjectKey::new(name.to_owned()).unwrap() }
    }

    #[tokio::test]
    async fn placements_reuse_freed_extents_and_keep_scopes_distinct() {
        let cache = NvmeCache::simulated(100, Arc::new(MemoryDisk::default()));
        let first = scope(cache.clone(), "domain/a");
        let second = scope(cache.clone(), "domain/b");
        let key = ObjectKey::new("catalog/page").unwrap();
        let a = Bytes::from_static(b"aaaa");
        let b = Bytes::from_static(b"bbbbb");
        first.keep(&key, None, &a, CacheHint::Normal);
        assert!(second.get(&key, None).await.is_none());
        second.keep(&key, None, &b, CacheHint::Normal);
        assert_eq!(first.get(&key, None).await, Some(a));
        first.forget(&key);
        assert!(first.get(&key, None).await.is_none());
        assert_eq!(second.get(&key, None).await, Some(b));
        second.forget(&key);
        first.keep(&key, None, &Bytes::from(vec![1; 101]), CacheHint::Normal);
        assert!(first.get(&key, None).await.is_none());
        first.keep(&key, None, &Bytes::from(vec![2; 100]), CacheHint::Normal);
        assert_eq!(first.get(&key, Some(2..5)).await.unwrap().as_ref(), &[2; 3]);
    }

    #[tokio::test]
    async fn main_saturates_and_spends_one_hit_per_rotation() {
        let scoped = scope(NvmeCache::simulated(10, Arc::new(MemoryDisk::default())), "domain/a");
        let key = ObjectKey::new("catalog/hot").unwrap();
        let body = Bytes::from_static(b"x");
        scoped.keep(&key, None, &body, CacheHint::Normal);
        assert!(scoped.get(&key, None).await.is_some());
        for index in 0..9 {
            let other = ObjectKey::new(format!("catalog/{index}")).unwrap();
            scoped.keep(&other, None, &body, CacheHint::Normal);
            assert!(scoped.get(&other, None).await.is_some());
        }
        let address = scoped.address(&key, None);
        let entry = scoped.cache.ring.index.lock().get(&address).unwrap().clone();
        assert_eq!(entry.frequency.load(Relaxed), 0);
        for _ in 0..5 { assert!(scoped.get(&key, None).await.is_some()); }
        assert_eq!(entry.frequency.load(Relaxed), 3);
        scoped.keep(&ObjectKey::new("catalog/next").unwrap(), None, &body, CacheHint::Normal);
        assert_eq!(entry.frequency.load(Relaxed), 2);
        assert!(scoped.get(&ObjectKey::new("catalog/0").unwrap(), None).await.is_none());
        assert_eq!(scoped.get(&key, None).await, Some(body));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn filesystem_worker_populates_an_anonymous_ring() {
        let directory = tempfile::tempdir().unwrap();
        let cache = scope(NvmeCache::open(directory.path(), 4096).unwrap(), "domain/a");
        let key = ObjectKey::new("catalog/page").unwrap();
        let bytes = Bytes::from_static(b"sealed");
        cache.keep(&key, None, &bytes, CacheHint::Normal);
        let hit = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(hit) = cache.get(&key, None).await { break hit; }
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        assert_eq!(hit, bytes);
        assert_eq!(directory.path().read_dir().unwrap().count(), 0);
    }
}
