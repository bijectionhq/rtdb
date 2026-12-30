//! Process-local ciphertext ring. Only the RAM index supplies trusted checksums.
//! A racing overwrite can cost a hit but can never authenticate different bytes.
use std::{
    collections::{BTreeMap, VecDeque},
    fs::File, io, ops::Range, path::Path,
    sync::{Arc, atomic::{AtomicU64, Ordering::Relaxed}, mpsc},
};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{key::ObjectKey, sha256};

use crate::nvme_cache_step::{evict, placement};

// Keep tiny header reads from growing the RAM index in proportion to device size.
const MAX_ENTRIES: usize = 262_144;
const MAX_FILL_BYTES: usize = 4 << 20;
const MAX_SLICE_SOURCE: usize = 256 << 10;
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

#[derive(Default)]
struct Index {
    cursor: u64,
    entries: BTreeMap<Address, Block>,
    fifo: VecDeque<Block>,
    generation: u64,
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
        let mut index = self.index.lock();
        if generation != index.generation { return; }
        if index.entries.get(&address).is_some_and(|old| old.digest == digest) { return; }
        let cursor = index.cursor;
        let Some(offset) = placement(cursor, length as u64, self.capacity) else { return };
        let end = offset + length as u64;
        // The FIFO starts in the previous lap (at or beyond cursor), then
        // continues from zero. A wrap first clears the previous lap's tail.
        while let Some(old) = index.fifo.front() {
            if index.fifo.len() < MAX_ENTRIES && !evict(old.offset, offset, end, cursor) { break; }
            if let Some(old) = index.fifo.pop_front()
                && index.entries.get(&old.address) == Some(&old)
            {
                index.entries.remove(&old.address);
            }
        }
        index.cursor = end;
        let block = Block { address, digest, offset, length };
        drop(index);
        if self.port.write(&block, &ciphertext).is_err() {
            self.counters.errors.fetch_add(1, Relaxed);
            return;
        }
        let mut index = self.index.lock();
        if generation == index.generation {
            index.entries.insert(block.address.clone(), block.clone());
            index.fifo.push_back(block);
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
        Arc::new(Ring { capacity, port, index: Mutex::default(), counters: Counters::default() })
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
        let block = {
            let index = self.ring.index.lock();
            index.entries.get(&address).or_else(|| {
                let (_, end) = address.range?;
                let whole = index.entries.get(&Address { range: None, ..address.clone() })?;
                (end <= whole.length as u64 && whole.length <= MAX_SLICE_SOURCE).then_some(whole)
            }).cloned()
        }?;
        match self.ring.port.read(&block).await {
            Ok(bytes) if bytes.len() == block.length && sha256(&bytes) == block.digest => {
                if block.address.range.is_none() && let Some((start, end)) = address.range {
                    return Some(Bytes::copy_from_slice(bytes.get(start as usize..end as usize)?));
                }
                return Some(bytes);
            }
            Ok(_) => { self.counters().mismatches.fetch_add(1, Relaxed); }
            Err(_) => { self.counters().errors.fetch_add(1, Relaxed); }
        }
        let mut index = self.ring.index.lock();
        if index.entries.get(&block.address) == Some(&block) { index.entries.remove(&block.address); }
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

    pub(crate) fn keep(&self, object: &ObjectKey, range: Option<Range<u64>>, ciphertext: &Bytes) {
        // Bound both the number and size of outstanding writes.
        if ciphertext.is_empty() || ciphertext.len() > MAX_FILL_BYTES || ciphertext.len() as u64 > self.cache.ring.capacity { return; }
        if range.as_ref().is_some_and(|r| r.end.checked_sub(r.start) != Some(ciphertext.len() as u64)) { return; }
        let fill = Fill {
            address: self.address(object, range), ciphertext: ciphertext.clone(),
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
        let keys: Vec<_> = index.entries.range(first..)
            .take_while(|(key, _)| key.scope == self.scope && &key.object == object)
            .map(|(key, _)| key.clone()).collect();
        for key in keys { index.entries.remove(&key); }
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
        Ok(start..start.checked_add(block.length).ok_or(io::ErrorKind::InvalidInput)?)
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
    async fn fifo_wrap_retires_only_overlapping_blocks_and_keeps_scopes_distinct() {
        let cache = NvmeCache::simulated(10, Arc::new(MemoryDisk::default()));
        let first = scope(cache.clone(), "domain/a");
        let second = scope(cache.clone(), "domain/b");
        let key = ObjectKey::new("catalog/page").unwrap();
        let other = ObjectKey::new("catalog/second").unwrap();
        let a = Bytes::from_static(b"aaaa");
        let b = Bytes::from_static(b"bbbbb");
        assert!(first.get(&key, None).await.is_none());
        first.keep(&key, None, &a);
        assert!(second.get(&key, None).await.is_none());
        second.keep(&key, None, &b);
        assert_eq!(first.get(&key, None).await, Some(a.clone()));
        first.keep(&other, None, &a);
        assert!(first.get(&key, None).await.is_none());
        assert_eq!(second.get(&key, None).await, Some(b));
        first.keep(&key, None, &Bytes::from_static(b"01234567890"));
        assert_eq!(first.get(&other, None).await, Some(a));
        first.keep(&key, None, &Bytes::from_static(b"0123456789"));
        assert!(first.get(&other, None).await.is_none());
        assert!(second.get(&key, None).await.is_none());
        assert_eq!(first.get(&key, Some(2..5)).await.unwrap().as_ref(), b"234");
        first.forget(&key);
        assert!(first.get(&key, None).await.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn filesystem_worker_populates_an_anonymous_ring() {
        let directory = tempfile::tempdir().unwrap();
        let cache = scope(NvmeCache::open(directory.path(), 4096).unwrap(), "domain/a");
        let key = ObjectKey::new("catalog/page").unwrap();
        let bytes = Bytes::from_static(b"sealed");
        cache.keep(&key, None, &bytes);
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
