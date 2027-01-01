//! DEC-E6's local plaintext cache: the opened bytes of hot units, above [`super::unit_store::UnitStore`], so that a
//! repeated read skips the unit-key unwrap and the AEAD open. The sealed disk and peer tiers below it are unchanged.
//!
//! Erasure is the design constraint. An entry never outlives the lease of the keyring that opened it (`L_KEY` on the
//! lease clock): the end of the lease drops the entry, resident or spilled, whether or not anyone reads it again, and the
//! unit is opened again under a fresh read of its keyring. So a page punctured elsewhere stops being served here within
//! the lease, and an erase that waits `L_KEY` leaves no copy of it here beyond reads already under way.
//!
//! Plaintext in RAM is a copy too. Enabling the cache turns off core dumps for the process, and each entry's pages are
//! locked against paging unless the node declares its swap encrypted. A cache that cannot lock pages and whose
//! swap is not declared encrypted stays off.
//!
//! Entries evicted for space may spill to a local directory, sealed under a key held only in this process's memory:
//! a restart loses the key, which leaves every spilled file unreadable. Nothing here is offered to zone peers.

use std::{collections::BTreeMap, io::Read, path::PathBuf, sync::Arc};

use bytes::Bytes;
pub use memmap2::MmapMut;
use zeroize::Zeroize;
use {rtdb_budget::memory::MemoryBudget, rtdb_budget::memory::MemoryReservation, rtdb_keys::keyrings::RangeLease, rtdb_keys::names::LineageId};
use rtdb_scratch::{ScratchFile, ScratchRegion};

use rtdb_read_tiers::cache_step::{Brought, Found, keeps, serves};
use rtdb_store::sha256;
use rtdb_unit_contract::{error::Error, key::ObjectKey, error::Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plaintext_cache_step;
use plaintext_cache_step::{self as step, Held};

/// What an entry's plaintext was opened under, which decides when it must go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EntryTag {
    /// The fork family whose keyring sealed the unit.
    pub lineage: LineageId,
}

/// How the cache is sized, where it may spill, and whether paging it out to swap is already safe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaintextCacheConfig {
    pub hugepages: bool,
    pub memory_bytes: usize,
    pub spill: Option<SpillConfig>,
    /// The node's swap is encrypted, so a page of plaintext swapped out is no copy at rest.
    pub swap_encrypted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpillConfig {
    pub directory: PathBuf,
    pub bytes: u64,
}

/// Locks the entire cache mapping against paging until the cache clears it.
pub trait PageLock: Send + Sync {
    fn lock(&self, mapping: &MmapMut) -> std::io::Result<()>;
    fn unlock(&self, mapping: &MmapMut);
}

/// `mlock(2)`, refused where the platform has none.
pub struct SystemPageLock;

impl PageLock for SystemPageLock {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    fn lock(&self, mapping: &MmapMut) -> std::io::Result<()> {
        mapping.lock()
    }

    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    fn lock(&self, _: &MmapMut) -> std::io::Result<()> {
        Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "No mlock on this platform"))
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    fn unlock(&self, mapping: &MmapMut) {
        let _ = mapping.unlock();
    }

    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    fn unlock(&self, _: &MmapMut) {}
}

/// The allocation and its budget charge travel together when a caller clones or slices the bytes.
struct Plaintext {
    allocation: PlaintextAllocation,
    length: usize,
    _charge: Arc<MemoryReservation>,
}

enum PlaintextAllocation {
    Locked { mapping: MmapMut, lock: Arc<dyn PageLock> },
    MappedEncryptedSwap(MmapMut),
    EncryptedSwap(Box<[u8]>),
}

/// Anonymous mappings start on a page boundary. Leave any partial last page out.
#[cfg(target_os = "linux")]
fn advise_hugepage(mapping: &MmapMut) {
    if let Some(len) = step::advice_length(mapping.len(), query_page_size()) {
        let _ = mapping.advise_range(memmap2::Advice::HugePage, 0, len);
    }
}

/// No other platform takes the advice.
#[cfg(not(target_os = "linux"))]
fn advise_hugepage(_: &MmapMut) {}

#[test]
fn hugepage_advice_preserves_all_bytes() {
    for length in [1, 2 << 20, (3 << 20) + 1] {
        let mut mapping = MmapMut::map_anon(length).unwrap();
        mapping.fill(0x5a);
        advise_hugepage(&mapping);
        assert!(mapping.iter().all(|&b| b == 0x5a));
    }
}

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
fn query_page_size() -> Option<usize> {
    let size = rustix::param::page_size();
    (size != 0 && isize::try_from(size).is_ok()).then_some(size)
}

#[allow(clippy::expect_used, reason = "No supported system runs without a page size, and locks need the true one.")]
fn page_size() -> usize {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    {
        return query_page_size().expect("a running system has a page size");
    }
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    4096
}

impl PlaintextAllocation {
    /// The bytes that an allocation takes from the budget. A lock covers whole pages.
    fn extent(length: usize, lock: Option<&Arc<dyn PageLock>>) -> Option<usize> {
        match lock {
            Some(_) => step::locked_extent(length, page_size()),
            None => Some(length),
        }
    }

    fn locked(extent: usize, lock: &Arc<dyn PageLock>, hugepages: bool) -> Option<Self> {
        let mapping = step::available(MmapMut::map_anon(extent))?;
        if hugepages { advise_hugepage(&mapping); }
        step::available(lock.lock(&mapping))?;
        Some(Self::Locked { mapping, lock: Arc::clone(lock) })
    }

    fn encrypted_swap(length: usize, hugepages: bool) -> Option<Self> {
        if step::map_swap(cfg!(target_os = "linux"), hugepages, length) {
            let mapping = step::available(MmapMut::map_anon(length))?;
            advise_hugepage(&mapping);
            return Some(Self::MappedEncryptedSwap(mapping));
        }
        Some(Self::EncryptedSwap(vec![0; length].into_boxed_slice()))
    }
}

impl Plaintext {
    fn allocate(length: usize, memory: &Arc<MemoryBudget>, lock: Option<&Arc<dyn PageLock>>, hugepages: bool) -> Option<Self> {
        let extent = PlaintextAllocation::extent(length, lock)?;
        let charge = memory.reserve(extent).ok()?;
        let allocation = match lock {
            Some(lock) => PlaintextAllocation::locked(extent, lock, hugepages)?,
            None => PlaintextAllocation::encrypted_swap(length, hugepages)?,
        };
        Some(Self { allocation, length, _charge: charge })
    }

    #[allow(clippy::indexing_slicing, reason = "`allocate` maps at least `length` bytes.")]
    fn bytes_mut(&mut self) -> &mut [u8] {
        let allocation: &mut [u8] = match &mut self.allocation {
            PlaintextAllocation::Locked { mapping, .. } | PlaintextAllocation::MappedEncryptedSwap(mapping) => mapping,
            PlaintextAllocation::EncryptedSwap(bytes) => bytes,
        };
        &mut allocation[..self.length]
    }
}

impl AsRef<[u8]> for Plaintext {
    #[allow(clippy::indexing_slicing, reason = "`allocate` maps at least `length` bytes.")]
    fn as_ref(&self) -> &[u8] {
        let allocation: &[u8] = match &self.allocation {
            PlaintextAllocation::Locked { mapping, .. } | PlaintextAllocation::MappedEncryptedSwap(mapping) => mapping,
            PlaintextAllocation::EncryptedSwap(bytes) => bytes,
        };
        &allocation[..self.length]
    }
}

impl Drop for Plaintext {
    fn drop(&mut self) {
        self.bytes_mut().zeroize();
        if let PlaintextAllocation::Locked { mapping, lock } = &self.allocation {
            lock.unlock(mapping);
        }
    }
}

struct Evidence {
    tag: EntryTag,
    sealed_digest: [u8; 32],
    lease: RangeLease,
    /// Drops the entry when `lease` ends. The lease holds it weakly, so it lives as long as the entry.
    evict: Arc<dyn Fn() + Send + Sync>,
}

impl Evidence {
    /// Whether a reader confined to `lineage` that expects `expected` may have the entry. The caller compares a plaintext
    /// digest with the bytes: [`matches_plaintext`].
    fn admits(&self, expected: Option<&ExpectedDigest<'_>>, lineage: Option<LineageId>, unrevoked: bool) -> bool {
        serves(Found {
            live: self.lease.live(),
            here: lineage.is_none_or(|lineage| self.tag.lineage == lineage),
            asked: !matches!(expected, Some(ExpectedDigest::Sealed(digest)) if self.sealed_digest != **digest),
            unrevoked,
        })
    }

    /// What such a reader gets of the entry, which it has just found.
    fn held(&self, expected: Option<&ExpectedDigest<'_>>, lineage: Option<LineageId>) -> Held {
        step::held(self.lease.live(), self.admits(expected, lineage, true))
    }
}

struct Entry {
    evidence: Evidence,
    plaintext: Bytes,
}

struct Spilled {
    evidence: Evidence,
    file: ScratchFile,
}

/// Like the budget LRU, this indexes the oldest value without walking the cache.
/// Removing a value transfers ownership to the caller so it can spill or unlink outside the state lock.
struct Recency<V> {
    entries: BTreeMap<ObjectKey, (u128, V)>,
    order: BTreeMap<u128, ObjectKey>,
    clock: u128,
}

impl<V> Default for Recency<V> {
    fn default() -> Self {
        Self { entries: BTreeMap::new(), order: BTreeMap::new(), clock: 0 }
    }
}

impl<V> Recency<V> {
    fn get(&self, key: &ObjectKey) -> Option<&V> {
        self.entries.get(key).map(|(_, value)| value)
    }

    fn touch(&mut self, key: &ObjectKey) -> Option<&V> {
        let (age, value) = self.entries.get_mut(key)?;
        self.order.remove(age);
        self.clock = step::next_age(self.clock);
        *age = self.clock;
        self.order.insert(*age, key.clone());
        Some(value)
    }

    fn insert(&mut self, key: ObjectKey, value: V) {
        self.clock = step::next_age(self.clock);
        self.order.insert(self.clock, key.clone());
        assert!(self.entries.insert(key, (self.clock, value)).is_none());
    }

    fn remove(&mut self, key: &ObjectKey) -> Option<V> {
        let (age, value) = self.entries.remove(key)?;
        self.order.remove(&age);
        Some(value)
    }

    fn pop_oldest(&mut self) -> Option<(ObjectKey, V)> {
        let (_, key) = self.order.pop_first()?;
        let (_, value) = self.entries.remove(&key)?;
        Some((key, value))
    }
}

#[derive(Default)]
struct State {
    entries: Recency<Entry>,
    spilled: Recency<Arc<Spilled>>,
    resident: usize,
    revocation: Arc<()>,
}

impl State {
    fn resident_hit(&mut self, key: &ObjectKey, expected: Option<&ExpectedDigest<'_>>, lineage: Option<LineageId>)
        -> std::ops::ControlFlow<Option<Hit>>
    {
        use std::ops::ControlFlow::{Break, Continue};
        let Some(entry) = self.entries.touch(key) else { return Continue(()) };
        Break(match entry.evidence.held(expected, lineage) {
            Held::Ended => {
                self.remove_resident(key);
                None
            }
            Held::Withheld => None,
            Held::Serves => Some(Hit::Resident(entry.plaintext.clone(), entry.evidence.lease.clone())),
        })
    }

    fn remove_resident(&mut self, key: &ObjectKey) {
        if let Some(entry) = self.entries.remove(key) { self.resident = step::released(self.resident, entry.plaintext.len()); }
    }

    /// Takes out the coldest entries until the others hold at most `room` bytes. Resident bytes always have an entry. Without
    /// one there is no room to make, and the answer is `None`.
    fn make_room(&mut self, room: usize) -> Option<Vec<(ObjectKey, Entry)>> {
        let mut evicted = Vec::new();
        while step::crowded(self.resident, room) {
            let (coldest, entry) = self.entries.pop_oldest()?;
            self.resident = step::released(self.resident, entry.plaintext.len());
            evicted.push((coldest, entry));
        }
        Some(evicted)
    }
}

/// What a reader found under a key.
enum Hit {
    Resident(Bytes, RangeLease),
    /// The spilled entry, and the revocation that stood when it was found.
    Spilled(Arc<Spilled>, Arc<()>),
}

/// A pending cache insertion observed before leasing the key that opens the unit.
pub(super) struct CacheInsertion(Arc<()>);

pub(super) enum ExpectedDigest<'a> {
    Plaintext(&'a [u8; 32]),
    Sealed(&'a [u8; 32]),
}

/// Whether a [`crate::unit_store::UnitStore`] keeps opened unit plaintext in RAM/spill (Pass L §3.3, invariant 16).
///
/// The tier is constructed only inside [`crate::unit_store::UnitStore::open`]; no standalone public constructor exists.
#[derive(Clone)]
pub enum PlaintextTier {
    /// Open every unit read directly from the sealed tiers without keeping opened plaintext.
    Off,
    /// Enable the plaintext cache under `config`, charging `budget` and locking pages with `page_lock`.
    On {
        config: PlaintextCacheConfig,
        budget: Arc<MemoryBudget>,
        page_lock: Arc<dyn PageLock>,
    },
}

impl PlaintextTier {
    /// Enables the plaintext tier using [`SystemPageLock`].
    pub fn enabled(config: PlaintextCacheConfig, budget: Arc<MemoryBudget>) -> Self {
        Self::On { config, budget, page_lock: Arc::new(SystemPageLock) }
    }
}

/// Passive: the opened units of one node, behind one lock.
pub struct PlaintextCache {
    hugepages: bool,
    capacity: usize,
    memory: Arc<MemoryBudget>,
    lock: Option<Arc<dyn PageLock>>,
    spill: Option<Arc<ScratchRegion>>,
    state: parking_lot::Mutex<State>,
}

impl PlaintextCache {
    /// The cache `config` describes, or `None` with a warning where it may not run: core dumps cannot be turned off,
    /// or a page cannot be locked against paging and the swap is not declared encrypted. A spill directory is
    /// emptied, since whatever a previous process left there is sealed under a key that died with it.
    pub(crate) fn enable(entropy: &dyn bijection_effects::Entropy, config: &PlaintextCacheConfig, memory: Arc<MemoryBudget>, lock: Arc<dyn PageLock>) -> Result<Option<Arc<Self>>> {
        if let Err(error) = rtdb_effects::core_dumps::disable() {
            let kind = error.kind();
            tracing::warn!(?kind, "Core dumps cannot be turned off; the plaintext cache stays off");
            return Ok(None);
        }
        let Some(lock) = usable_lock(lock, config.swap_encrypted) else { return Ok(None) };
        let spill = config
            .spill
            .as_ref()
            .map(|spill| {
                ScratchRegion::open_clean(entropy, &spill.directory, spill.bytes)
                    .map_err(|error| Error::io(&spill.directory, error))
            })
            .transpose()?;
        Ok(Some(Arc::new(Self {
            hugepages: config.hugepages,
            capacity: config.memory_bytes, memory, lock, spill, state: parking_lot::Mutex::default(),
        })))
    }

    /// Reads only while the original key lease is live, including after any spill I/O.
    pub(super) fn get(
        &self, key: &ObjectKey, expected: Option<ExpectedDigest<'_>>, lineage: Option<LineageId>,
    ) -> Option<Bytes> {
        self.get_leased(key, expected, lineage).map(|(bytes, _)| bytes)
    }

    /// A decoder retaining the result must publish under the very lease that admitted these bytes.
    pub(super) fn get_leased(
        &self, key: &ObjectKey, expected: Option<ExpectedDigest<'_>>, lineage: Option<LineageId>,
    ) -> Option<(Bytes, RangeLease)> {
        if rtdb_buggify::buggify!("cache.plaintext.bypass_hit", 120_000) {
            return None;
        }
        match self.find(key, expected.as_ref(), lineage)? {
            Hit::Resident(plaintext, lease) => matches_plaintext(&plaintext, expected.as_ref()).then_some((plaintext, lease)),
            Hit::Spilled(spilled, revocation) => {
                let lease = spilled.evidence.lease.clone();
                self.read_spilled(key, expected.as_ref(), lineage, spilled, &revocation).map(|bytes| (bytes, lease))
            }
        }
    }

    /// The entry of `key` that the reader may have. One whose lease ended goes.
    fn find(&self, key: &ObjectKey, expected: Option<&ExpectedDigest<'_>>, lineage: Option<LineageId>) -> Option<Hit> {
        let mut state = self.state.lock();
        if let std::ops::ControlFlow::Break(hit) = state.resident_hit(key, expected, lineage) { return hit; }
        let spilled = Arc::clone(state.spilled.touch(key)?);
        match spilled.evidence.held(expected, lineage) {
            Held::Ended => {
                state.spilled.remove(key);
                // The last holder unlinks the file, outside the lock.
                drop(state);
                None
            }
            Held::Withheld => None,
            Held::Serves => Some(Hit::Spilled(spilled, Arc::clone(&state.revocation))),
        }
    }

    /// Opens a spilled entry again, and serves it only if nothing was erased and the entry not replaced meanwhile.
    fn read_spilled(
        &self, key: &ObjectKey, expected: Option<&ExpectedDigest<'_>>, lineage: Option<LineageId>, spilled: Arc<Spilled>,
        revocation: &Arc<()>,
    ) -> Option<Bytes> {
        let length = step::available(usize::try_from(spilled.file.len()))?;
        let mut plaintext = Plaintext::allocate(length, &self.memory, self.lock.as_ref(), self.hugepages)?;
        if spilled.file.open().and_then(|mut reader| reader.read_exact(plaintext.bytes_mut())).is_err() {
            self.retire_unread(key, &spilled);
            return None;
        }
        let plaintext = Bytes::from_owner(plaintext);
        if !matches_plaintext(&plaintext, expected) { return None; }
        let state = self.state.lock();
        let unrevoked = step::still_spilled(
            Arc::ptr_eq(&state.revocation, revocation), state.spilled.get(key).map(|entry| Arc::ptr_eq(entry, &spilled)),
        );
        step::serve_spill(spilled.evidence.admits(expected, lineage, unrevoked), plaintext)
    }

    /// Drops the spilled entry whose file could not be read, unless another took its place.
    fn retire_unread(&self, key: &ObjectKey, spilled: &Arc<Spilled>) {
        let retired = {
            let mut state = self.state.lock();
            if step::still_spilled(true, state.spilled.get(key).map(|entry| Arc::ptr_eq(entry, spilled))) {
                state.spilled.remove(key)
            } else { None }
        };
        drop(retired);
    }

    pub(super) fn insertion(&self) -> CacheInsertion {
        CacheInsertion(Arc::clone(&self.state.lock().revocation))
    }

    /// Keeps the opened bytes until `lease`, the one they were opened under, ends. An eviction during the open
    /// invalidates the insertion.
    pub(super) fn insert(
        self: &Arc<Self>,
        insertion: &CacheInsertion,
        key: &ObjectKey,
        plaintext: &[u8],
        sealed_digest: [u8; 32],
        tag: EntryTag,
        lease: RangeLease,
    ) {
        if rtdb_buggify::buggify!("cache.plaintext.skip_insert", 120_000) {
            return;
        }
        let Some((room, plaintext)) = self.copy_for_insert(insertion, key, plaintext) else { return };
        let Some(evidence) = self.track_lease(key, tag, sealed_digest, lease) else { return };
        self.keep(insertion, key, room, evidence, plaintext);
    }

    fn copy_for_insert(&self, insertion: &CacheInsertion, key: &ObjectKey, plaintext: &[u8]) -> Option<(usize, Bytes)> {
        let room = step::room_beside(self.capacity, plaintext.len())?;
        for (coldest, entry) in self.replace(insertion, key, room)? {
            self.spill_entry(insertion, coldest, entry);
        }
        let mut copy = Plaintext::allocate(plaintext.len(), &self.memory, self.lock.as_ref(), self.hugepages)?;
        copy.bytes_mut().copy_from_slice(plaintext);
        Some((room, Bytes::from_owner(copy)))
    }

    fn track_lease(self: &Arc<Self>, key: &ObjectKey, tag: EntryTag, sealed_digest: [u8; 32], lease: RangeLease) -> Option<Evidence> {
        let (cache, object) = (Arc::downgrade(self), key.clone());
        let evict: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if let Some(cache) = cache.upgrade() { cache.drop_ended(&object); }
        });
        // Registered before the entry is visible, and outside the lock its eviction takes.
        if !lease.on_expiry(&evict) { return None; }
        Some(Evidence { tag, sealed_digest, lease, evict })
    }

    /// Drops the earlier entry of `key`, resident or spilled, and takes out the coldest ones past `room`, which may still
    /// spill. `None` where the insertion was invalidated or no room can be made: the cache then keeps nothing.
    fn replace(&self, insertion: &CacheInsertion, key: &ObjectKey, room: usize) -> Option<Vec<(ObjectKey, Entry)>> {
        let (spilled, evicted) = {
            let mut state = self.state.lock();
            if !Arc::ptr_eq(&state.revocation, &insertion.0) { return None; }
            let spilled = state.spilled.remove(key);
            state.remove_resident(key);
            (spilled, state.make_room(room)?)
        };
        drop(spilled);
        Some(evicted)
    }

    /// Makes an opened entry visible, if its lease still runs and nothing was erased since its key was leased.
    fn keep(&self, insertion: &CacheInsertion, key: &ObjectKey, room: usize, evidence: Evidence, plaintext: Bytes) {
        let retired = {
            let mut state = self.state.lock();
            let brought = Brought {
                live: evidence.lease.live(), unrevoked: Arc::ptr_eq(&state.revocation, &insertion.0), vacant: state.entries.get(key).is_none(),
            };
            if !keeps(brought) || step::crowded(state.resident, room) { return; }
            let retired = state.spilled.remove(key);
            state.resident = step::charged(state.resident, plaintext.len());
            state.entries.insert(key.clone(), Entry { evidence, plaintext });
            retired
        };
        drop(retired);
    }

    /// Drops every entry of `keys`, resident or spilled, before returning; an open already under way keeps nothing.
    pub(super) fn evict_objects<'a>(&self, keys: impl IntoIterator<Item = &'a ObjectKey>) {
        let retired: Vec<_> = {
            let mut state = self.state.lock();
            state.revocation = Arc::new(());
            keys.into_iter().filter_map(|key| {
                state.remove_resident(key);
                state.spilled.remove(key)
            }).collect()
        };
        drop(retired);
    }

    /// Drops the entry of `key`, resident or spilled, whose lease has ended. One inserted since under a later lease stays.
    fn drop_ended(&self, key: &ObjectKey) {
        let mut state = self.state.lock();
        if step::retires(state.entries.get(key).map(|entry| entry.evidence.lease.live())) { state.remove_resident(key); }
        let retired = if step::retires(state.spilled.get(key).map(|entry| entry.evidence.lease.live())) {
            state.spilled.remove(key)
        } else { None };
        drop(state);
        drop(retired);
    }

    /// The bytes the resident entries hold, all of them charged to the memory budget.
    pub fn resident_bytes(&self) -> usize { self.state.lock().resident }

    fn spill_entry(&self, insertion: &CacheInsertion, key: ObjectKey, entry: Entry) {
        let Some(file) = self.seal_spill(&entry.plaintext) else { return };
        let spilled = Arc::new(Spilled { evidence: entry.evidence, file });
        let mut state = self.state.lock();
        // The lease may have ended while the entry was in neither tier, where its eviction found nothing.
        let brought = Brought {
            live: spilled.evidence.lease.live(), unrevoked: Arc::ptr_eq(&state.revocation, &insertion.0),
            vacant: step::vacant(state.entries.get(&key).is_some(), state.spilled.get(&key).is_some()),
        };
        if keeps(brought) { state.spilled.insert(key, spilled); }
    }

    fn seal_spill(&self, plaintext: &Bytes) -> Option<ScratchFile> {
        let spill = self.spill.as_ref()?;
        let length = ScratchRegion::sealed_size_for(plaintext.len() as u64)?;
        if !self.clear_spill(spill, length) { return None; }
        step::available(spill.seal_bytes(plaintext))
    }

    /// Drops the coldest spilled entries until `length` more bytes fit. Whether they do.
    fn clear_spill(&self, spill: &ScratchRegion, length: u64) -> bool {
        if !step::spills(length, spill.limit_bytes()) { return false; }
        while step::spill_crowded(length, spill.limit_bytes(), spill.retained_bytes()) {
            let retired = self.state.lock().spilled.pop_oldest();
            if retired.is_none() { return false; }
            drop(retired);
        }
        true
    }
}

/// The lock that the cache runs with: `Some(None)` where it runs unlocked, over a swap that is declared encrypted, and `None`
/// where it may not run.
fn usable_lock(lock: Arc<dyn PageLock>, swap_encrypted: bool) -> Option<Option<Arc<dyn PageLock>>> {
    let probe = MmapMut::map_anon(page_size()).and_then(|mapping| {
        lock.lock(&mapping)?;
        lock.unlock(&mapping);
        Ok(())
    });
    match probe {
        Ok(()) => Some(Some(lock)),
        Err(error) if swap_encrypted => {
            let kind = error.kind();
            tracing::warn!(?kind, "The plaintext cache cannot lock pages; it runs unlocked over the declared encrypted swap");
            Some(None)
        }
        Err(error) => {
            let kind = error.kind();
            tracing::warn!(?kind, "The plaintext cache cannot lock pages and swap is not declared encrypted; it stays off");
            None
        }
    }
}

fn matches_plaintext(plaintext: &Bytes, expected: Option<&ExpectedDigest<'_>>) -> bool {
    match expected {
        Some(ExpectedDigest::Plaintext(expected)) => sha256(plaintext) == **expected,
        Some(ExpectedDigest::Sealed(_)) | None => true,
    }

}

#[cfg(test)]
mod tests {
    use rtdb_keys::{keyrings::{L_KEY, KeyLeaseTime, LeaseOwner}, memory::ManualLeaseClock};

    use super::*;

    /// A keyring lease of [`L_KEY`] the test ends by dropping its owner or by moving its clock.
    fn lease() -> (LeaseOwner, RangeLease, Arc<ManualLeaseClock>) {
        let (owner, manual) = (LeaseOwner::default(), Arc::new(ManualLeaseClock::default()));
        let clock: Arc<dyn KeyLeaseTime> = manual.clone();
        let lease = owner.lease(&clock, clock.now() + L_KEY);
        (owner, lease, manual)
    }

    struct Refused;

    impl PageLock for Refused {
        fn lock(&self, _: &MmapMut) -> std::io::Result<()> { Err(std::io::Error::other("RLIMIT_MEMLOCK")) }
        fn unlock(&self, _: &MmapMut) {}
    }

    struct Granted;

    impl PageLock for Granted {
        fn lock(&self, _: &MmapMut) -> std::io::Result<()> { Ok(()) }
        fn unlock(&self, _: &MmapMut) {}
    }

    #[test]
    fn encrypted_swap_hugepages_keep_the_exact_charge_until_the_last_reader() {
        let threshold = 2 << 20;
        for (length, enabled) in [(threshold - 1, true), (threshold, false), (threshold, true), (threshold + 1, true)] {
            let memory = MemoryBudget::new(length);
            let mut plaintext = Plaintext::allocate(length, &memory, None, enabled).unwrap();
            assert_eq!(matches!(&plaintext.allocation, PlaintextAllocation::MappedEncryptedSwap(_)),
                cfg!(target_os = "linux") && enabled && length >= threshold);
            plaintext.bytes_mut().fill(0xa5);
            let bytes = Bytes::from_owner(plaintext);
            assert_eq!(bytes.len(), length);
            let reader = bytes.slice(length - 1..);
            drop(bytes);
            assert_eq!(memory.used_bytes(), length);
            assert_eq!(reader.as_ref(), &[0xa5]);
            drop(reader);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn the_last_reader_releases_the_charge_and_the_cache_zeroizes_before_unlock() {
        #[derive(Default)]
        struct Tracked(parking_lot::Mutex<Option<usize>>);
        impl PageLock for Tracked {
            fn lock(&self, mapping: &MmapMut) -> std::io::Result<()> {
                assert_eq!(mapping.len(), 2 * page_size());
                assert!(self.0.lock().replace(mapping.as_ptr().addr()).is_none());
                Ok(())
            }
            fn unlock(&self, mapping: &MmapMut) {
                assert_eq!(self.0.lock().take(), Some(mapping.as_ptr().addr()));
                assert!(mapping.iter().all(|&byte| byte == 0));
            }
        }

        let tracked = Arc::new(Tracked::default());
        let lock: Arc<dyn PageLock> = tracked.clone();
        let memory = MemoryBudget::new(2 * page_size());
        let mut plaintext = Plaintext::allocate(page_size() + 1, &memory, Some(&lock), false).unwrap();
        plaintext.bytes_mut().fill(0xa5);
        let bytes = Bytes::from_owner(plaintext);
        let reader = bytes.slice(page_size()..);
        drop(bytes);
        assert!(tracked.0.lock().is_some());
        assert_eq!(memory.used_bytes(), 2 * page_size());
        assert_eq!(reader.as_ref(), &[0xa5]);
        drop(reader);
        assert!(tracked.0.lock().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    fn config(memory_bytes: usize, spill: Option<SpillConfig>, swap_encrypted: bool) -> PlaintextCacheConfig {
        PlaintextCacheConfig { hugepages: false, memory_bytes, spill, swap_encrypted }
    }

    fn tag() -> EntryTag {
        EntryTag { lineage: LineageId([1; 16]) }
    }

    #[test]
    fn the_cache_refuses_to_enable_when_it_cannot_lock_its_budget_and_swap_is_not_declared_encrypted() {
        let memory = MemoryBudget::new(1 << 20);
        assert!(PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(1 << 10, None, false), Arc::clone(&memory), Arc::new(Refused)).unwrap().is_none());
        assert!(PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(1 << 10, None, true), memory, Arc::new(Refused)).unwrap().is_some(),
            "declared encrypted swap lets it run unlocked");
    }

    #[test]
    fn the_cache_stays_within_its_memory_charge() {
        let memory = MemoryBudget::new(1 << 20);
        let cache = PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(1_000, None, false), Arc::clone(&memory), Arc::new(Granted)).unwrap().unwrap();
        let (_owner, lease, _) = lease();
        for index in 0..10 {
            cache.insert(&cache.insertion(), &ObjectKey::new(format!("~objects/a/{index}")).unwrap(), &[7; 300], [0; 32], tag(), lease.clone());
            assert!(cache.resident_bytes() <= 1_000);
            assert_eq!(memory.used_bytes(), cache.resident_bytes() / 300 * page_size());
        }
        let keys: Vec<_> = (0..10).map(|index| ObjectKey::new(format!("~objects/a/{index}")).unwrap()).collect();
        cache.evict_objects(&keys);
        assert_eq!((cache.resident_bytes(), memory.used_bytes()), (0, 0));
    }

    #[tokio::test]
    async fn evicted_units_keep_distinct_spills_and_reinsertion_removes_the_old_copy() {
        let directory = tempfile::tempdir().unwrap();
        let spill = SpillConfig {
            directory: directory.path().join("spill"),
            bytes: 2048,
        };
        let memory = MemoryBudget::new(1 << 20);
        let cache = PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(),
            &config(600, Some(spill.clone()), false),
            Arc::clone(&memory),
            Arc::new(Granted),
        )
        .unwrap()
        .unwrap();
        let (_owner, lease, _) = lease();
        let first = ObjectKey::new("~objects/a/0").unwrap();
        let second = ObjectKey::new("~objects/a/1").unwrap();
        let large = ObjectKey::new("~objects/a/2").unwrap();
        cache.insert(&cache.insertion(), &first, &[1; 250], [1; 32], tag(), lease.clone());
        cache.insert(
            &cache.insertion(),
            &second,
            &[2; 250],
            [2; 32],
            tag(),
            lease.clone(),
        );
        cache.insert(&cache.insertion(), &large, &[3; 600], [3; 32], tag(), lease.clone());

        let first_file = {
            let state = cache.state.lock();
            assert_ne!(state.spilled.get(&first).unwrap().file.path(), state.spilled.get(&second).unwrap().file.path());
            state.spilled.get(&first).unwrap().file.path().to_path_buf()
        };
        let resident_charge = memory.used_bytes();
        for (key, byte) in [(&first, 1), (&second, 2)] {
            let digest = [byte; 32];
            let plaintext = cache
                .get(key, Some(ExpectedDigest::Sealed(&digest)), None)
                .unwrap();
            assert_eq!(plaintext.as_ref(), &[byte; 250]);
            assert_eq!(memory.used_bytes(), resident_charge + page_size());
        }
        assert_eq!(memory.used_bytes(), resident_charge);
        assert!(
            cache
                .get(&first, Some(ExpectedDigest::Sealed(&[0; 32])), None)
                .is_none()
        );

        cache.insert(&cache.insertion(), &first, &[1; 250], [1; 32], tag(), lease.clone());
        assert!(!first_file.exists());
        let state = cache.state.lock();
        assert!(state.spilled.get(&first).is_none());
        let on_disk: u64 = std::fs::read_dir(first_file.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_name() != "owner.lock")
            .map(|entry| entry.metadata().unwrap().len())
            .sum();
        assert_eq!(cache.spill.as_ref().unwrap().retained_bytes(), on_disk);
    }

    #[test]
    fn the_end_of_a_lease_drops_its_plaintext_unread_in_memory_and_in_the_spill() {
        let directory = tempfile::tempdir().unwrap();
        let spill = SpillConfig { directory: directory.path().join("spill"), bytes: 1 << 20 };
        let memory = MemoryBudget::new(1 << 20);
        let cache = PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(400, Some(spill), false), Arc::clone(&memory), Arc::new(Granted)).unwrap().unwrap();
        let keys: Vec<_> = (0..2).map(|index| ObjectKey::new(format!("~objects/a/{index}")).unwrap()).collect();
        let (ended, first, _) = lease();
        let (_later, second, _) = lease();
        cache.insert(&cache.insertion(), &keys[0], &[1; 300], [0; 32], tag(), first.clone());
        cache.insert(&cache.insertion(), &keys[1], &[2; 300], [0; 32], tag(), first.clone());
        let path = cache.state.lock().spilled.get(&keys[0]).expect("the colder unit spilled").file.path().to_path_buf();
        drop(ended);
        assert!(!path.exists(), "no read was needed");
        assert_eq!((cache.resident_bytes(), memory.used_bytes()), (0, 0));

        cache.insert(&cache.insertion(), &keys[1], &[2; 300], [0; 32], tag(), first);
        assert_eq!(cache.resident_bytes(), 0, "a lease that ended during the open keeps nothing");
        cache.insert(&cache.insertion(), &keys[1], &[2; 300], [0; 32], tag(), second);
        assert_eq!(cache.get(&keys[1], None, None).unwrap().as_ref(), &[2; 300]);
    }

    #[test]
    fn a_lease_past_its_clock_serves_nothing_before_its_eviction_runs() {
        let memory = MemoryBudget::new(1 << 20);
        let cache = PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(400, None, false), memory, Arc::new(Granted)).unwrap().unwrap();
        let key = ObjectKey::new("~objects/a/0").unwrap();
        let (_owner, lease, clock) = lease();
        cache.insert(&cache.insertion(), &key, &[1; 300], [0; 32], tag(), lease);
        clock.advance(L_KEY);
        assert!(cache.get(&key, None, None).is_none());
        assert_eq!(cache.resident_bytes(), 0);
    }

    #[test]
    fn a_spill_left_by_a_previous_process_cannot_be_read_after_a_restart() {
        let directory = tempfile::tempdir().unwrap();
        let spill = SpillConfig { directory: directory.path().join("spill"), bytes: 1 << 20 };
        let memory = MemoryBudget::new(1 << 20);
        let (_owner, lease, _) = lease();
        let (first, second) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/a/1").unwrap());
        let before = PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(400, Some(spill.clone()), false), Arc::clone(&memory), Arc::new(Granted)).unwrap().unwrap();
        before.insert(
            &before.insertion(),
            &first,
            b"the plaintext of a hot page, spilled",
            [0; 32],
            tag(),
            lease.clone(),
        );
        before.insert(
            &before.insertion(),
            &second,
            &[1; 390],
            [0; 32],
            tag(),
            lease.clone(),
        );
        let spilled_path = before.state.lock().spilled.get(&first).map(|spilled| spilled.file.path().to_path_buf()).expect("the colder page spilled");
        let sealed = std::fs::read(&spilled_path).unwrap();
        assert!(!sealed.windows(9).any(|window| window == b"plaintext"), "the spill is sealed");
        drop(before);

        let after = PlaintextCache::enable(rtdb_effects::system::entropy().as_ref(), &config(400, Some(spill), false), memory, Arc::new(Granted)).unwrap().unwrap();
        assert!(!spilled_path.exists(), "the region removes its files");
        assert!(after.get(&first, None, None).is_none());
    }
}
