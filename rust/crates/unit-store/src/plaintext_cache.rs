//! DEC-E6's local plaintext cache: the opened bytes of hot units, above [`super::unit_store::UnitStore`], so that a
//! repeated read skips the unit-key unwrap and the AEAD open. The sealed disk and peer tiers below it are unchanged.
//!
//! Erasure is the design constraint. An entry never outlives the lease of the keyring that opened it (`L_KEY` on the
//! lease clock): once the lease ends the entry is dropped and the unit opened again under a fresh read of its keyring,
//! so a page punctured elsewhere stops being served here within the lease.
//!
//! Plaintext in RAM is a copy too. Enabling the cache turns off core dumps for the process, and each entry's pages are
//! locked against paging unless the node declares its swap encrypted. A cache that cannot lock pages and whose
//! swap is not declared encrypted stays off.
//!
//! Entries evicted for space may spill to a local directory, sealed under a key held only in this process's memory:
//! a restart loses the key, which leaves every spilled file unreadable. Nothing here is offered to zone peers.

use std::{collections::{BTreeMap, HashMap}, io::Read, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use memmap2::MmapMut;
use zeroize::Zeroize;
use {rtdb_budget::memory::MemoryBudget, rtdb_budget::memory::MemoryReservation, rtdb_keys::names::LineageId};
use rtdb_scratch::{ScratchFile, ScratchRegion};

use rtdb_store::sha256;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

/// What an entry's plaintext was opened under, which decides when it must go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EntryTag {
    /// The fork family whose keyring sealed the unit.
    pub lineage: LineageId,
}

/// How the cache is sized, where it may spill, and whether paging it out to swap is already safe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaintextCacheConfig {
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

/// Locks memory against paging.
pub trait PageLock: Send + Sync {
    fn lock(&self, bytes: &[u8]) -> std::io::Result<()>;
    fn unlock(&self, bytes: &[u8]);
}

/// `mlock(2)`, refused where the platform has none.
pub struct SystemPageLock;

impl PageLock for SystemPageLock {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    fn lock(&self, bytes: &[u8]) -> std::io::Result<()> {
        // SAFETY: the range is a live allocation the caller keeps for as long as it stays locked.
        if unsafe { libc::mlock(bytes.as_ptr().cast(), bytes.len()) } == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
    }

    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    fn lock(&self, _: &[u8]) -> std::io::Result<()> {
        Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "No mlock on this platform"))
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    fn unlock(&self, bytes: &[u8]) {
        // SAFETY: as for `lock`; unlocking a range never invalidates it.
        unsafe { libc::munlock(bytes.as_ptr().cast(), bytes.len()) };
    }

    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    fn unlock(&self, _: &[u8]) {}
}

/// Turns off core dumps for this process: `RLIMIT_CORE` to zero, and on Linux `PR_SET_DUMPABLE` to zero, which also
/// keeps other processes of the same user from attaching to it.
pub(crate) fn disable_core_dumps() -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    {
        let none = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: `none` is a valid rlimit for the duration of the call.
        if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &none) } != 0 { return Err(std::io::Error::last_os_error()); }
    }
    #[cfg(target_os = "linux")]
    {
        // SAFETY: PR_SET_DUMPABLE takes its flag by value and touches no memory of ours.
        if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) } != 0 { return Err(std::io::Error::last_os_error()); }
    }
    Ok(())
}

/// The allocation and its budget charge travel together when a caller clones or slices the bytes.
struct Plaintext {
    allocation: PlaintextAllocation,
    length: usize,
    _charge: Arc<MemoryReservation>,
}

enum PlaintextAllocation {
    Locked { mapping: MmapMut, lock: Arc<dyn PageLock> },
    EncryptedSwap(Box<[u8]>),
}

/// Advise only whole pages owned by this allocation. Advice is best effort.
fn advise_hugepage(bytes: &mut [u8]) {
    #[cfg(target_os = "linux")]
    {
        if bytes.len() < 2 * 1024 * 1024
            || std::env::var_os("RTDB_HUGEPAGES").as_deref() != Some(std::ffi::OsStr::new("1"))
        {
            return;
        }
        // SAFETY: sysconf takes no pointers.
        let Ok(page) = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }) else {
            return;
        };
        if !page.is_power_of_two() {
            return;
        }
        let offset = bytes.as_ptr().align_offset(page);
        let Some(tail) = bytes.get_mut(offset..) else { return };
        let len = tail.len() / page * page;
        if len != 0 {
            // SAFETY: the aligned region is wholly inside the live exclusive slice.
            // MADV_HUGEPAGE changes mapping policy and preserves contents.
            unsafe { libc::madvise(tail.as_mut_ptr().cast(), len, libc::MADV_HUGEPAGE) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = bytes;
}

#[test]
fn hugepage_advice_preserves_all_bytes() {
    advise_hugepage(&mut []);
    let mut bytes = vec![0x5a; 3 << 20];
    let start = bytes.as_ptr().align_offset(65536);
    advise_hugepage(&mut bytes[start..]);
    advise_hugepage(&mut bytes[start + 1..]);
    assert!(bytes.iter().all(|&b| b == 0x5a));
}

fn page_size() -> usize {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    {
        // SAFETY: this query has no pointer arguments.
        return usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
            .ok().filter(|&size| size != 0).expect("a running system has a page size");
    }
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    4096
}

impl Plaintext {
    fn allocate(length: usize, memory: &Arc<MemoryBudget>, lock: Option<&Arc<dyn PageLock>>) -> Option<Self> {
        let extent = match lock {
            Some(_) => {
                let page = page_size();
                length.max(1).div_ceil(page).checked_mul(page)?
            }
            None => length,
        };
        let charge = memory.reserve(extent).ok()?;
        let allocation = match lock {
            Some(lock) => {
                let mut mapping = MmapMut::map_anon(extent).ok()?;
                advise_hugepage(&mut mapping);
                lock.lock(&mapping).ok()?;
                PlaintextAllocation::Locked { mapping, lock: Arc::clone(lock) }
            }
            None => {
                let mut bytes = vec![0; length].into_boxed_slice();
                advise_hugepage(&mut bytes);
                PlaintextAllocation::EncryptedSwap(bytes)
            }
        };
        Some(Self { allocation, length, _charge: charge })
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        let allocation: &mut [u8] = match &mut self.allocation {
            PlaintextAllocation::Locked { mapping, .. } => mapping,
            PlaintextAllocation::EncryptedSwap(bytes) => bytes,
        };
        &mut allocation[..self.length]
    }
}

impl AsRef<[u8]> for Plaintext {
    fn as_ref(&self) -> &[u8] {
        let allocation: &[u8] = match &self.allocation {
            PlaintextAllocation::Locked { mapping, .. } => mapping,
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

#[derive(Clone, Copy)]
struct Evidence {
    tag: EntryTag,
    until: Duration,
    sealed_digest: [u8; 32],
}

impl Evidence {
    fn admits(self, now: Duration, expected: Option<&ExpectedDigest<'_>>, lineage: Option<LineageId>) -> bool {
        now < self.until
            && lineage.is_none_or(|lineage| self.tag.lineage == lineage)
            && !matches!(expected, Some(ExpectedDigest::Sealed(digest)) if self.sealed_digest != **digest)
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
    entries: HashMap<ObjectKey, (u128, V)>,
    order: BTreeMap<u128, ObjectKey>,
    clock: u128,
}

impl<V> Default for Recency<V> {
    fn default() -> Self {
        Self { entries: HashMap::new(), order: BTreeMap::new(), clock: 0 }
    }
}

impl<V> Recency<V> {
    fn get(&self, key: &ObjectKey) -> Option<&V> {
        self.entries.get(key).map(|(_, value)| value)
    }

    fn touch(&mut self, key: &ObjectKey) -> Option<&V> {
        let (age, value) = self.entries.get_mut(key)?;
        self.order.remove(age);
        self.clock += 1;
        *age = self.clock;
        self.order.insert(*age, key.clone());
        Some(value)
    }

    fn insert(&mut self, key: ObjectKey, value: V) {
        self.clock += 1;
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
        let (_, value) = self.entries.remove(&key).expect("the least recent key is present");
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
    fn remove_resident(&mut self, key: &ObjectKey) {
        if let Some(entry) = self.entries.remove(key) { self.resident -= entry.plaintext.len(); }
    }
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
    pub(crate) fn enable(config: &PlaintextCacheConfig, memory: Arc<MemoryBudget>, lock: Arc<dyn PageLock>) -> Result<Option<Arc<Self>>> {
        if let Err(error) = disable_core_dumps() {
            tracing::warn!(%error, "Core dumps cannot be turned off; the plaintext cache stays off");
            return Ok(None);
        }
        let probe = MmapMut::map_anon(page_size()).and_then(|mapping| {
            lock.lock(&mapping)?;
            lock.unlock(&mapping);
            Ok(())
        });
        let lock = match probe {
            Ok(()) => Some(lock),
            Err(error) if config.swap_encrypted => {
                tracing::warn!(%error, "The plaintext cache cannot lock pages; it runs unlocked over the declared encrypted swap");
                None
            }
            Err(error) => {
                tracing::warn!(%error, "The plaintext cache cannot lock pages and swap is not declared encrypted; it stays off");
                return Ok(None);
            }
        };
        let spill = config
            .spill
            .as_ref()
            .map(|spill| {
                ScratchRegion::open_clean(&spill.directory, spill.bytes)
                    .map_err(|error| Error::io(&spill.directory, error))
            })
            .transpose()?;
        Ok(Some(Arc::new(Self {
            capacity: config.memory_bytes, memory, lock, spill, state: parking_lot::Mutex::default(),
        })))
    }

    /// Reads only while the original key lease is live, including after any spill I/O.
    pub(super) fn get(
        &self, key: &ObjectKey, now: impl Fn() -> Duration, expected: Option<ExpectedDigest<'_>>, lineage: Option<LineageId>,
    ) -> Option<Bytes> {
        if rtdb_effects::buggify!("cache.plaintext.bypass_hit", 120_000) {
            return None;
        }
        let (spilled, revocation) = {
            let mut state = self.state.lock();
            if let Some(entry) = state.entries.touch(key) {
                let (evidence, plaintext) = (entry.evidence, entry.plaintext.clone());
                let sample = now();
                if sample >= evidence.until {
                    state.remove_resident(key);
                    return None;
                }
                if !evidence.admits(sample, expected.as_ref(), lineage) { return None; }
                drop(state);
                return matches_plaintext(&plaintext, expected).then_some(plaintext);
            }
            let spilled = Arc::clone(state.spilled.touch(key)?);
            let sample = now();
            if sample >= spilled.evidence.until {
                state.spilled.remove(key);
                drop(state);
                return None;
            }
            if !spilled.evidence.admits(sample, expected.as_ref(), lineage) { return None; }
            (spilled, Arc::clone(&state.revocation))
        };
        let length = usize::try_from(spilled.file.len()).ok()?;
        let mut plaintext = Plaintext::allocate(length, &self.memory, self.lock.as_ref())?;
        if spilled.file.open().and_then(|mut reader| reader.read_exact(plaintext.bytes_mut())).is_err() {
            let retired = {
                let mut state = self.state.lock();
                if state.spilled.get(key).is_some_and(|entry| Arc::ptr_eq(entry, &spilled)) {
                    state.spilled.remove(key)
                } else { None }
            };
            drop(retired);
            return None;
        }
        let plaintext = Bytes::from_owner(plaintext);
        if !matches_plaintext(&plaintext, expected) { return None; }
        let state = self.state.lock();
        (now() < spilled.evidence.until
            && Arc::ptr_eq(&state.revocation, &revocation)
            && state.spilled.get(key).is_some_and(|entry| Arc::ptr_eq(entry, &spilled)))
            .then_some(plaintext)
    }

    pub(super) fn insertion(&self) -> CacheInsertion {
        CacheInsertion(Arc::clone(&self.state.lock().revocation))
    }

    /// Keeps the opened bytes for the original lease. An eviction during the open invalidates the insertion.
    pub(super) fn insert(
        &self,
        insertion: &CacheInsertion,
        key: &ObjectKey,
        plaintext: &[u8],
        sealed_digest: [u8; 32],
        tag: EntryTag,
        until: Duration,
    ) {
        if rtdb_effects::buggify!("cache.plaintext.skip_insert", 120_000) {
            return;
        }
        let Some(room) = self.capacity.checked_sub(plaintext.len()) else { return };
        let (spilled, evicted) = {
            let mut state = self.state.lock();
            if !Arc::ptr_eq(&state.revocation, &insertion.0) { return; }
            let spilled = state.spilled.remove(key);
            state.remove_resident(key);
            let mut evicted = Vec::new();
            while state.resident > room {
                let (coldest, entry) = state.entries.pop_oldest().expect("resident bytes have entries");
                state.resident -= entry.plaintext.len();
                evicted.push((coldest, entry));
            }
            (spilled, evicted)
        };
        drop(spilled);
        for (coldest, entry) in evicted {
            self.spill_entry(insertion, coldest, entry);
        }
        let Some(mut copy) = Plaintext::allocate(plaintext.len(), &self.memory, self.lock.as_ref()) else { return; };
        copy.bytes_mut().copy_from_slice(plaintext);
        let plaintext = Bytes::from_owner(copy);
        let retired = {
            let mut state = self.state.lock();
            if !Arc::ptr_eq(&state.revocation, &insertion.0) || state.resident > room || state.entries.get(key).is_some() {
                return;
            }
            let retired = state.spilled.remove(key);
            state.resident += plaintext.len();
            state.entries.insert(key.clone(), Entry { evidence: Evidence { tag, until, sealed_digest }, plaintext });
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

    /// The bytes the resident entries hold, all of them charged to the memory budget.
    pub fn resident_bytes(&self) -> usize { self.state.lock().resident }

    fn spill_entry(&self, insertion: &CacheInsertion, key: ObjectKey, entry: Entry) {
        let Some(spill) = &self.spill else { return };
        let Some(length) = ScratchRegion::sealed_size_for(entry.plaintext.len() as u64) else { return };
        if length > spill.limit_bytes() { return; }
        while length > spill.limit_bytes().saturating_sub(spill.retained_bytes()) {
            let retired = self.state.lock().spilled.pop_oldest();
            if retired.is_none() { return; }
            drop(retired);
        }
        let Ok(file) = spill.seal_bytes(&entry.plaintext) else { return; };
        let spilled = Arc::new(Spilled { evidence: entry.evidence, file });
        let mut state = self.state.lock();
        if Arc::ptr_eq(&state.revocation, &insertion.0) && state.entries.get(&key).is_none() && state.spilled.get(&key).is_none() {
            state.spilled.insert(key, spilled);
        }
    }
}

fn matches_plaintext(plaintext: &Bytes, expected: Option<ExpectedDigest<'_>>) -> bool {
    match expected {
        Some(ExpectedDigest::Plaintext(expected)) => sha256(plaintext) == *expected,
        Some(ExpectedDigest::Sealed(_)) | None => true,
    }

}

#[cfg(test)]
mod tests {
    use std::time::Duration;


    use super::*;

    struct Refused;

    impl PageLock for Refused {
        fn lock(&self, _: &[u8]) -> std::io::Result<()> { Err(std::io::Error::other("RLIMIT_MEMLOCK")) }
        fn unlock(&self, _: &[u8]) {}
    }

    struct Granted;

    impl PageLock for Granted {
        fn lock(&self, _: &[u8]) -> std::io::Result<()> { Ok(()) }
        fn unlock(&self, _: &[u8]) {}
    }

    fn config(memory_bytes: usize, spill: Option<SpillConfig>, swap_encrypted: bool) -> PlaintextCacheConfig {
        PlaintextCacheConfig { memory_bytes, spill, swap_encrypted }
    }

    fn tag() -> EntryTag {
        EntryTag { lineage: LineageId([1; 16]) }
    }

    #[test]
    fn the_cache_refuses_to_enable_when_it_cannot_lock_its_budget_and_swap_is_not_declared_encrypted() {
        let memory = MemoryBudget::new(1 << 20);
        assert!(PlaintextCache::enable(&config(1 << 10, None, false), Arc::clone(&memory), Arc::new(Refused)).unwrap().is_none());
        assert!(PlaintextCache::enable(&config(1 << 10, None, true), memory, Arc::new(Refused)).unwrap().is_some(),
            "declared encrypted swap lets it run unlocked");
    }

    #[test]
    fn the_cache_stays_within_its_memory_charge() {
        let memory = MemoryBudget::new(1 << 20);
        let cache = PlaintextCache::enable(&config(1_000, None, false), Arc::clone(&memory), Arc::new(Granted)).unwrap().unwrap();
        let until = Duration::from_secs(30);
        for index in 0..10 {
            cache.insert(&cache.insertion(), &ObjectKey::new(format!("~objects/a/{index}")).unwrap(), &[7; 300], [0; 32], tag(), until);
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
        let cache = PlaintextCache::enable(
            &config(600, Some(spill.clone()), false),
            Arc::clone(&memory),
            Arc::new(Granted),
        )
        .unwrap()
        .unwrap();
        let now = Duration::ZERO;
        let until = now + Duration::from_secs(30);
        let first = ObjectKey::new("~objects/a/0").unwrap();
        let second = ObjectKey::new("~objects/a/1").unwrap();
        let large = ObjectKey::new("~objects/a/2").unwrap();
        cache.insert(&cache.insertion(), &first, &[1; 250], [1; 32], tag(), until);
        cache.insert(
            &cache.insertion(),
            &second,
            &[2; 250],
            [2; 32],
            tag(),
            until,
        );
        cache.insert(&cache.insertion(), &large, &[3; 600], [3; 32], tag(), until);

        let first_file = {
            let state = cache.state.lock();
            assert_ne!(state.spilled.get(&first).unwrap().file.path(), state.spilled.get(&second).unwrap().file.path());
            state.spilled.get(&first).unwrap().file.path().to_path_buf()
        };
        let resident_charge = memory.used_bytes();
        for (key, byte) in [(&first, 1), (&second, 2)] {
            let digest = [byte; 32];
            let plaintext = cache
                .get(key, || now, Some(ExpectedDigest::Sealed(&digest)), None)
                .unwrap();
            assert_eq!(plaintext.as_ref(), &[byte; 250]);
            assert_eq!(memory.used_bytes(), resident_charge + page_size());
        }
        assert_eq!(memory.used_bytes(), resident_charge);
        assert!(
            cache
                .get(&first, || now, Some(ExpectedDigest::Sealed(&[0; 32])), None)
                .is_none()
        );

        cache.insert(&cache.insertion(), &first, &[1; 250], [1; 32], tag(), until);
        assert!(!first_file.exists());
        let state = cache.state.lock();
        assert!(state.spilled.get(&first).is_none());
        let on_disk: u64 = std::fs::read_dir(&spill.directory)
            .unwrap()
            .map(|entry| entry.unwrap().metadata().unwrap().len())
            .sum();
        assert_eq!(cache.spill.as_ref().unwrap().retained_bytes(), on_disk);
    }

    #[test]
    fn a_spill_left_by_a_previous_process_cannot_be_read_after_a_restart() {
        let directory = tempfile::tempdir().unwrap();
        let spill = SpillConfig { directory: directory.path().join("spill"), bytes: 1 << 20 };
        let memory = MemoryBudget::new(1 << 20);
        let until = Duration::from_secs(30);
        let (first, second) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/a/1").unwrap());
        let before = PlaintextCache::enable(&config(400, Some(spill.clone()), false), Arc::clone(&memory), Arc::new(Granted)).unwrap().unwrap();
        before.insert(
            &before.insertion(),
            &first,
            b"the plaintext of a hot page, spilled",
            [0; 32],
            tag(),
            until,
        );
        before.insert(
            &before.insertion(),
            &second,
            &[1; 390],
            [0; 32],
            tag(),
            until,
        );
        let spilled_path = before.state.lock().spilled.get(&first).map(|spilled| spilled.file.path().to_path_buf()).expect("the colder page spilled");
        let sealed = std::fs::read(&spilled_path).unwrap();
        assert!(!sealed.windows(9).any(|window| window == b"plaintext"), "the spill is sealed");
        drop(before);

        let after = PlaintextCache::enable(&config(400, Some(spill), false), memory, Arc::new(Granted)).unwrap().unwrap();
        assert!(!spilled_path.exists(), "a restart empties the spill");
        assert!(after.get(&first, || Duration::ZERO, None, None).is_none());
    }
}
