//! DEC-E6's local plaintext cache: the opened bytes of hot units, above [`super::unit_store::UnitStore`], so that a
//! repeated read skips the unit-key unwrap and the AEAD open. The sealed disk and peer tiers below it are unchanged.
//!
//! Erasure is the design constraint. Each entry is tagged with the generation that sealed it, and with the custody
//! group a cell belongs to where one is known. An entry never outlives its unit key's lease (`UNIT_KEY_LEASE`): it
//! expires when the lease does and is renewed only by renewing the key, so a generation destroyed elsewhere stops being
//! served here within the lease. The node that destroys a generation or a custody key evicts its entries before the
//! destroy reports done.
//!
//! Plaintext in RAM is a copy too. Enabling the cache turns off core dumps for the process, and each entry's pages are
//! locked against paging unless the node declares its swap encrypted. A cache that cannot lock its budget and whose
//! swap is not declared encrypted stays off.
//!
//! Entries evicted for space may spill to a local directory, sealed under a key held only in this process's memory:
//! a restart loses the key, which leaves every spilled file unreadable. Nothing here is offered to zone peers.

use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Instant};

use bytes::Bytes;
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
};
use rtdb_types::{MemoryBudget, MemoryReservation, kernel::KeyName};

use super::unit_keys::UnitKeys;
use crate::{Error, ObjectKey, Result, object_store::sha256};

/// What an entry's plaintext was opened under, which decides when it must go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryTag {
    pub generation: KeyName,
    pub custody: Option<CustodyTag>,
}

/// A custody group, named with the incarnation that created it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CustodyTag {
    pub origin: [u8; 16],
    pub group: [u8; 16],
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
pub fn disable_core_dumps() -> std::io::Result<()> {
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

/// Plaintext held in pages locked against paging where a lock is given, and zeroed before it is freed.
struct Plaintext {
    bytes: Box<[u8]>,
    lock: Option<Arc<dyn PageLock>>,
}

impl Plaintext {
    /// A copy of `bytes`, locked under `lock`; `None` where the lock is refused.
    fn copy(bytes: &[u8], lock: Option<&Arc<dyn PageLock>>) -> Option<Self> {
        let mut copy = Self { bytes: bytes.into(), lock: None };
        let Some(lock) = lock else { return Some(copy) };
        lock.lock(&copy.bytes).ok()?;
        copy.lock = Some(Arc::clone(lock));
        Some(copy)
    }
}

impl AsRef<[u8]> for Plaintext {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

impl Drop for Plaintext {
    fn drop(&mut self) {
        for byte in self.bytes.iter_mut() {
            // SAFETY: `byte` is a valid, aligned, exclusive reference into the buffer.
            unsafe { std::ptr::write_volatile(byte, 0) };
        }
        std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
        if let Some(lock) = &self.lock { lock.unlock(&self.bytes); }
    }
}

struct Entry {
    tag: EntryTag,
    until: Instant,
    used: u64,
    plaintext: Bytes,
    sealed_digest: [u8; 32],
    _charge: Arc<MemoryReservation>,
}

struct Spilled {
    tag: EntryTag,
    until: Instant,
    used: u64,
    nonce: [u8; 12],
    length: u64,
    sealed_digest: [u8; 32],
    file: PathBuf,
}

/// The spill directory and the key that seals it, which exists only in this process.
struct Spill {
    directory: PathBuf,
    capacity: u64,
    key: LessSafeKey,
}

#[derive(Default)]
struct State {
    entries: HashMap<ObjectKey, Entry>,
    spilled: HashMap<ObjectKey, Spilled>,
    resident: usize,
    on_disk: u64,
    clock: u64,
    revocation: Arc<()>,
}

/// A pending cache insertion observed before leasing the key that opens the unit.
pub(super) struct CacheInsertion(Arc<()>);

pub(super) enum ExpectedDigest<'a> {
    Plaintext(&'a [u8; 32]),
    Sealed(&'a [u8; 32]),
}

/// Passive: the opened units of one node, behind one lock.
pub struct PlaintextCache {
    capacity: usize,
    memory: Arc<MemoryBudget>,
    lock: Option<Arc<dyn PageLock>>,
    spill: Option<Spill>,
    random: SystemRandom,
    state: parking_lot::Mutex<State>,
}

impl PlaintextCache {
    /// The cache `config` describes, or `None` with a warning where it may not run: core dumps cannot be turned off,
    /// or its budget cannot be locked against paging and the swap is not declared encrypted. A spill directory is
    /// emptied, since whatever a previous process left there is sealed under a key that died with it.
    pub fn enable(config: &PlaintextCacheConfig, memory: Arc<MemoryBudget>, lock: Arc<dyn PageLock>) -> Result<Option<Arc<Self>>> {
        if let Err(error) = disable_core_dumps() {
            tracing::warn!(%error, "Core dumps cannot be turned off; the plaintext cache stays off");
            return Ok(None);
        }
        let probe = vec![0u8; config.memory_bytes];
        let lock = match lock.lock(&probe) {
            Ok(()) => {
                lock.unlock(&probe);
                Some(lock)
            }
            Err(error) if config.swap_encrypted => {
                tracing::warn!(%error, "The plaintext cache cannot lock its budget; it runs unlocked over the declared encrypted swap");
                None
            }
            Err(error) => {
                tracing::warn!(%error, "The plaintext cache cannot lock its budget and swap is not declared encrypted; it stays off");
                return Ok(None);
            }
        };
        drop(probe);
        let random = SystemRandom::new();
        let spill = config.spill.as_ref().map(|spill| Spill::open(spill, &random)).transpose()?;
        Ok(Some(Arc::new(Self {
            capacity: config.memory_bytes, memory, lock, spill, random, state: parking_lot::Mutex::default(),
        })))
    }

    /// `key`'s plaintext, while its tag's unit key is leased; past the lease the key is leased again first, and an
    /// erased generation's entries all go, refusing [`Error::UnitErased`].
    pub(super) async fn get(
        &self,
        key: &ObjectKey,
        keys: &UnitKeys,
        expected: Option<ExpectedDigest<'_>>,
    ) -> Result<Option<Bytes>> {
        let Some((plaintext, tag, until, sealed_digest)) = self.lookup(key)? else {
            return Ok(None);
        };
        let matches = match expected {
            Some(ExpectedDigest::Plaintext(expected)) => sha256(&plaintext) == *expected,
            Some(ExpectedDigest::Sealed(expected)) => sealed_digest == *expected,
            None => true,
        };
        if !matches {
            return Ok(None);
        }
        if until > keys.now() { return Ok(Some(plaintext)); }
        match keys.lease(tag.generation).await {
            Ok((_, until)) => {
                self.renew(tag.generation, until);
                Ok(Some(plaintext))
            }
            Err(error @ Error::UnitErased { .. }) => {
                self.evict_generation(tag.generation);
                Err(error)
            }
            Err(error) => {
                self.remove(key);
                Err(error)
            }
        }
    }

    pub(super) fn insertion(&self) -> CacheInsertion {
        CacheInsertion(Arc::clone(&self.state.lock().revocation))
    }

    /// Keeps `plaintext` as `key`'s, until `until`, the end of the lease of the unit key that opened it. An entry that
    /// cannot be locked, charged or fitted is not kept. An eviction during the open invalidates the insertion.
    pub(super) fn insert(
        &self,
        insertion: &CacheInsertion,
        key: &ObjectKey,
        plaintext: &[u8],
        sealed_digest: [u8; 32],
        tag: EntryTag,
        until: Instant,
    ) {
        if plaintext.len() > self.capacity { return; }
        let Some(copy) = Plaintext::copy(plaintext, self.lock.as_ref()) else { return };
        let Ok(charge) = self.memory.reserve(plaintext.len()) else { return };
        let mut state = self.state.lock();
        if !Arc::ptr_eq(&state.revocation, &insertion.0) {
            return;
        }
        Self::unspill(&mut state, key);
        if let Some(previous) = state.entries.remove(key) { state.resident -= previous.plaintext.len(); }
        while state.resident + plaintext.len() > self.capacity {
            let Some(coldest) = state.entries.iter().min_by_key(|(_, entry)| entry.used).map(|(key, _)| key.clone()) else { break };
            let entry = state.entries.remove(&coldest).expect("the coldest entry is present");
            state.resident -= entry.plaintext.len();
            self.spill_entry(&mut state, coldest, &entry);
        }
        state.clock += 1;
        let used = state.clock;
        state.resident += plaintext.len();
        state.entries.insert(
            key.clone(),
            Entry {
                tag,
                until,
                used,
                plaintext: Bytes::from_owner(copy),
                sealed_digest,
                _charge: charge,
            },
        );
    }

    /// Drops every entry opened under `generation`, resident or spilled, before returning.
    pub fn evict_generation(&self, generation: KeyName) {
        self.evict(|tag| tag.generation == generation);
    }

    /// Drops every entry of the custody group `group` that `origin` created, resident or spilled, before returning.
    pub fn evict_custody(&self, origin: [u8; 16], group: [u8; 16]) {
        self.evict(|tag| tag.custody == Some(CustodyTag { origin, group }));
    }

    /// The bytes the resident entries hold, all of them charged to the memory budget.
    pub fn resident_bytes(&self) -> usize { self.state.lock().resident }

    fn evict(&self, matches: impl Fn(&EntryTag) -> bool) {
        let mut state = self.state.lock();
        state.revocation = Arc::new(());
        let resident: Vec<ObjectKey> = state.entries.iter().filter(|(_, entry)| matches(&entry.tag)).map(|(key, _)| key.clone()).collect();
        for key in resident {
            if let Some(entry) = state.entries.remove(&key) { state.resident -= entry.plaintext.len(); }
        }
        let spilled: Vec<ObjectKey> = state.spilled.iter().filter(|(_, spilled)| matches(&spilled.tag)).map(|(key, _)| key.clone()).collect();
        for key in spilled {
            Self::unspill(&mut state, &key);
        }
    }

    fn remove(&self, key: &ObjectKey) {
        let mut state = self.state.lock();
        if let Some(entry) = state.entries.remove(key) { state.resident -= entry.plaintext.len(); }
        Self::unspill(&mut state, key);
    }

    fn renew(&self, generation: KeyName, until: Instant) {
        let mut state = self.state.lock();
        for entry in state.entries.values_mut().filter(|entry| entry.tag.generation == generation) { entry.until = until; }
        for spilled in state.spilled.values_mut().filter(|spilled| spilled.tag.generation == generation) { spilled.until = until; }
    }

    fn lookup(&self, key: &ObjectKey) -> Result<Option<(Bytes, EntryTag, Instant, [u8; 32])>> {
        let mut state = self.state.lock();
        state.clock += 1;
        let used = state.clock;
        if let Some(entry) = state.entries.get_mut(key) {
            entry.used = used;
            return Ok(Some((entry.plaintext.clone(), entry.tag, entry.until, entry.sealed_digest)));
        }
        let (Some(spill), Some(spilled)) = (&self.spill, state.spilled.get_mut(key)) else { return Ok(None) };
        spilled.used = used;
        let (tag, until, sealed_digest) = (spilled.tag, spilled.until, spilled.sealed_digest);
        let Some(plaintext) = spill.read(key, spilled) else {
            Self::unspill(&mut state, key);
            return Ok(None);
        };
        let Some(copy) = Plaintext::copy(&plaintext, self.lock.as_ref()) else { return Ok(None) };
        Ok(Some((Bytes::from_owner(copy), tag, until, sealed_digest)))
    }

    fn spill_entry(&self, state: &mut State, key: ObjectKey, entry: &Entry) {
        let Some(spill) = &self.spill else { return };
        let length = entry.plaintext.len() as u64 + AES_256_GCM.tag_len() as u64;
        if length > spill.capacity { return; }
        while length > spill.capacity.saturating_sub(state.on_disk) {
            let Some(coldest) = state.spilled.iter().min_by_key(|(_, spilled)| spilled.used).map(|(key, _)| key.clone()) else { return };
            Self::unspill(state, &coldest);
        }
        let mut nonce = [0; 12];
        if self.random.fill(&mut nonce).is_err() { return; }
        let Ok(file) = spill.write(&key, &entry.plaintext, nonce) else {
            return;
        };
        state.on_disk += length;
        state.spilled.insert(
            key,
            Spilled {
                tag: entry.tag,
                until: entry.until,
                used: entry.used,
                nonce,
                length,
                sealed_digest: entry.sealed_digest,
                file,
            },
        );
    }

    fn unspill(state: &mut State, key: &ObjectKey) {
        if let Some(spilled) = state.spilled.remove(key) {
            if let Err(error) = std::fs::remove_file(&spilled.file)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(path = %spilled.file.display(), %error, "The detached plaintext spill remains charged");
                return;
            }
            state.on_disk -= spilled.length;
        }
    }
}

impl Spill {
    fn open(config: &SpillConfig, random: &SystemRandom) -> Result<Self> {
        let directory = config.directory.clone();
        if directory.exists() {
            std::fs::remove_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
        }
        std::fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
        let mut bytes = [0; 32];
        random.fill(&mut bytes).map_err(|_| Error::Task("No randomness for the plaintext spill key".into()))?;
        let key = UnboundKey::new(&AES_256_GCM, &bytes).map_err(|_| Error::Task("The plaintext spill key is invalid".into()))?;
        bytes.fill(0);
        Ok(Self { directory, capacity: config.bytes, key: LessSafeKey::new(key) })
    }

    fn write(&self, key: &ObjectKey, plaintext: &[u8], nonce: [u8; 12]) -> Result<PathBuf> {
        let mut sealed = plaintext.to_vec();
        self.key.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(key.as_str().as_bytes()), &mut sealed)
            .map_err(|_| Error::Task("The plaintext spill could not be sealed".into()))?;
        let mut file = tempfile::NamedTempFile::new_in(&self.directory)
            .map_err(|error| Error::io(&self.directory, error))?;
        std::io::Write::write_all(&mut file, &sealed)
            .map_err(|error| Error::io(file.path(), error))?;
        let (_, path) = file
            .keep()
            .map_err(|error| Error::io(&self.directory, error.error))?;
        Ok(path)
    }

    /// The plaintext of `spilled`, or `None` where the file is gone or does not open under this process's key.
    fn read(&self, key: &ObjectKey, spilled: &Spilled) -> Option<Vec<u8>> {
        let mut sealed = std::fs::read(&spilled.file).ok()?;
        let opened = self.key.open_in_place(Nonce::assume_unique_for_key(spilled.nonce), Aad::from(key.as_str().as_bytes()), &mut sealed).ok()?;
        Some(opened.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_types::kernel::Incarnation;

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
        EntryTag { generation: KeyName { domain: Incarnation([4; 32]), generation: 1 }, custody: None }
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
        let until = Instant::now() + Duration::from_secs(30);
        for index in 0..10 {
            cache.insert(&cache.insertion(), &ObjectKey::new(format!("~objects/a/{index}")).unwrap(), &[7; 300], [0; 32], tag(), until);
            assert!(cache.resident_bytes() <= 1_000);
            assert_eq!(memory.used_bytes(), cache.resident_bytes(), "every resident byte is charged, and only those");
        }
        cache.evict_generation(tag().generation);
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
        let now = Instant::now();
        let keys = UnitKeys::new(
            Arc::new(crate::MemoryStore::default()),
            Arc::new(rtdb_crypt::LocalKeyService::default()),
            memory,
        )
        .with_clock(Arc::new(move || now));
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
            assert_ne!(state.spilled[&first].file, state.spilled[&second].file);
            state.spilled[&first].file.clone()
        };
        for (key, byte) in [(&first, 1), (&second, 2)] {
            let digest = [byte; 32];
            let plaintext = cache
                .get(key, &keys, Some(ExpectedDigest::Sealed(&digest)))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(plaintext.as_ref(), &[byte; 250]);
        }
        assert!(
            cache
                .get(&first, &keys, Some(ExpectedDigest::Sealed(&[0; 32])))
                .await
                .unwrap()
                .is_none()
        );

        cache.insert(&cache.insertion(), &first, &[1; 250], [1; 32], tag(), until);
        assert!(!first_file.exists());
        let state = cache.state.lock();
        assert!(!state.spilled.contains_key(&first));
        let on_disk: u64 = std::fs::read_dir(&spill.directory)
            .unwrap()
            .map(|entry| entry.unwrap().metadata().unwrap().len())
            .sum();
        assert_eq!(state.on_disk, on_disk);
    }

    #[test]
    fn a_spill_that_cannot_be_unlinked_stays_charged_and_cannot_be_read() {
        let directory = tempfile::tempdir().unwrap();
        let spill = SpillConfig {
            directory: directory.path().join("spill"),
            bytes: 130,
        };
        let cache = PlaintextCache::enable(
            &config(400, Some(spill), false),
            MemoryBudget::new(1 << 20),
            Arc::new(Granted),
        )
        .unwrap()
        .unwrap();
        let until = Instant::now() + Duration::from_secs(30);
        let first = ObjectKey::new("~objects/a/0").unwrap();
        let second = ObjectKey::new("~objects/a/1").unwrap();
        cache.insert(&cache.insertion(), &first, &[1; 100], [1; 32], tag(), until);
        cache.insert(
            &cache.insertion(),
            &second,
            &[2; 400],
            [2; 32],
            tag(),
            until,
        );
        let (file, charged) = {
            let state = cache.state.lock();
            (state.spilled[&first].file.clone(), state.on_disk)
        };
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();

        cache.evict_generation(tag().generation);
        assert!(cache.lookup(&first).unwrap().is_none());
        assert_eq!(cache.state.lock().on_disk, charged);
        cache.insert(&cache.insertion(), &first, &[1; 100], [1; 32], tag(), until);
        cache.insert(
            &cache.insertion(),
            &second,
            &[2; 400],
            [2; 32],
            tag(),
            until,
        );
        let state = cache.state.lock();
        assert!(state.spilled.is_empty());
        assert_eq!(state.on_disk, charged);
    }

    #[test]
    fn a_spill_left_by_a_previous_process_cannot_be_read_after_a_restart() {
        let directory = tempfile::tempdir().unwrap();
        let spill = SpillConfig { directory: directory.path().join("spill"), bytes: 1 << 20 };
        let memory = MemoryBudget::new(1 << 20);
        let until = Instant::now() + Duration::from_secs(30);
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
        let spilled = before.state.lock().spilled.get(&first).map(|spilled| (spilled.file.clone(), spilled.nonce)).expect("the colder page spilled");
        let sealed = std::fs::read(&spilled.0).unwrap();
        assert!(!sealed.windows(9).any(|window| window == b"plaintext"), "the spill is sealed");
        drop(before);

        let after = PlaintextCache::enable(&config(400, Some(spill), false), memory, Arc::new(Granted)).unwrap().unwrap();
        assert!(!spilled.0.exists(), "a restart empties the spill");
        let mut copy = sealed.clone();
        let reopened = after.spill.as_ref().unwrap().key
            .open_in_place(Nonce::assume_unique_for_key(spilled.1), Aad::from(first.as_str().as_bytes()), &mut copy);
        assert!(reopened.is_err(), "the previous process's spill key died with it");
        assert!(after.lookup(&first).unwrap().is_none());
    }
}
