use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use argon2::{Algorithm, Argon2, Params, PasswordHasher, PasswordVerifier, Version, password_hash::{PasswordHash as PhcHash, SaltString}};
use bijection_effects::Monotonic;
use bijection_effects::Entropy;
use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::HeldSince;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod password_step;

#[derive(Clone, Serialize, Deserialize)]
pub enum PasswordHash { Argon2id(String), BCrypt(String) }

impl std::fmt::Debug for PasswordHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self { Self::Argon2id(_) => "Argon2id([REDACTED])", Self::BCrypt(_) => "BCrypt([REDACTED])" })
    }
}

/// A reduced cost is available only in fixture builds.
#[derive(Clone, Copy)]
pub enum PasswordCost {
    Production,
    #[cfg(any(test, feature = "test-support"))]
    Simulation,
}

impl PasswordHash {
    pub fn encoded(&self) -> &str { match self { Self::Argon2id(value) | Self::BCrypt(value) => value } }

    /// Malformed hashes and mismatched algorithms fail authentication; allocation-budget exhaustion is an error.
    pub fn verify(&self, password: &str, memory: &Arc<MemoryBudget>) -> Result<bool> {
        match self {
            Self::Argon2id(encoded) => {
                let Some(parsed) = argon2id_hash(encoded) else { return Ok(false); };
                let _reservation = memory.reserve(argon2id_memory(&parsed)?)?;
                Ok(Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok())
            }
            Self::BCrypt(encoded) => Ok(password_step::accepts(bcrypt::verify(password.as_bytes(), encoded).ok())),
        }
    }

    /// The memory `verify` reserves: an Argon2id hash's memory cost, and nothing for bcrypt or a hash that fails before hashing.
    pub fn verification_bytes(&self) -> Result<usize> {
        let Self::Argon2id(encoded) = self else { return Ok(0); };
        let Some(parsed) = argon2id_hash(encoded) else { return Ok(0); };
        argon2id_memory(&parsed)
    }

    /// Derives an Argon2id v19 PHC hash with a 16-byte salt.
    /// Only deterministic simulations use the smaller work factor and a seeded salt.
    pub fn argon2id(password: &str, memory: &Arc<MemoryBudget>, entropy: &dyn Entropy, cost: PasswordCost) -> Result<Self> {
        let simulation = match cost {
            PasswordCost::Production => false,
            #[cfg(any(test, feature = "test-support"))]
            PasswordCost::Simulation => true,
        };
        let (memory_kib, iterations) = password_step::work_factor(simulation);
        let params = Params::new(memory_kib, iterations, 1, Some(32)).map_err(hash_error)?;
        let _reservation = memory.reserve(hash_memory(params.m_cost())?)?;
        let salt = SaltString::encode_b64(&salt(entropy)?).map_err(hash_error)?;
        let hash = Argon2::new(Algorithm::Argon2id, Version::V0x13, params).hash_password(password.as_bytes(), &salt).map_err(hash_error)?;
        Ok(Self::Argon2id(hash.to_string()))
    }

    /// Derives a bcrypt hash at cost 12 with a random salt; bcrypt truncates input after 72 UTF-8 bytes.
    pub fn bcrypt(password: &str, entropy: &dyn Entropy) -> Result<Self> {
        bcrypt::hash_with_salt(password.as_bytes(), 12, salt(entropy)?)
            .map(|parts| Self::BCrypt(parts.to_string())).map_err(hash_error)
    }
}

fn argon2id_memory<'a>(parsed: &'a PhcHash<'a>) -> Result<usize> {
    let cost = Params::try_from(parsed).ok().map(|params| params.m_cost());
    hash_memory(password_step::verification_kib(cost))
}

fn hash_memory(kib: u32) -> Result<usize> {
    password_step::memory_bytes(kib)
        .ok_or_else(|| Anomaly::from_code(crate::errors::PASSWORD_MEMORY, "Password memory cost exceeds addressable memory"))
}

fn salt(entropy: &dyn Entropy) -> Result<[u8; 16]> {
    let mut salt = [0; 16];
    entropy.fill_bytes(&mut salt).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(salt)
}

fn argon2id_hash(encoded: &str) -> Option<PhcHash<'_>> {
    PhcHash::new(encoded).ok().filter(|parsed| parsed.algorithm.as_str() == "argon2id")
}

fn hash_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::PASSWORD_HASH, error.to_string()) }

const CACHE_DOMAIN: &[u8] = b"rtdb.auth.password-cache.v1\0";
const DEFAULT_CACHE_CAPACITY: usize = 256;
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(300);

struct CachedVerification {
    digest: Zeroizing<[u8; 32]>,
    verified: HeldSince,
}

struct VerifiedCache {
    entries: VecDeque<CachedVerification>,
    capacity: usize,
    ttl: Duration,
}

impl VerifiedCache {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            entries: VecDeque::with_capacity(password_step::first_room(capacity, DEFAULT_CACHE_CAPACITY)),
            capacity,
            ttl,
        }
    }

    /// The place of the entry with this digest. Every entry is compared, so the time taken does not tell which one matched.
    fn place_of(&self, digest: &[u8; 32]) -> Option<usize> {
        let mut matched: Option<usize> = None;
        for (index, entry) in self.entries.iter().enumerate() {
            matched = password_step::last_match(matched, index, bool::from(entry.digest.as_slice().ct_eq(digest.as_slice())));
        }
        matched
    }

    fn contains(&mut self, digest: &[u8; 32], clock: &dyn Monotonic) -> bool {
        if password_step::forgets_all(self.capacity, self.ttl.is_zero()) {
            return false;
        }
        let Some(index) = self.place_of(digest) else {
            return false;
        };
        let age = self.entries.get(index).map(|entry| entry.verified.elapsed(clock).as_nanos());
        if password_step::is_spent(age, self.ttl.as_nanos()) {
            self.entries.remove(index);
            return false;
        }
        self.touch(index);
        true
    }

    /// Makes the entry at `index` the last one to go.
    fn touch(&mut self, index: usize) {
        if let Some(entry) = self.entries.remove(index) {
            self.entries.push_back(entry);
        }
    }

    fn insert(&mut self, digest: [u8; 32], clock: &dyn Monotonic) {
        if password_step::forgets_all(self.capacity, self.ttl.is_zero()) {
            return;
        }
        let ttl = self.ttl.as_nanos();
        self.entries.retain(|entry| !password_step::is_spent(Some(entry.verified.elapsed(clock).as_nanos()), ttl));
        let verified = HeldSince::now(clock);
        if let Some(index) = self.place_of(&digest) {
            self.entries.remove(index);
        } else {
            self.entries.drain(..password_step::evictions(self.entries.len(), self.capacity));
        }
        self.entries.push_back(CachedVerification {
            digest: Zeroizing::new(digest),
            verified,
        });
    }
}

/// Admits password logins to verification on memory of their own, so a login never draws on the query budget.
/// At most one verification per available core runs at a time, each on the blocking pool; a later login waits for a turn.
/// The budget holds that many verifications of the costliest configured hash, so an admitted verification always has room.
/// Positive verifications are cached by per-process secret-keyed digest of `(hash, password)` with bounded capacity and TTL;
/// plaintext passwords and negative results are never stored. The TTL counts the time the host was suspended.
pub(crate) struct PasswordAdmission {
    #[cfg(test)]
    pub(super) kdf_calls: std::sync::atomic::AtomicUsize,
    turns: Arc<Semaphore>,
    memory: Arc<MemoryBudget>,
    cache_key: Zeroizing<[u8; 32]>,
    cache: Mutex<VerifiedCache>,
    monotonic: Arc<dyn Monotonic>,
}

impl PasswordAdmission {
    pub(crate) fn new<'a>(hashes: impl IntoIterator<Item = &'a PasswordHash>, monotonic: Arc<dyn Monotonic>, entropy: &dyn Entropy) -> Result<Self> {
        Self::with_cache(hashes, DEFAULT_CACHE_CAPACITY, DEFAULT_CACHE_TTL, monotonic, entropy)
    }

    fn with_cache<'a>(
        hashes: impl IntoIterator<Item = &'a PasswordHash>,
        capacity: usize,
        ttl: Duration,
        monotonic: Arc<dyn Monotonic>,
        entropy: &dyn Entropy,
    ) -> Result<Self> {
        let turns = password_step::turns_of(std::thread::available_parallelism().ok().map(std::num::NonZeroUsize::get));
        let costliest = hashes.into_iter().try_fold(0, |costliest: usize, hash| Ok::<_, Anomaly>(password_step::costlier(costliest, hash.verification_bytes()?)))?;
        let limit = password_step::room_for(costliest, turns)
            .ok_or_else(|| Anomaly::from_code(crate::errors::PASSWORD_MEMORY, "Concurrent password verification memory exceeds addressable memory"))?;
        let mut cache_key = Zeroizing::new([0u8; 32]);
        entropy.fill_bytes(&mut *cache_key).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(Self {
            #[cfg(test)]
            kdf_calls: Default::default(),
            turns: Arc::new(Semaphore::new(turns)),
            memory: MemoryBudget::new(limit),
            cache_key,
            cache: Mutex::new(VerifiedCache::new(capacity, ttl)),
            monotonic,
        })
    }

    fn cache_digest(&self, hash: &PasswordHash, password: &str) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(CACHE_DOMAIN);
        hasher.update(&*self.cache_key);
        let kind = password_step::kind_byte(matches!(hash, PasswordHash::Argon2id(_)));
        hasher.update([kind]);
        let encoded = hash.encoded().as_bytes();
        hasher.update((encoded.len() as u64).to_le_bytes());
        hasher.update(encoded);
        hasher.update([0u8]);
        hasher.update(password.as_bytes());
        hasher.finalize().into()
    }

    fn cache_hit(&self, digest: &[u8; 32]) -> bool {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner).contains(digest, self.monotonic.as_ref())
    }

    pub(crate) async fn verify(&self, hash: &PasswordHash, password: &str) -> Result<bool> {
        let digest = self.cache_digest(hash, password);
        if self.cache_hit(&digest) {
            return Ok(true);
        }
        let turn = Arc::clone(&self.turns).acquire_owned().await.map_err(admission_error)?;
        if self.cache_hit(&digest) {
            return Ok(true);
        }
        let (hash, password, memory) = (hash.clone(), Zeroizing::new(password.to_owned()), Arc::clone(&self.memory));
        #[cfg(test)]
        self.kdf_calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // A cancelled caller leaves the turn and the memory with the running hash.
        let verified = bijection_effects::run_offloaded(self.monotonic.as_ref(), move || {
            let _turn = turn;
            hash.verify(&password, &memory)
        }).await?;
        if let Some(digest) = password_step::verified_digest(verified, digest) {
            self.cache.lock().unwrap_or_else(PoisonError::into_inner).insert(digest, self.monotonic.as_ref());
        }
        Ok(verified)
    }
}

fn admission_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::PASSWORD_ADMISSION, error.to_string()) }

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use rtdb_effects::system::monotonic;

    use super::*;

    #[test]
    fn verification_reserves_the_parsed_phc_cost_before_hashing() {
        use rtdb_effects::deterministic::{Seed, SeededEntropy};

        let cost = 64 << 10;
        let memory = MemoryBudget::new(cost);
        let hash = PasswordHash::argon2id("pw", &memory, &SeededEntropy::new(Seed(7)), PasswordCost::Simulation).unwrap();
        let short = MemoryBudget::new(cost - 1);
        assert_eq!(hash.verification_bytes().unwrap(), cost);
        assert!(hash.verify("pw", &short).is_err());
        assert_eq!(short.used_bytes(), 0);
        assert!(hash.verify("pw", &memory).unwrap());
        assert_eq!(memory.used_bytes(), 0);
        for encoded in [
            hash.encoded().replace("m=64", "m=1"),
            hash.encoded().replace("argon2id", "argon2i"),
        ] {
            let invalid = PasswordHash::Argon2id(encoded);
            assert_eq!(invalid.verification_bytes().unwrap(), 0);
            assert!(!invalid.verify("pw", &short).unwrap());
            assert_eq!(short.used_bytes(), 0);
        }
    }

    #[test]
    fn production_argon2id_uses_64_mib_three_passes_and_one_lane() {
        let memory = MemoryBudget::new(64 << 20);
        let hash = PasswordHash::argon2id("pw", &memory, rtdb_effects::system::entropy().as_ref(), PasswordCost::Production).unwrap();
        assert!(hash.encoded().starts_with("$argon2id$v=19$m=65536,t=3,p=1$"));
        let parsed = argon2id_hash(hash.encoded()).unwrap();
        assert_eq!(parsed.hash.unwrap().as_bytes().len(), 32);
        assert_eq!(memory.peak_bytes(), 64 << 20);
        assert_eq!(hash.verification_bytes().unwrap(), 64 << 20);
    }

    #[test]
    fn password_salts_and_cache_keys_replay_only_inside_the_seeded_scope() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let draw = || {
            let runtime = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
            let effects = runtime.effects();
            runtime.block_on(async {
                let memory = MemoryBudget::new(64 << 10);
                let argon = PasswordHash::argon2id("pw", &memory, effects.entropy().as_ref(), PasswordCost::Simulation).unwrap();
                assert!(argon.encoded().starts_with("$argon2id$v=19$m=64,t=1,p=1$"));
                assert_eq!(argon.verification_bytes().unwrap(), 64 << 10);
                assert!(argon.verify("pw", &memory).unwrap());
                assert!(!argon.verify("wrong", &memory).unwrap());
                let bcrypt = PasswordHash::bcrypt("pw", effects.entropy().as_ref()).unwrap();
                let first = PasswordAdmission::new([&argon], monotonic(), effects.entropy().as_ref()).unwrap();
                let second = PasswordAdmission::new([&argon], monotonic(), effects.entropy().as_ref()).unwrap();
                assert_ne!(*first.cache_key, *second.cache_key);
                (argon.encoded().to_owned(), bcrypt.encoded().to_owned(), *first.cache_key)
            })
        };
        assert_eq!(draw(), draw());
    }

    fn fast_bcrypt(password: &str) -> PasswordHash {
        PasswordHash::BCrypt(bcrypt::hash(password.as_bytes(), 4).unwrap())
    }

    #[tokio::test]
    async fn verification_draws_on_its_own_budget_sized_for_the_costliest_configured_hash() {
        let argon2id = PasswordHash::argon2id("hunter2", &MemoryBudget::new(64 << 20), rtdb_effects::system::entropy().as_ref(), PasswordCost::Production).unwrap();
        let bcrypt = PasswordHash::bcrypt("hunter2", rtdb_effects::system::entropy().as_ref()).unwrap();
        let verifier = PasswordAdmission::new([&argon2id, &bcrypt, &PasswordHash::Argon2id("not-a-real-hash".into())], monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();
        let turns = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        assert_eq!(verifier.memory.limit_bytes(), turns * (64 << 20));
        assert!(verifier.verify(&argon2id, "hunter2").await.unwrap());
        assert!(!verifier.verify(&argon2id, "wrong").await.unwrap());
        assert!(verifier.verify(&bcrypt, "hunter2").await.unwrap());
        assert_eq!(verifier.memory.peak_bytes(), 64 << 20);
        assert_eq!(verifier.memory.used_bytes(), 0);
    }

    #[test]
    fn a_verifier_without_argon2_hashes_holds_no_memory() {
        let verifier = PasswordAdmission::new([&PasswordHash::BCrypt("$2b$12$unused".into())], monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();
        assert_eq!(verifier.memory.limit_bytes(), 0);
    }

    #[tokio::test]
    async fn verified_password_hits_cache_without_semaphore_or_kdf() {
        let hash = PasswordHash::bcrypt("hunter2", rtdb_effects::system::entropy().as_ref()).unwrap();
        let verifier = PasswordAdmission::new([&hash], monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();

        let uncached_start = Instant::now();
        assert!(verifier.verify(&hash, "hunter2").await.unwrap());
        let uncached = uncached_start.elapsed();

        // Exhaust all admission turns: a cache hit must complete without acquiring a turn or running KDF.
        let permits = verifier.turns.available_permits() as u32;
        let _exhausted = verifier.turns.acquire_many(permits).await.unwrap();

        const HITS: u32 = 1_000;
        let cached_start = Instant::now();
        for _ in 0..HITS {
            assert!(verifier.verify(&hash, "hunter2").await.unwrap());
        }
        let cached_total = cached_start.elapsed();
        let cached_per_op = cached_total / HITS;
        eprintln!(
            "AUTH_CACHE_LATENCY bcrypt_cost12 uncached={:?} cached_avg={:?} ({HITS} hits in {:?})",
            uncached, cached_per_op, cached_total
        );
        assert!(cached_total < uncached, "1000 cached hits ({cached_total:?}) should be faster than one uncached bcrypt ({uncached:?})");
    }

    #[tokio::test]
    async fn wrong_password_never_caches_and_returns_false() {
        let hash = fast_bcrypt("hunter2");
        let verifier = PasswordAdmission::new([&hash], monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();

        assert!(!verifier.verify(&hash, "wrong").await.unwrap());
        assert!(!verifier.cache_hit(&verifier.cache_digest(&hash, "wrong")));
        assert_eq!(verifier.cache.lock().unwrap().entries.len(), 0);

        assert!(verifier.verify(&hash, "hunter2").await.unwrap());
        assert!(!verifier.verify(&hash, "wrong").await.unwrap());
        assert!(!verifier.cache_hit(&verifier.cache_digest(&hash, "wrong")));
        assert_eq!(verifier.cache.lock().unwrap().entries.len(), 1);
    }

    #[tokio::test]
    async fn changed_password_hash_misses_cache_for_same_password() {
        let first = fast_bcrypt("same-secret");
        let second = fast_bcrypt("same-secret");
        assert_ne!(first.encoded(), second.encoded());

        let verifier = PasswordAdmission::new([&first, &second], monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();
        assert!(verifier.verify(&first, "same-secret").await.unwrap());
        assert!(verifier.cache_hit(&verifier.cache_digest(&first, "same-secret")));
        assert!(!verifier.cache_hit(&verifier.cache_digest(&second, "same-secret")));

        // Even an identical encoded string under a different algorithm variant must miss.
        let mismatched_variant = PasswordHash::Argon2id(first.encoded().to_owned());
        assert!(!verifier.cache_hit(&verifier.cache_digest(&mismatched_variant, "same-secret")));

        assert!(verifier.verify(&second, "same-secret").await.unwrap());
        assert!(verifier.cache_hit(&verifier.cache_digest(&second, "same-secret")));
    }

    #[test]
    fn only_a_verified_digest_before_exact_expiry_can_be_reused() {
        assert_eq!(password_step::verified_digest(false, 42), None);
        assert_eq!(password_step::verified_digest(true, 42), Some(42));
        assert!(password_step::is_spent(None, 10));
        assert!(!password_step::is_spent(Some(9), 10));
        assert!(password_step::is_spent(Some(10), 10));
        assert!(password_step::is_spent(Some(11), 10));
        assert!(password_step::is_spent(Some(0), 0));
    }

    #[tokio::test]
    async fn cache_enforces_bounded_lru_eviction_and_ttl() {
        let h1 = fast_bcrypt("pw1");
        let h2 = fast_bcrypt("pw2");
        let h3 = fast_bcrypt("pw3");
        let verifier = PasswordAdmission::with_cache([&h1, &h2, &h3], 2, Duration::from_secs(60), monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();

        assert!(verifier.verify(&h1, "pw1").await.unwrap());
        assert!(verifier.verify(&h2, "pw2").await.unwrap());
        // Refresh h1 so h2 becomes least recently used.
        assert!(verifier.verify(&h1, "pw1").await.unwrap());
        assert!(verifier.verify(&h3, "pw3").await.unwrap());

        assert_eq!(verifier.cache.lock().unwrap().entries.len(), 2);
        assert!(verifier.cache_hit(&verifier.cache_digest(&h1, "pw1")));
        assert!(verifier.cache_hit(&verifier.cache_digest(&h3, "pw3")));
        assert!(!verifier.cache_hit(&verifier.cache_digest(&h2, "pw2")));

        // Verify TTL expiration evicts stale entries.
        let expiring = PasswordAdmission::with_cache([&h1], 4, Duration::from_millis(20), monotonic(), rtdb_effects::system::entropy().as_ref()).unwrap();
        assert!(expiring.verify(&h1, "pw1").await.unwrap());
        assert!(expiring.cache_hit(&expiring.cache_digest(&h1, "pw1")));
        tokio::time::sleep(Duration::from_millis(35)).await;
        assert!(!expiring.cache_hit(&expiring.cache_digest(&h1, "pw1")));
    }
}
