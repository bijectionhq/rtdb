//! The keys a database's log records are sealed under: the keepers' daily epoch key of the pool a record is appended
//! in (IDEAL §6.2), so the log's own copies of a record die once the keepers forget that day's key.
//!
//! A sealed record names the pool and the day of the key it is sealed under, so a reader in any pool finds it; the key
//! is narrowed to the database before it seals anything.

use std::sync::Arc;

use futures::future::BoxFuture;
use keyhome::{Key32, KeyHomeEpochKeys};
use ring::hkdf::{HKDF_SHA256, KeyType, Salt};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use uuid::Uuid;

const ENVELOPE_FORMAT: u8 = 1;
const DAY_MICROS: i64 = 86_400_000_000;

/// The epoch key a record is sealed under: its pool's key for one UTC day.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EpochName {
    pub pool: String,
    pub day: u32,
}

/// Passive: hands out the epoch keys a database's log records are sealed under.
pub trait JournalKeys: Send + Sync {
    /// The epoch a record sealed now is sealed under.
    fn current(&self) -> Result<EpochName>;

    /// The key of `epoch`; refuses `rtdb/journal-epoch-forgotten` once the keepers forgot it.
    fn key<'a>(&'a self, epoch: &'a EpochName) -> BoxFuture<'a, Result<Key32>>;
}

/// The keepers' epoch keys in the cell's key home, for a node of `pool`.
pub struct KeyHomeJournalKeys {
    epochs: Arc<KeyHomeEpochKeys>,
    cell: String,
    pool: String,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
}

impl KeyHomeJournalKeys {
    /// `cell` is the domain `epochs`' key home is opened for; records this node seals name `pool`.
    pub fn new(epochs: Arc<KeyHomeEpochKeys>, cell: String, pool: String, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self { epochs, cell, pool, clock }
    }
}

impl KeyHomeJournalKeys {
    /// Epoch keys of pool `memory` in a key home held in memory, on the system clock: for tests and single-process
    /// tools, which open it without I/O.
    pub fn in_memory() -> std::sync::Arc<Self> {
        use keyhome::{KeyHome, MemoryKeyBucket, MemoryKms};
        let home = futures::executor::block_on(KeyHome::open("cell",
            Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary"))))
            .expect("a key home in memory opens");
        let epochs = Arc::new(KeyHomeEpochKeys::new(Arc::new(home), Arc::new(MemoryKms::new(Key32::random().expect("system randomness")))));
        Arc::new(Self::new(epochs, "cell".into(), "memory".into(), Arc::new(|| Timestamp(system_micros()))))
    }
}

/// The system clock in microseconds.
fn system_micros() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |since| i64::try_from(since.as_micros()).unwrap_or(i64::MAX))
}

impl JournalKeys for KeyHomeJournalKeys {
    fn current(&self) -> Result<EpochName> {
        let day = u32::try_from((self.clock)().0.div_euclid(DAY_MICROS))
            .map_err(|_| Anomaly::fault("rtdb/journal-epoch", "The node's clock is outside the epoch-day range"))?;
        Ok(EpochName { pool: self.pool.clone(), day })
    }

    fn key<'a>(&'a self, epoch: &'a EpochName) -> BoxFuture<'a, Result<Key32>> {
        Box::pin(async move { self.epochs.epoch_key(&self.cell, &epoch.pool, epoch.day).await.map_err(key_home_error) })
    }
}

fn key_home_error(error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Punctured => Anomaly::new(AnomalyCategory::Forbidden, "rtdb/journal-epoch-forgotten",
            "The record's epoch key has been forgotten"),
        error => Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-epoch-key", format!("The epoch key does not open: {error}")),
    }
}

struct Len32;

impl KeyType for Len32 {
    fn len(&self) -> usize { 32 }
}

/// The epoch key narrowed to `database`, so no two databases seal under one key.
fn database_key(epoch: &Key32, database: Uuid) -> Result<Key32> {
    let mut out = [0; 32];
    Salt::new(HKDF_SHA256, b"rtdb/journal/epoch/v1").extract(epoch.as_bytes())
        .expand(&[database.as_bytes()], Len32)
        .and_then(|okm| okm.fill(&mut out))
        .map_err(|_| Anomaly::fault("rtdb/journal-epoch", "The database's journal key does not derive"))?;
    Ok(Key32::new(out))
}

fn aad(database: Uuid, lsn: u64) -> Vec<u8> {
    [&b"rtdb/journal/record/v1\0"[..], database.as_bytes(), &lsn.to_be_bytes()].concat()
}

/// Seals `plaintext`, the entry at `lsn` of `database`'s log, under the current epoch key.
pub(crate) async fn seal(keys: &dyn JournalKeys, database: Uuid, lsn: u64, plaintext: &[u8]) -> Result<Vec<u8>> {
    let epoch = keys.current()?;
    let pool = u8::try_from(epoch.pool.len()).ok().filter(|len| *len > 0)
        .ok_or_else(|| Anomaly::incorrect("rtdb/journal-epoch", "A pool name is 1 to 255 bytes"))?;
    let key = database_key(&keys.key(&epoch).await?, database)?;
    let sealed = keyhome::seal(&key, &aad(database, lsn), plaintext)
        .map_err(|error| Anomaly::fault("rtdb/journal-seal", error.to_string()))?;
    let mut out = Vec::with_capacity(6 + epoch.pool.len() + sealed.len());
    out.push(ENVELOPE_FORMAT);
    out.push(pool);
    out.extend_from_slice(epoch.pool.as_bytes());
    out.extend_from_slice(&epoch.day.to_be_bytes());
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Opens the entry at `lsn` of `database`'s log under the epoch key its envelope names.
pub(crate) async fn open(keys: &dyn JournalKeys, database: Uuid, lsn: u64, envelope: &[u8]) -> Result<Vec<u8>> {
    let corrupt = || Anomaly::fault("rtdb/journal-record", "A journal record's envelope is malformed");
    let (&format, rest) = envelope.split_first().ok_or_else(corrupt)?;
    if format != ENVELOPE_FORMAT {
        return Err(Anomaly::unsupported("rtdb/journal-record-format", format!("Journal envelope format {format} is unknown")));
    }
    let (&pool_len, rest) = rest.split_first().ok_or_else(corrupt)?;
    let pool_len = usize::from(pool_len);
    if rest.len() < pool_len + 4 {
        return Err(corrupt());
    }
    let pool = std::str::from_utf8(&rest[..pool_len]).map_err(|_| corrupt())?.to_owned();
    let day = u32::from_be_bytes(rest[pool_len..pool_len + 4].try_into().map_err(|_| corrupt())?);
    let key = database_key(&keys.key(&EpochName { pool, day }).await?, database)?;
    keyhome::open(&key, &aad(database, lsn), &rest[pool_len + 4..])
        .map_err(|_| Anomaly::fault("rtdb/journal-record", "A journal record does not open under its epoch key"))
}

#[cfg(test)]
pub(crate) mod tests {
    use keyhome::{KeyHome, MemoryKeyBucket, MemoryKms};

    use super::*;

    /// Epoch keys over an in-memory key home, for pool `pool` at a fixed `now`.
    pub(crate) async fn memory(pool: &str, now: Timestamp) -> (Arc<KeyHomeEpochKeys>, KeyHomeJournalKeys) {
        let home = Arc::new(KeyHome::open("cell", Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary")))
            .await.unwrap());
        let epochs = Arc::new(KeyHomeEpochKeys::new(home, Arc::new(MemoryKms::new(keyhome::Key32::new([5; 32])))));
        let keys = KeyHomeJournalKeys::new(Arc::clone(&epochs), "cell".into(), pool.into(), Arc::new(move || now));
        (epochs, keys)
    }

    #[tokio::test]
    async fn a_record_opens_in_another_pool_and_dies_with_its_epoch_key() {
        let day = Timestamp(3 * DAY_MICROS + 5);
        let (epochs, writer) = memory("pool-a", day).await;
        let database = Uuid::from_u128(7);
        let sealed = seal(&writer, database, 11, b"entry").await.unwrap();

        let reader = KeyHomeJournalKeys::new(Arc::clone(&epochs), "cell".into(), "pool-b".into(), Arc::new(move || day));
        assert_eq!(open(&reader, database, 11, &sealed).await.unwrap(), b"entry", "a reader in another pool opens the record");
        assert!(open(&reader, database, 12, &sealed).await.is_err(), "a record is bound to its position");
        assert!(open(&reader, Uuid::from_u128(8), 11, &sealed).await.is_err(), "a record is bound to its database");

        epochs.forget_epoch("cell", "pool-a", 3).await.unwrap();
        assert_eq!(open(&reader, database, 11, &sealed).await.unwrap_err().code, "rtdb/journal-epoch-forgotten");
    }
}
