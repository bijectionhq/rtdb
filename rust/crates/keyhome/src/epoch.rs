//! The keepers' daily epoch keys, at `keys/<cell>/logkeeper/<pool>/epoch/<day>`, wrapped under the domain key in the
//! domain's key home. With the `logkeeper` feature, Logkeeper's `EpochKeys` is implemented over these methods.

use std::{collections::HashMap, sync::Arc};

use crate::{BootClock, Error, Key32, KeyHome, Kms, L_KEY, LeaseClock, Result, clock::Leased};

type Slot = Arc<tokio::sync::Mutex<Option<Leased<Key32>>>>;

pub struct KeyHomeEpochKeys {
    home: Arc<KeyHome>,
    keeper_kms: Arc<dyn Kms>,
    clock: Arc<dyn LeaseClock>,
    slots: parking_lot::Mutex<HashMap<(String, u32), Slot>>,
}

fn segment(name: &str, what: &str) -> Result<()> {
    let valid = !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        && name != "." && name != "..";
    if valid { Ok(()) } else { Err(Error::Invalid(format!("{what} {name:?} is not one path segment"))) }
}

impl KeyHomeEpochKeys {
    /// `home` is the key home of the cell whose keepers these keys serve.
    pub fn new(home: Arc<KeyHome>, keeper_kms: Arc<dyn Kms>) -> Self { Self::with_clock(home, keeper_kms, Arc::new(BootClock)) }

    pub fn with_clock(home: Arc<KeyHome>, keeper_kms: Arc<dyn Kms>, clock: Arc<dyn LeaseClock>) -> Self {
        Self { home, keeper_kms, clock, slots: parking_lot::Mutex::default() }
    }

    fn path(&self, cell: &str, pool: &str, day: u32) -> Result<String> {
        if cell != self.home.domain() {
            return Err(Error::Invalid(format!("cell {cell:?} is not this key home's {:?}", self.home.domain())));
        }
        segment(pool, "pool")?;
        Ok(format!("logkeeper/{pool}/epoch/{day}"))
    }

    fn context(path: &str) -> Vec<u8> { [&b"logkeeper/keyhome/epoch/v1/"[..], path.as_bytes()].concat() }

    fn slot(&self, pool: &str, day: u32) -> Slot {
        Arc::clone(self.slots.lock().entry((pool.to_owned(), day)).or_default())
    }

    /// The epoch key of `(cell, pool)` for `day`, creating it if no keeper has: the first creator's key wins.
    /// A forgotten epoch refuses [`Error::Punctured`] and is never created again.
    /// Concurrent callers in a process share one unwrap, and a key is used at most [`L_KEY`] past it.
    pub async fn epoch_key(&self, cell: &str, pool: &str, day: u32) -> Result<Key32> {
        Ok(self.leased_epoch_key(cell, pool, day).await?.0)
    }

    /// [`Self::epoch_key`] with the time left on its lease, at most [`L_KEY`]: a key served from the cache late in its
    /// lease reports the short remainder.
    pub async fn leased_epoch_key(&self, cell: &str, pool: &str, day: u32) -> Result<(Key32, std::time::Duration)> {
        let path = self.path(cell, pool, day)?;
        let slot = self.slot(pool, day);
        let mut held = slot.lock().await;
        if let Some(leased) = held.as_ref() {
            let now = self.clock.now();
            if let Some(key) = leased.live(self.clock.as_ref()) {
                return Ok((key, leased.until.saturating_sub(now)));
            }
        }
        let started = self.clock.now();
        let context = Self::context(&path);
        let stored = match self.home.read(&path).await? {
            Some(stored) => stored,
            None => {
                let wrapped = self.keeper_kms.wrap(&context, &Key32::random()?).await?;
                match self.home.write(&path, None, &wrapped).await {
                    Ok(()) | Err(Error::Conflict) => {}
                    Err(error) => return Err(error),
                }
                self.home.read(&path).await?.ok_or_else(|| Error::Busy(format!("epoch key {path} vanished as it was created")))?
            }
        };
        let key = self.keeper_kms.unwrap(&context, &stored.payload).await?;
        let until = started + L_KEY;
        *held = Some(Leased { value: key.clone(), until });
        Ok((key, until.saturating_sub(self.clock.now())))
    }

    /// Overwrites the epoch key of `(cell, pool)` for `day` with a tombstone in both buckets; forgetting a forgotten key
    /// succeeds.
    pub async fn forget_epoch(&self, cell: &str, pool: &str, day: u32) -> Result<()> {
        let path = self.path(cell, pool, day)?;
        let slot = self.slot(pool, day);
        let mut held = slot.lock().await;
        *held = None;
        self.home.tombstone(&path).await?;
        drop(held);
        self.slots.lock().remove(&(pool.to_owned(), day));
        Ok(())
    }
}

#[cfg(feature = "logkeeper")]
mod logkeeper_keys {
    use futures::future::BoxFuture;
    use logkeeper::stream::log::epoch::{EpochKey, EpochKeyError, EpochKeys, EpochScope, Key32 as LogkeeperKey32};

    use super::KeyHomeEpochKeys;
    use crate::Error;

    fn epoch_error(error: Error) -> EpochKeyError {
        match error {
            Error::Punctured => EpochKeyError::Punctured,
            Error::Destroyed => EpochKeyError::Invalid(error.to_string()),
            Error::Unavailable(message) => EpochKeyError::Unavailable(message),
            Error::Versioned(bucket) => EpochKeyError::Unavailable(format!("the key-home bucket {bucket} keeps object versions")),
            Error::Busy(message) => EpochKeyError::Busy(message),
            Error::Conflict => EpochKeyError::Busy("a concurrent write changed the epoch key".into()),
            Error::Corrupt(message) | Error::Unsupported(message) => EpochKeyError::Corrupt(message),
            Error::Invalid(message) => EpochKeyError::Invalid(message),
        }
    }

    impl EpochKeys for KeyHomeEpochKeys {
        fn epoch_key<'a>(&'a self, scope: &'a EpochScope, day: u32) -> BoxFuture<'a, Result<EpochKey, EpochKeyError>> {
            Box::pin(async move {
                let (key, valid_for) = self.leased_epoch_key(&scope.cell, &scope.pool, day).await.map_err(epoch_error)?;
                Ok(EpochKey { key: LogkeeperKey32::new(*key.as_bytes()), valid_for })
            })
        }

        fn forget_epoch<'a>(&'a self, scope: &'a EpochScope, day: u32) -> BoxFuture<'a, Result<(), EpochKeyError>> {
            Box::pin(async move { self.forget_epoch(&scope.cell, &scope.pool, day).await.map_err(epoch_error) })
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Arc;

        use super::*;
        use crate::{Key32, KeyHome, MemoryKeyBucket, MemoryKms};

        #[tokio::test]
        async fn an_epoch_key_round_trips_through_logkeepers_trait_and_is_punctured_once_forgotten() {
            let home = Arc::new(KeyHome::open("cell-1", Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")))
                .await.unwrap());
            let keys: Arc<dyn EpochKeys> = Arc::new(KeyHomeEpochKeys::new(home, Arc::new(MemoryKms::new(Key32::new([3; 32])))));
            let scope = EpochScope { cell: "cell-1".into(), pool: "p".into() };

            let first = keys.epoch_key(&scope, 7).await.unwrap().key;
            assert_eq!(keys.epoch_key(&scope, 7).await.unwrap().key, first, "the day's key is the one created first");
            assert_ne!(keys.epoch_key(&scope, 8).await.unwrap().key, first, "each day has its own key");

            keys.forget_epoch(&scope, 7).await.unwrap();
            keys.forget_epoch(&scope, 7).await.unwrap();
            assert_eq!(keys.epoch_key(&scope, 7).await.unwrap_err(), EpochKeyError::Punctured);
            assert!(keys.epoch_key(&scope, 8).await.is_ok(), "forgetting a day leaves the others");
            let elsewhere = EpochScope { cell: "cell-2".into(), pool: "p".into() };
            assert!(matches!(keys.epoch_key(&elsewhere, 7).await, Err(EpochKeyError::Invalid(_))));
        }

        struct Manual(parking_lot::Mutex<std::time::Duration>);

        impl crate::LeaseClock for Manual {
            fn now(&self) -> std::time::Duration { *self.0.lock() }
        }

        #[tokio::test]
        async fn a_key_fetched_late_in_its_lease_reports_the_remainder() {
            let home = Arc::new(KeyHome::open("cell-1", Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")))
                .await.unwrap());
            let clock = Arc::new(Manual(parking_lot::Mutex::new(std::time::Duration::ZERO)));
            let keys = KeyHomeEpochKeys::with_clock(home, Arc::new(MemoryKms::new(Key32::new([3; 32]))), clock.clone());
            let scope = EpochScope { cell: "cell-1".into(), pool: "p".into() };

            assert_eq!(EpochKeys::epoch_key(&keys, &scope, 7).await.unwrap().valid_for, crate::L_KEY, "a fresh unwrap has the whole lease");
            let late = crate::L_KEY - std::time::Duration::from_secs(2);
            *clock.0.lock() = late;
            assert_eq!(EpochKeys::epoch_key(&keys, &scope, 7).await.unwrap().valid_for, std::time::Duration::from_secs(2),
                "a cached key reports what is left of its lease, not a fresh L_KEY");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::{AtomicUsize, Ordering}, time::Duration};

    use futures::future::BoxFuture;

    use super::*;
    use crate::{MemoryKeyBucket, MemoryKms};

    struct Counting(MemoryKms, AtomicUsize);

    impl Kms for Counting {
        fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> { self.0.wrap(context, key) }
        fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.unwrap(context, wrapped)
        }
    }

    struct Manual(parking_lot::Mutex<Duration>);

    impl LeaseClock for Manual {
        fn now(&self) -> Duration { *self.0.lock() }
    }

    #[tokio::test]
    async fn an_epoch_key_is_created_once_shared_within_its_lease_and_forgotten_idempotently() {
        let (a, b) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = Arc::new(KeyHome::open("cell-1", a.clone(), b.clone()).await.unwrap());
        let kms = Arc::new(Counting(MemoryKms::new(Key32::new([3; 32])), AtomicUsize::new(0)));
        let clock = Arc::new(Manual(parking_lot::Mutex::new(Duration::ZERO)));
        let keys = Arc::new(KeyHomeEpochKeys::with_clock(Arc::clone(&home), kms.clone(), clock.clone()));
        let other = KeyHomeEpochKeys::new(Arc::clone(&home), kms.clone());

        let (first, second) = tokio::join!(keys.epoch_key("cell-1", "p", 7), keys.epoch_key("cell-1", "p", 7));
        assert_eq!(first.unwrap(), second.clone().unwrap());
        assert_eq!(kms.1.load(Ordering::SeqCst), 1, "one unwrap per (scope, day) per process");
        assert_eq!(other.epoch_key("cell-1", "p", 7).await.unwrap(), second.unwrap(), "the first creator's key wins");
        assert_eq!(a.paths(), ["keys/cell-1/logkeeper/p/epoch/7"]);
        assert_eq!(b.paths(), a.paths());

        *clock.0.lock() = L_KEY;
        keys.epoch_key("cell-1", "p", 7).await.unwrap();
        assert_eq!(kms.1.load(Ordering::SeqCst), 3, "an expired lease reads the key home again");

        keys.forget_epoch("cell-1", "p", 7).await.unwrap();
        keys.forget_epoch("cell-1", "p", 7).await.unwrap();
        assert!(matches!(keys.epoch_key("cell-1", "p", 7).await, Err(Error::Punctured)), "a forgotten epoch is never re-created");
        assert!(matches!(other.epoch_key("cell-1", "p", 7).await, Err(Error::Punctured)));
        assert_eq!(a.paths(), ["keys/cell-1/logkeeper/p/epoch/7"], "only the tombstone remains");
        assert!(matches!(keys.epoch_key("cell-2", "p", 7).await, Err(Error::Invalid(_))));
        assert!(matches!(keys.epoch_key("cell-1", "../x", 7).await, Err(Error::Invalid(_))));
    }
}
