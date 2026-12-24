use std::sync::Arc;

use futures::future::BoxFuture;
use keyhome::{LeaseClock, Change, Error, Held, Key32, KeyHome, Kms, L_KEY, Result};
use rtdb_crypto::symmetric::HmacSha256;
use rtdb_value::byte_reader::Reader;

use crate::keyrings::{LineageSecrets, PublicationKeyHome, leases::Leases};
use zeroize::Zeroizing;

const LINEAGE_KEY_FORMAT: &[u8] = b"RLP1";

/// Locally wraps a family's independently destroyable key under its birth pool's KEK.
/// Each KEK is leased for at most L_KEY by this node. The key home's lineage leases still bound use of the family key.
pub struct PoolLineageKms {
    home: Arc<KeyHome>,
    pool: String,
    kms: Arc<dyn Kms>,
    keks: Leases<String, HeldKek>,
}

#[derive(Clone)]
enum HeldKek {
    Read(Key32),
    Settled(Key32),
}

#[derive(Clone, Copy)]
enum KekUse {
    Open,
    Seal,
}

impl PoolLineageKms {
    pub fn open(home: Arc<PublicationKeyHome>, pool: String, kms: Arc<dyn Kms>, clock: Arc<dyn LeaseClock>) -> Result<Arc<LineageSecrets>> {
        let wrapping = Self::new(&home, pool, kms, Arc::clone(&clock))?;
        Ok(Arc::new(LineageSecrets::with_clock(home, Arc::new(wrapping), clock)))
    }

    fn new(home: &PublicationKeyHome, pool: String, kms: Arc<dyn Kms>, clock: Arc<dyn LeaseClock>) -> Result<Self> {
        if !valid_pool(&pool) {
            return Err(Error::Invalid("A lineage KEK needs a cell and pool name".into()));
        }
        Ok(Self {
            home: Arc::clone(home.storage()), pool, kms,
            keks: Leases::new(clock, home.storage().runtime().monotonic.clone()),
        })
    }

    fn context(&self, path: &str) -> Vec<u8> {
        format!("rtdb/keyhome/pool-lineage-kek/v1\0keys/{}/{path}", self.home.domain()).into_bytes()
    }

    async fn kek(&self, pool: &str, use_: KekUse) -> Result<Key32> {
        let slot = self.keks.slot(pool.to_owned());
        let _guard = slot.lock().await;
        let held = slot.live();
        let until = self.keks.now().saturating_add(L_KEY);
        match (held.as_ref().map(|(key, _)| key), &use_) {
            (Some(HeldKek::Settled(key)), _) | (Some(HeldKek::Read(key)), KekUse::Open) => return Ok(key.clone()),
            (None | Some(HeldKek::Read(_)), _) => {}
        }

        let path = format!("lineage-kek/{pool}");
        let context = self.context(&path);
        let (stored, offered) = match use_ {
            KekUse::Open => {
                let stored = self.home.read(&path).await?.ok_or_else(missing_kek)?;
                (stored, None)
            }
            KekUse::Seal => match self.home.commit(&path, Change::Keep).await?.held {
                Held::Live(stored) => (stored, None),
                Held::Retired => return Err(Error::Punctured),
                Held::Absent => {
                    let key = Key32::draw(self.home.runtime().entropy.as_ref())?;
                    let wrapped = self.kms.wrap(&context, &key).await?;
                    let settled = self.home.commit(&path, Change::Create(&wrapped)).await?;
                    match settled.held {
                        Held::Live(stored) => (stored, settled.won.then_some(key)),
                        Held::Retired => return Err(Error::Punctured),
                        Held::Absent => return Err(missing_kek()),
                    }
                }
            },
        };
        let (key, until) = match (offered, held) {
            (Some(key), _) => (key, until),
            (None, Some((HeldKek::Read(key) | HeldKek::Settled(key), deadline))) => (key, deadline),
            (None, None) => (self.kms.unwrap(&context, stored.payload()).await?, until),
        };
        let held = match use_ {
            KekUse::Open => HeldKek::Read(key.clone()),
            KekUse::Seal => HeldKek::Settled(key.clone()),
        };
        if !slot.store(held, until) {
            return Err(Error::Busy("pool lineage KEK lease elapsed during unwrap".into()));
        }
        Ok(key)
    }
}

fn valid_pool(pool: &str) -> bool {
    pool.split_once('/').is_some_and(|(cell, pool)| [cell, pool].into_iter().all(|name| {
        (1..=63).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    }))
}

fn missing_kek() -> Error { Error::Unavailable("The lineage pool KEK is missing".into()) }
fn invalid_lineage_key() -> Error { Error::Corrupt("The wrapped lineage key has an invalid envelope".into()) }

/// Each family uses a separate wrapping key, derived from the pool KEK and the key home's lineage context.
fn wrapping_key(kek: &Key32, context: &[u8]) -> Key32 {
    let key = HmacSha256::new(kek.as_bytes());
    let mut tag = key.context();
    tag.update(b"rtdb/keyhome/lineage-wrap-key/v1\0");
    tag.update(context);
    Key32::new(tag.sign())
}

fn decode(wrapped: &[u8]) -> Result<(&str, &[u8], &[u8])> {
    let rest = wrapped.strip_prefix(LINEAGE_KEY_FORMAT).ok_or_else(invalid_lineage_key)?;
    let mut input = Reader::new(rest);
    let length = input.u8().map_err(|_| invalid_lineage_key())?;
    let pool = input.take(usize::from(length)).map_err(|_| invalid_lineage_key())?;
    let sealed = input.left();
    let header = wrapped.strip_suffix(sealed).ok_or_else(invalid_lineage_key)?;
    let pool = std::str::from_utf8(pool).map_err(|_| invalid_lineage_key())?;
    if !valid_pool(pool) { return Err(invalid_lineage_key()); }
    Ok((pool, header, sealed))
}

impl Kms for PoolLineageKms {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let held = self.kek(&self.pool, KekUse::Seal).await?;
            let mut wrapped = Vec::from(LINEAGE_KEY_FORMAT);
            wrapped.push(u8::try_from(self.pool.len())
                .map_err(|_| Error::Invalid("A lineage KEK needs a cell and pool name".into()))?);
            wrapped.extend_from_slice(self.pool.as_bytes());
            let aad = [context, &wrapped].concat();
            let sealed = keyhome::seal(&wrapping_key(&held, context), &aad, key.as_bytes(), self.home.runtime().entropy.as_ref())?;
            wrapped.extend_from_slice(&sealed);
            Ok(wrapped)
        })
    }

    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
        Box::pin(async move {
            let (pool, header, sealed) = decode(wrapped)?;
            let held = self.kek(pool, KekUse::Open).await?;
            let aad = [context, header].concat();
            let bytes = Zeroizing::new(keyhome::open(&wrapping_key(&held, context), &aad, sealed)?);
            Ok(Key32::new(bytes.as_slice().try_into().map_err(|_| invalid_lineage_key())?))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use keyhome::{MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
    use crate::names::LineageId;

    use super::*;

    struct CountedKms {
        inner: MemoryKms,
        wraps: AtomicUsize,
        unwraps: AtomicUsize,
    }

    impl CountedKms {
        fn new() -> Self {
            Self { inner: MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()), wraps: AtomicUsize::new(0), unwraps: AtomicUsize::new(0) }
        }
    }

    impl Kms for CountedKms {
        fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> {
            self.wraps.fetch_add(1, Ordering::SeqCst);
            self.inner.wrap(context, key)
        }

        fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
            Box::pin(async move {
                self.unwraps.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                self.inner.unwrap(context, wrapped).await
            })
        }
    }

    struct FaultedBucket {
        bucket: Arc<dyn Bucket>,
        refuse_get: Option<RegisterError>,
        refuse_put: Option<RegisterError>,
    }

    impl Objects for FaultedBucket {
        fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            match &self.refuse_get {
                Some(error) => Box::pin(async { Err(error.clone()) }),
                None => self.bucket.get(path),
            }
        }

        fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            match &self.refuse_put {
                Some(error) => Box::pin(async { Err(error.clone()) }),
                None => self.bucket.put_if(path, bytes, condition),
            }
        }
    }

    impl Bucket for FaultedBucket {
        fn name(&self) -> &str { self.bucket.name() }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.bucket.versioning() }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
            self.bucket.list(prefix)
        }

        fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
            self.bucket.delete(path)
        }
    }

    #[tokio::test]
    async fn a_lineage_kek_read_uses_the_replica_on_busy_and_propagates_a_definite_refusal() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let home = PublicationKeyHome::open("domain", primary, replica.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let key = Key32::new([2; 32]);
        let writer = PoolLineageKms::new(&home, "cell/pool".into(), kms.clone(), Arc::new(keyhome::BootClock)).unwrap();
        let wrapped = writer.wrap(b"lineage", &key).await.unwrap();
        let busy = Arc::new(FaultedBucket {
            bucket: Arc::new(MemoryKeyBucket::new("primary")), refuse_get: Some(RegisterError::Busy), refuse_put: None,
        });
        let home = PublicationKeyHome::open("domain", busy, replica.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let reader = PoolLineageKms::new(&home, "cell/pool".into(), kms.clone(), Arc::new(keyhome::BootClock)).unwrap();
        assert!(matches!(reader.wrap(b"lineage", &key).await, Err(Error::Busy(_))));
        assert_eq!(reader.unwrap(b"lineage", &wrapped).await.unwrap(), key);

        let denied = Arc::new(FaultedBucket {
            bucket: Arc::new(MemoryKeyBucket::new("primary")),
            refuse_get: Some(RegisterError::denied(logkeeper_proto::ObjectOperation::Get, "lineage key")),
            refuse_put: None,
        });
        let home = PublicationKeyHome::open("domain", denied, replica, keyhome::KeyRuntime::host()).await.unwrap();
        let reader = PoolLineageKms::new(&home, "cell/pool".into(), kms, Arc::new(keyhome::BootClock)).unwrap();
        assert_eq!(reader.unwrap(b"lineage", &wrapped).await.unwrap_err(), Error::Denied { operation: logkeeper_proto::ObjectOperation::Get, object: "lineage key".into() });
    }

    #[tokio::test]
    async fn failover_unwraps_once_per_birth_pool_and_preserves_lineage_destruction() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = Arc::new(PublicationKeyHome::open("domain", primary.clone(), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(CountedKms::new());
        let node = |pool: &str| Arc::new(PoolLineageKms::new(&home, pool.into(), kms.clone(), Arc::new(keyhome::BootClock)).unwrap());
        let writer = LineageSecrets::new(home.clone(), node("cell/source"));
        let one = LineageId([1; 16]);
        let two = LineageId([2; 16]);
        let (created_one, created_two) = tokio::join!(writer.create(one), writer.create(two));
        created_one.unwrap();
        created_two.unwrap();
        let expected = writer.lineage_secret(one).await.unwrap();
        assert_eq!(kms.wraps.load(Ordering::SeqCst), 1);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 0);

        let replacement = LineageSecrets::new(home.clone(), node("cell/destination"));
        let (first, second) = tokio::join!(replacement.lineage_secret(one), replacement.lineage_secret(two));
        assert_eq!(first.unwrap(), expected);
        let second = second.unwrap();
        assert_ne!(second, expected);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 1);

        replacement.delete(one).await.unwrap();
        assert_eq!(replacement.lineage_secret(two).await.unwrap(), second);
        let restarted = LineageSecrets::new(home.clone(), node("cell/destination"));
        assert_eq!(restarted.lineage_secret(one).await.unwrap_err(), Error::Punctured);
        assert_eq!(restarted.create(one).await.unwrap_err(), Error::Punctured);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_creator_retries_the_replica_copy_of_a_partly_written_pool_kek() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let unavailable = Arc::new(FaultedBucket {
            bucket: Arc::clone(&replica), refuse_get: None, refuse_put: Some(RegisterError::Busy),
        });
        let home = PublicationKeyHome::open("domain", primary.clone(), unavailable, keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(CountedKms::new());
        let interrupted = PoolLineageKms::new(&home, "cell/pool".into(), kms.clone(), Arc::new(keyhome::BootClock)).unwrap();
        let path = "keys/domain/lineage-kek/cell/pool";
        let key = Key32::new([2; 32]);
        assert!(matches!(interrupted.wrap(b"lineage", &key).await, Err(Error::Unsettled(_))));
        let primary_copy = primary.get(path).await.unwrap().expect("the creator wrote the primary").0;
        assert!(replica.get(path).await.unwrap().is_none());

        let home = PublicationKeyHome::open("domain", primary.clone(), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let successor = PoolLineageKms::new(&home, "cell/pool".into(), kms.clone(), Arc::new(keyhome::BootClock)).unwrap();
        let wrapped = successor.wrap(b"lineage", &key).await.unwrap();
        assert_eq!(replica.get(path).await.unwrap().unwrap().0, primary_copy);
        assert_eq!(successor.unwrap(b"lineage", &wrapped).await.unwrap(), key);
        assert_eq!(kms.wraps.load(Ordering::SeqCst), 1);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn legacy_lineage_ciphertext_is_refused_without_a_kms_call() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = PublicationKeyHome::open("domain", primary.clone(), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(CountedKms::new());
        let context = b"rtdb/keyhome/lineage/v1/test";
        let key = Key32::new([9; 32]);
        let legacy = kms.inner.wrap(context, &key).await.unwrap();
        let pooled = PoolLineageKms::new(&home, "cell/pool".into(), kms.clone(), Arc::new(keyhome::BootClock)).unwrap();
        assert_eq!(pooled.unwrap(context, &legacy).await.unwrap_err(), invalid_lineage_key());
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 0);

        let wrapped = pooled.wrap(context, &key).await.unwrap();
        assert_eq!(pooled.unwrap(context, &wrapped).await.unwrap(), key);
        assert!(pooled.unwrap(b"another lineage", &wrapped).await.is_err());
    }
}
