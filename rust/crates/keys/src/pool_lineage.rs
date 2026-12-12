use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use futures::future::BoxFuture;
use keyhome::{Error, Key32, Kms, Result};
use logkeeper_proto::{Bucket, Condition, RegisterError};
use parking_lot::Mutex;
use rtdb_crypto::symmetric::HmacSha256;
use tokio::sync::OnceCell;

use crate::keyrings::{LineageSecrets, PublicationKeyHome};
use zeroize::Zeroizing;

const LINEAGE_KEY_FORMAT: &[u8] = b"RLP1";
const SEALED_KEY_BYTES: usize = 12 + 32 + 16;

/// Locally wraps a family's independently destroyable key under its birth pool's KEK.
/// Each KEK is unwrapped once by this node. The key home's lineage leases still bound use of the family key.
pub struct PoolLineageKms {
    domain: String,
    pool: String,
    primary: Arc<dyn Bucket>,
    replica: Arc<dyn Bucket>,
    kms: Arc<dyn Kms>,
    keks: Mutex<HashMap<String, Arc<OnceCell<PoolKey>>>>,
    mirrored_local: OnceCell<()>,
}

struct PoolKey {
    key: Key32,
    wrapped: Bytes,
}

impl PoolLineageKms {
    pub fn open(home: Arc<PublicationKeyHome>, pool: String, kms: Arc<dyn Kms>) -> Result<Arc<LineageSecrets>> {
        let wrapping = Self::new(&home, pool, kms)?;
        Ok(Arc::new(LineageSecrets::new(home, Arc::new(wrapping))))
    }

    fn new(home: &PublicationKeyHome, pool: String, kms: Arc<dyn Kms>) -> Result<Self> {
        if !valid_pool(&pool) {
            return Err(Error::Invalid("A lineage KEK needs a cell and pool name".into()));
        }
        Ok(Self {
            domain: home.storage().domain().to_owned(), pool,
            primary: Arc::clone(home.primary()), replica: Arc::clone(home.replica()), kms,
            keks: Mutex::default(), mirrored_local: OnceCell::new(),
        })
    }

    fn slot(&self, pool: &str) -> Arc<OnceCell<PoolKey>> {
        let mut keks = self.keks.lock();
        if let Some(slot) = keks.get(pool) { return Arc::clone(slot); }
        let slot = Arc::new(OnceCell::new());
        keks.insert(pool.to_owned(), Arc::clone(&slot));
        slot
    }

    fn path(&self, pool: &str) -> String {
        format!("keys/{}/lineage-kek/{pool}", self.domain)
    }

    async fn load(&self, pool: &str, create: bool) -> Result<PoolKey> {
        let path = self.path(pool);
        // Bind KMS to the domain and exact object name, including the pool and purpose.
        let context = [&b"rtdb/keyhome/pool-lineage-kek/v1\0"[..], path.as_bytes()].concat();
        let held = match self.primary.get(&path).await {
            Err(RegisterError::Busy) if !create => self.replica.get(&path).await?,
            reply => reply?,
        };
        let wrapped = match held {
            Some((wrapped, _)) => wrapped,
            None if create => {
                let key = Key32::random()?;
                let wrapped = Bytes::from(self.kms.wrap(&context, &key).await?);
                match self.primary.put_if(&path, wrapped.clone(), Condition::Absent).await.map_err(Error::from) {
                    Ok(_) => return Ok(PoolKey { key, wrapped }),
                    Err(Error::Conflict) => self.primary.get(&path).await?.ok_or_else(missing_kek)?.0,
                    Err(error) => return Err(error),
                }
            }
            None => return Err(missing_kek()),
        };
        let key = self.kms.unwrap(&context, &wrapped).await?;
        Ok(PoolKey { key, wrapped })
    }

    async fn mirror_local(&self, held: &PoolKey) -> Result<()> {
        let path = self.path(&self.pool);
        self.mirrored_local.get_or_try_init(|| async {
            match self.replica.get(&path).await? {
                Some((existing, _)) if existing == held.wrapped => return Ok(()),
                Some(_) => return Err(diverged_kek()),
                None => {}
            }
            match self.replica.put_if(&path, held.wrapped.clone(), Condition::Absent).await.map_err(Error::from) {
                Ok(_) => Ok(()),
                Err(Error::Conflict) => match self.replica.get(&path).await? {
                    Some((existing, _)) if existing == held.wrapped => Ok(()),
                    _ => Err(diverged_kek()),
                },
                Err(error) => Err(error),
            }
        }).await.map(drop)
    }
}

fn valid_pool(pool: &str) -> bool {
    pool.split_once('/').is_some_and(|(cell, pool)| [cell, pool].into_iter().all(|name| {
        (1..=63).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    }))
}

fn missing_kek() -> Error { Error::Unavailable("The lineage pool KEK is missing".into()) }
fn diverged_kek() -> Error { Error::Corrupt("The lineage pool KEK replicas disagree".into()) }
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
    let (&length, body) = rest.split_first().ok_or_else(invalid_lineage_key)?;
    let (pool, sealed) = body.split_at_checked(usize::from(length)).ok_or_else(invalid_lineage_key)?;
    let header = &wrapped[..wrapped.len() - sealed.len()];
    let pool = std::str::from_utf8(pool).map_err(|_| invalid_lineage_key())?;
    if !valid_pool(pool) || sealed.len() != SEALED_KEY_BYTES { return Err(invalid_lineage_key()); }
    Ok((pool, header, sealed))
}

impl Kms for PoolLineageKms {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let slot = self.slot(&self.pool);
            let held = slot.get_or_try_init(|| self.load(&self.pool, true)).await?;
            self.mirror_local(held).await?;
            let mut wrapped = Vec::from(LINEAGE_KEY_FORMAT);
            wrapped.push(u8::try_from(self.pool.len()).expect("validated cell and pool lengths"));
            wrapped.extend_from_slice(self.pool.as_bytes());
            let aad = [context, &wrapped].concat();
            let sealed = keyhome::seal(&wrapping_key(&held.key, context), &aad, key.as_bytes())?;
            wrapped.extend_from_slice(&sealed);
            Ok(wrapped)
        })
    }

    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
        Box::pin(async move {
            let (pool, header, sealed) = decode(wrapped)?;
            let slot = self.slot(pool);
            let held = slot.get_or_try_init(|| self.load(pool, false)).await?;
            let aad = [context, header].concat();
            let bytes = Zeroizing::new(keyhome::open(&wrapping_key(&held.key, context), &aad, sealed)?);
            Ok(Key32::new(bytes.as_slice().try_into().map_err(|_| invalid_lineage_key())?))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use keyhome::{MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::{Objects, Tag, Versioning};
    use crate::names::LineageId;

    use super::*;

    struct CountedKms {
        inner: MemoryKms,
        wraps: AtomicUsize,
        unwraps: AtomicUsize,
    }

    impl CountedKms {
        fn new() -> Self {
            Self { inner: MemoryKms::new(Key32::new([7; 32])), wraps: AtomicUsize::new(0), unwraps: AtomicUsize::new(0) }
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

    struct RefusedReads(MemoryKeyBucket, RegisterError);

    impl Objects for RefusedReads {
        fn get<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            Box::pin(async { Err(self.1.clone()) })
        }

        fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            self.0.put_if(path, bytes, condition)
        }
    }

    impl Bucket for RefusedReads {
        fn name(&self) -> &str { self.0.name() }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.0.versioning() }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
            self.0.list(prefix)
        }

        fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
            self.0.delete(path)
        }
    }

    #[tokio::test]
    async fn a_lineage_kek_read_uses_the_replica_on_busy_and_propagates_a_definite_refusal() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let home = PublicationKeyHome::open("domain", primary, replica).await.unwrap();
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32])));
        let node = || PoolLineageKms::new(&home, "cell/pool".into(), kms.clone()).unwrap();
        let key = Key32::new([2; 32]);
        let wrapped = node().wrap(b"lineage", &key).await.unwrap();

        let mut reader = node();
        reader.primary = Arc::new(RefusedReads(MemoryKeyBucket::new("primary"), RegisterError::Busy));
        assert!(matches!(reader.wrap(b"lineage", &key).await, Err(Error::Busy(_))));
        assert_eq!(reader.unwrap(b"lineage", &wrapped).await.unwrap(), key);

        let mut reader = node();
        reader.primary = Arc::new(RefusedReads(MemoryKeyBucket::new("primary"), RegisterError::Failed("denied".into())));
        assert_eq!(reader.unwrap(b"lineage", &wrapped).await.unwrap_err(), Error::Invalid("denied".into()));
    }

    #[tokio::test]
    async fn failover_unwraps_once_per_birth_pool_and_preserves_lineage_destruction() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = Arc::new(PublicationKeyHome::open("domain", primary.clone(), replica.clone()).await.unwrap());
        let kms = Arc::new(CountedKms::new());
        let node = |pool: &str| Arc::new(PoolLineageKms::new(&home, pool.into(), kms.clone()).unwrap());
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
        assert_eq!(restarted.lineage_secret(one).await.unwrap_err(), Error::Destroyed);
        assert_eq!(restarted.create(one).await.unwrap_err(), Error::Destroyed);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_creator_retries_the_replica_copy_of_a_partly_written_pool_kek() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = PublicationKeyHome::open("domain", primary.clone(), replica.clone()).await.unwrap();
        let kms = Arc::new(CountedKms::new());
        let node = || PoolLineageKms::new(&home, "cell/pool".into(), kms.clone()).unwrap();
        let interrupted = node();
        let path = interrupted.path("cell/pool");
        let primary_only = interrupted.load("cell/pool", true).await.unwrap();
        assert!(replica.get(&path).await.unwrap().is_none());

        let key = Key32::new([2; 32]);
        let successor = node();
        let wrapped = successor.wrap(b"lineage", &key).await.unwrap();
        assert_eq!(replica.get(&path).await.unwrap().unwrap().0, primary_only.wrapped);
        assert_eq!(successor.unwrap(b"lineage", &wrapped).await.unwrap(), key);
        assert_eq!(kms.wraps.load(Ordering::SeqCst), 1);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn legacy_lineage_ciphertext_is_refused_without_a_kms_call() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = PublicationKeyHome::open("domain", primary.clone(), replica.clone()).await.unwrap();
        let kms = Arc::new(CountedKms::new());
        let context = b"rtdb/keyhome/lineage/v1/test";
        let key = Key32::new([9; 32]);
        let legacy = kms.inner.wrap(context, &key).await.unwrap();
        let pooled = PoolLineageKms::new(&home, "cell/pool".into(), kms.clone()).unwrap();
        assert_eq!(pooled.unwrap(context, &legacy).await.unwrap_err(), invalid_lineage_key());
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 0);

        let wrapped = pooled.wrap(context, &key).await.unwrap();
        assert_eq!(pooled.unwrap(context, &wrapped).await.unwrap(), key);
        assert!(pooled.unwrap(b"another lineage", &wrapped).await.is_err());
    }
}
