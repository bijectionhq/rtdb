use std::{convert::Infallible, sync::Arc, time::Duration};

use futures::future::BoxFuture;
use {keyhome::{Change, Error, Held, Kms, Result}, bijection_effects::Key32, crate::keyrings::{KeyLeaseTime, L_KEY}};
use rtdb_crypto::symmetric::HmacSha256;
use rtdb_effects::plan::{drive, lent};

use crate::{
    kek_run::{self, Ask, Leased, Told},
    key_state::KeyState,
    keyrings::{LineageSecrets, PublicationKeyHome, held_state, leases::{Leases, Slot}},
    names::directory::LINEAGE_KEKS,
};
use zeroize::Zeroizing;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope;
#[allow(clippy::indexing_slicing, reason = "The name scan proves every byte access in bounds.")]
#[path = "pool_lineage_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_lineage_step;

use envelope::Envelope;

/// Locally wraps a family's independently destroyable key under its birth pool's KEK.
/// Each KEK is leased for at most L_KEY by this node. The key home's lineage leases still bound use of the family key.
pub struct PoolLineageKms {
    home: Arc<PublicationKeyHome>,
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

/// The calls of [`kek_run`] for the key of one pool, and what they found.
struct KekPort<'a> {
    kms: &'a PoolLineageKms,
    slot: &'a Slot<'a, String, HeldKek>,
    path: String,
    context: Vec<u8>,
    /// The end of the lease under which `key` was held, or of the one that begins with this search.
    until: Duration,
    stored: Option<keyhome::StoredKey<'a>>,
    key: Option<Key32>,
}

impl KekPort<'_> {
    fn lease(&mut self) -> Told<Error> {
        self.until = self.kms.keks.now().saturating_add(L_KEY);
        let Some((held, deadline)) = self.slot.live() else { return Told::Leased(Leased::Nothing) };
        self.until = deadline;
        let (key, leased) = match held {
            HeldKek::Read(key) => (key, Leased::Read),
            HeldKek::Settled(key) => (key, Leased::Settled),
        };
        self.key = Some(key);
        Told::Leased(leased)
    }

    async fn offer(&mut self) -> Result<Told<Error>> {
        let PoolLineageKms { home, kms, .. } = self.kms;
        let key = home.storage().runtime().entropy.as_ref().draw_key().map_err(|_| keyhome::Error::Unavailable("key entropy unavailable".into()))?;
        let wrapped = kms.wrap(&self.context, &key).await?;
        let settled = home.storage().commit(&self.path, Change::Create(&wrapped)).await?;
        let (slot, own) = (held_state(&settled.held), settled.won);
        if let Held::Live(stored) = settled.held { self.stored = Some(stored); }
        self.key = pool_lineage_step::offered_key(own, key);
        Ok(Told::Offered { slot, own })
    }

    async fn open_key(&mut self) -> Result<Told<Error>> {
        if self.key.is_none() {
            let Some(stored) = self.stored.take() else { return Ok(Told::Slot(KeyState::Absent)) };
            self.key = Some(self.kms.kms.unwrap(&self.context, stored.payload()).await?);
        }
        Ok(Told::Done)
    }

    fn keep(&self, settled: bool) -> Told<Error> {
        Told::Kept(self.key.clone().is_some_and(|key| {
            self.slot.store(if settled { HeldKek::Settled(key) } else { HeldKek::Read(key) }, self.until)
        }))
    }

    async fn read(&mut self) -> Result<Told<Error>> {
        self.stored = self.kms.home.storage().read(&self.path).await?;
        Ok(Told::Slot(if self.stored.is_some() { KeyState::Live } else { KeyState::Absent }))
    }

    async fn settle(&mut self) -> Result<Told<Error>> {
        let held = self.kms.home.standing(&self.path).await?;
        let slot = held_state(&held);
        if let Held::Live(stored) = held { self.stored = Some(stored); }
        Ok(Told::Slot(slot))
    }

    async fn answer(&mut self, ask: Ask) -> Result<Told<Error>> {
        use kek_run::Port;
        match kek_run::port(ask) {
            Port::Lease => Ok(self.lease()),
            Port::Keep(settled) => Ok(self.keep(settled)),
            Port::Remote(call) => self.remote(call).await,
        }
    }

    async fn remote(&mut self, call: kek_run::Remote) -> Result<Told<Error>> {
        use kek_run::Remote;
        match call {
            Remote::Read => self.read().await,
            Remote::Settle => self.settle().await,
            Remote::Offer => self.offer().await,
            Remote::Open => self.open_key().await,
        }
    }
}

impl PoolLineageKms {
    pub fn open(home: Arc<PublicationKeyHome>, pool: String, kms: Arc<dyn Kms>, clock: Arc<dyn KeyLeaseTime>) -> Result<Arc<LineageSecrets>> {
        let wrapping = Self::new(Arc::clone(&home), pool, kms, Arc::clone(&clock))?;
        Ok(Arc::new(LineageSecrets::with_clock(home, Arc::new(wrapping), clock)))
    }

    fn new(home: Arc<PublicationKeyHome>, pool: String, kms: Arc<dyn Kms>, clock: Arc<dyn KeyLeaseTime>) -> Result<Self> {
        if !valid_pool(&pool) {
            return Err(Error::Invalid("A lineage KEK needs a cell and pool name".into()));
        }
        let keks = Leases::new(clock, home.storage().runtime().monotonic.clone());
        Ok(Self { home, pool, kms, keks })
    }

    fn context(&self, path: &str) -> Vec<u8> {
        format!("rtdb/keyhome/pool-lineage-kek/v1\0keys/{}/{path}", self.home.storage().scope()).into_bytes()
    }

    async fn kek(&self, pool: &str, use_: KekUse) -> Result<Key32> {
        let slot = self.keks.slot(pool.to_owned());
        let _guard = slot.lock().await;
        let path = format!("{LINEAGE_KEKS}/{pool}");
        let context = self.context(&path);
        let port = KekPort { kms: self, slot: &slot, path, context, until: Duration::ZERO, stored: None, key: None };
        let first = kek_run::begin(matches!(use_, KekUse::Seal));
        let Ok((end, port)) = drive(lent(first, port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            kek_run::Refusal::Failed(error) => error,
            kek_run::Refusal::Missing => missing_kek(),
            kek_run::Refusal::Destroyed => Error::Punctured,
            kek_run::Refusal::Late => Error::Busy("pool lineage KEK lease elapsed during unwrap".into()),
            kek_run::Refusal::Stray => unordered(),
        })?;
        port.key.ok_or_else(unordered)
    }
}

fn valid_pool(pool: &str) -> bool {
    if !pool_lineage_step::pool_length(pool.len()) { return false; }
    pool.split_once('/').is_some_and(|(cell, name)| {
        pool_lineage_step::valid_pair(cell.as_bytes(), name.as_bytes())
    })
}

fn unordered() -> Error { Error::Invalid("a step on a pool's lineage key got the answer of another step".into()) }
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

/// The pool that `wrapped` names, and the parts of the envelope.
fn decode(wrapped: &[u8]) -> Result<(&str, Envelope<'_>)> {
    let parts = envelope::read(wrapped).ok_or_else(invalid_lineage_key)?;
    let pool = std::str::from_utf8(parts.pool).map_err(|_| invalid_lineage_key())?;
    if !valid_pool(pool) { return Err(invalid_lineage_key()); }
    Ok((pool, parts))
}

impl Kms for PoolLineageKms {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let held = self.kek(&self.pool, KekUse::Seal).await?;
            let mut wrapped = envelope::header(self.pool.as_bytes())
                .ok_or_else(|| Error::Invalid("A lineage KEK needs a cell and pool name".into()))?;
            let aad = [context, &wrapped].concat();
            let sealed = keyhome::seal(&wrapping_key(&held, context), &aad, key.as_bytes(), self.home.storage().runtime().entropy.as_ref())?;
            wrapped.extend_from_slice(&sealed);
            Ok(wrapped)
        })
    }

    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
        Box::pin(async move {
            let (pool, Envelope { header, sealed, .. }) = decode(wrapped)?;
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
    use {bijection_object_store::{Bucket, RegisterError, Condition, BucketEntries, Objects, BucketListPage, Tag, Versioning}, keyhome::{MemoryKeyBucket, MemoryKms}};
    use crate::names::LineageId;

    use super::*;

    #[test]
    fn a_pool_path_has_exactly_two_bounded_ascii_components() {
        let longest = "z".repeat(63);
        assert!(valid_pool(&format!("{longest}/{longest}")));
        assert!(valid_pool("a/0-9"));
        assert!(!valid_pool(&format!("{longest}z/a")));
        for invalid in ["/ab", "ab/", "a/b/c", "A/b", "a/é", "a/b_c"] {
            assert!(!valid_pool(invalid));
        }
    }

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

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> {
            self.bucket.list(prefix)
        }

        fn list_page<'a>(
            &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
        ) -> BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
            self.bucket.list_page(prefix, after, limit)
        }
    }

    #[tokio::test]
    async fn a_lineage_kek_read_uses_the_replica_on_busy_and_propagates_a_definite_refusal() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let home = Arc::new(PublicationKeyHome::open("domain", primary, replica.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let key = Key32::new([2; 32]);
        let writer = PoolLineageKms::new(home.clone(), "cell/pool".into(), kms.clone(), crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap();
        let wrapped = writer.wrap(b"lineage", &key).await.unwrap();
        let busy = Arc::new(FaultedBucket {
            bucket: Arc::new(MemoryKeyBucket::new("primary")), refuse_get: Some(RegisterError::Busy), refuse_put: None,
        });
        let home = Arc::new(PublicationKeyHome::open("domain", busy, replica.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let reader = PoolLineageKms::new(home.clone(), "cell/pool".into(), kms.clone(), crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap();
        assert!(matches!(reader.wrap(b"lineage", &key).await, Err(Error::Busy(_))));
        assert_eq!(reader.unwrap(b"lineage", &wrapped).await.unwrap(), key);

        let denied = Arc::new(FaultedBucket {
            bucket: Arc::new(MemoryKeyBucket::new("primary")),
            refuse_get: Some(RegisterError::denied(bijection_object_store::ObjectOperation::Get, "lineage key")),
            refuse_put: None,
        });
        let home = Arc::new(PublicationKeyHome::open("domain", denied, replica, keyhome::KeyRuntime::host()).await.unwrap());
        let reader = PoolLineageKms::new(home.clone(), "cell/pool".into(), kms, crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap();
        assert_eq!(reader.unwrap(b"lineage", &wrapped).await.unwrap_err(), Error::Denied { operation: bijection_object_store::ObjectOperation::Get, object: "lineage key".into() });
    }

    #[tokio::test]
    async fn failover_unwraps_once_per_birth_pool_and_preserves_lineage_destruction() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = Arc::new(PublicationKeyHome::open("domain", primary.clone(), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(CountedKms::new());
        let node = |pool: &str| Arc::new(PoolLineageKms::new(home.clone(), pool.into(), kms.clone(), crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap());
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
    async fn a_pool_kek_made_while_the_recovery_region_refuses_writes_follows_the_primary_later() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let unavailable = Arc::new(FaultedBucket {
            bucket: Arc::clone(&replica), refuse_get: None, refuse_put: Some(RegisterError::Busy),
        });
        let home = Arc::new(PublicationKeyHome::open("domain", primary.clone(), unavailable, keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(CountedKms::new());
        let creator = PoolLineageKms::new(home.clone(), "cell/pool".into(), kms.clone(), crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap();
        let path = "keys/domain/lineage-kek/cell/pool";
        let key = Key32::new([2; 32]);
        let during = creator.wrap(b"lineage", &key).await.unwrap();
        let primary_copy = primary.get(path).await.unwrap().expect("the creator wrote the primary").0;
        assert!(replica.get(path).await.unwrap().is_none());

        let home = Arc::new(PublicationKeyHome::open("domain", primary.clone(), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let successor = PoolLineageKms::new(home.clone(), "cell/pool".into(), kms.clone(), crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap();
        let wrapped = successor.wrap(b"lineage", &key).await.unwrap();
        assert_eq!(replica.get(path).await.unwrap().unwrap().0, primary_copy);
        for wrapped in [during, wrapped] { assert_eq!(successor.unwrap(b"lineage", &wrapped).await.unwrap(), key); }
        assert_eq!(kms.wraps.load(Ordering::SeqCst), 1);
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn legacy_lineage_ciphertext_is_refused_without_a_kms_call() {
        let primary: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("primary"));
        let replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new("replica"));
        let home = Arc::new(PublicationKeyHome::open("domain", primary.clone(), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(CountedKms::new());
        let context = b"rtdb/keyhome/lineage/v1/test";
        let key = Key32::new([9; 32]);
        let legacy = kms.inner.wrap(context, &key).await.unwrap();
        let pooled = PoolLineageKms::new(home.clone(), "cell/pool".into(), kms.clone(), crate::keyrings::key_lease_time(&keyhome::KeyRuntime::host())).unwrap();
        assert_eq!(pooled.unwrap(context, &legacy).await.unwrap_err(), invalid_lineage_key());
        assert_eq!(kms.unwraps.load(Ordering::SeqCst), 0);

        let wrapped = pooled.wrap(context, &key).await.unwrap();
        assert_eq!(pooled.unwrap(context, &wrapped).await.unwrap(), key);
        assert!(pooled.unwrap(b"another lineage", &wrapped).await.is_err());
    }
}
