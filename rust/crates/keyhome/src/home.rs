//! Two unversioned buckets holding the same key objects.
//!
//! - The primary decides every conditional write. The secondary follows by revision: each object carries a revision
//!   that only grows, and the secondary takes a write only over a lower revision, so a slow writer never rolls it back
//!   to a key a later puncture removed.
//! - A write or tombstone is acknowledged only once both buckets acknowledge it. One that fails after the primary took
//!   it is not acknowledged, and its retry finishes it.
//! - Nothing is ever deleted: a tombstone overwrites the key material and stays, so a name once retired is never
//!   created again. It carries the highest revision, so no write can follow it into the secondary.
//! - A read prefers the primary and falls back to the secondary only while the primary is unreachable. It never
//!   repairs the secondary, so a valid primary copy is served whatever the secondary holds.
//! - A corrupt secondary copy is replaced by a conditional overwrite, which IAM grants a role only on keyrings, custody
//!   keys and, for keepers, epoch keys. Elsewhere, a lineage key for one, the repair is refused and stays with an
//!   operator: it is logged and counted as `keyhome_secondary_repair_stuck_total`, and the write that found it fails.

use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use bytes::{BufMut, Bytes, BytesMut};

use crate::{Error, KeyBucket, Precondition, Result, Tag, Versioning};

const MAGIC: &[u8; 4] = b"RKH1";
const TOMBSTONE: &[u8; 4] = b"RKX1";
const HEADER: usize = MAGIC.len() + 8;

pub struct KeyHome {
    domain: String,
    prefix: String,
    primary: Arc<dyn KeyBucket>,
    secondary: Arc<dyn KeyBucket>,
    /// How many repairs of a corrupt secondary copy the secondary refused.
    stuck_repairs: AtomicU64,
}

/// A key object as the primary holds it: its payload, its revision, and the tag a conditional write names.
#[derive(Clone, Debug)]
pub(crate) struct Stored {
    pub(crate) payload: Bytes,
    pub(crate) revision: u64,
    pub(crate) tag: Tag,
}

fn envelope(revision: u64, payload: &[u8]) -> Bytes {
    let mut bytes = BytesMut::with_capacity(HEADER + payload.len());
    bytes.put_slice(MAGIC);
    bytes.put_u64(revision);
    bytes.put_slice(payload);
    bytes.freeze()
}

fn tombstone() -> Bytes {
    let mut bytes = BytesMut::with_capacity(HEADER);
    bytes.put_slice(TOMBSTONE);
    bytes.put_u64(u64::MAX);
    bytes.freeze()
}

/// A stored object's revision and payload, or `None` for a tombstone.
fn unwrap_envelope(bytes: &Bytes) -> Result<(u64, Option<Bytes>)> {
    if bytes.len() < HEADER {
        return Err(Error::Corrupt("a key object lacks its envelope".into()));
    }
    let revision = u64::from_be_bytes(bytes[MAGIC.len()..HEADER].try_into().expect("eight bytes"));
    match &bytes[..MAGIC.len()] {
        magic if magic == MAGIC && revision < u64::MAX => Ok((revision, Some(bytes.slice(HEADER..)))),
        magic if magic == TOMBSTONE && revision == u64::MAX && bytes.len() == HEADER => Ok((revision, None)),
        _ => Err(Error::Corrupt("a key object lacks its envelope".into())),
    }
}

impl KeyHome {
    /// The key home of `domain` over `primary` and `secondary`, two distinct buckets that keep no versions.
    pub async fn open(domain: &str, primary: Arc<dyn KeyBucket>, secondary: Arc<dyn KeyBucket>) -> Result<Self> {
        if domain.is_empty() || domain.contains('/') {
            return Err(Error::Invalid(format!("the key-home domain {domain:?} is not one path segment")));
        }
        if primary.name() == secondary.name() {
            return Err(Error::Invalid("the key home needs two distinct buckets".into()));
        }
        for bucket in [&primary, &secondary] {
            if bucket.versioning().await? == Versioning::Versioned {
                return Err(Error::Versioned(bucket.name().to_owned()));
            }
        }
        Ok(Self { domain: domain.to_owned(), prefix: format!("keys/{domain}/"), primary, secondary, stuck_repairs: AtomicU64::new(0) })
    }

    /// The domain, or the cell, whose keys this home keeps.
    pub fn domain(&self) -> &str { &self.domain }

    /// How many repairs of a corrupt secondary copy the secondary has refused since this home opened.
    pub fn stuck_secondary_repairs(&self) -> u64 { self.stuck_repairs.load(Ordering::Relaxed) }

    fn path(&self, relative: &str) -> String { format!("{}{relative}", self.prefix) }

    /// The object at `relative`, or [`Error::Punctured`] where a tombstone retired it.
    pub(crate) async fn read(&self, relative: &str) -> Result<Option<Stored>> {
        let path = self.path(relative);
        let found = match self.primary.get(&path).await {
            Ok(found) => found,
            Err(Error::Unavailable(_)) => self.secondary.get(&path).await?,
            Err(error) => return Err(error),
        };
        let Some((bytes, tag)) = found else { return Ok(None) };
        match unwrap_envelope(&bytes)? {
            (revision, Some(payload)) => Ok(Some(Stored { payload, revision, tag })),
            (_, None) => Err(Error::Punctured),
        }
    }

    /// Writes `payload` over `current` (`None`: only where nothing is stored), in both buckets. A write that loses to a
    /// tombstone refuses [`Error::Punctured`].
    pub(crate) async fn write(&self, relative: &str, current: Option<&Stored>, payload: &[u8]) -> Result<()> {
        let path = self.path(relative);
        let revision = current.map_or(1, |current| current.revision + 1);
        let condition = match current {
            None => Precondition::Absent,
            Some(current) => Precondition::Matches(current.tag.clone()),
        };
        let bytes = envelope(revision, payload);
        match self.primary.put(&path, bytes.clone(), Some(condition)).await {
            Ok(_) => {}
            Err(Error::Conflict) => {
                self.read(relative).await?;
                return Err(Error::Conflict);
            }
            Err(error) => return Err(error),
        }
        self.follow(&path, revision, bytes).await
    }

    /// Brings the secondary up to `revision`, unless it already holds that revision or a later one.
    async fn follow(&self, path: &str, revision: u64, bytes: Bytes) -> Result<()> {
        for _ in 0..crate::keyring::RETRIES {
            let (condition, corrupt) = match self.secondary.get(path).await? {
                None => (Precondition::Absent, false),
                Some((held, tag)) => match unwrap_envelope(&held) {
                    Ok((held, _)) if held >= revision => return Ok(()),
                    Ok(_) => (Precondition::Matches(tag), false),
                    // A corrupt secondary copy is replaced rather than trusted.
                    Err(_) => (Precondition::Matches(tag), true),
                },
            };
            match self.secondary.put(path, bytes.clone(), Some(condition)).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(error) => {
                    if corrupt {
                        self.stuck_repairs.fetch_add(1, Ordering::Relaxed);
                        tracing::error!(metric = "keyhome_secondary_repair_stuck_total", path, %error,
                            "The secondary key-home bucket refused the repair of its corrupt copy; an operator must replace it");
                    }
                    return Err(error);
                }
            }
        }
        Err(Error::Busy(format!("the secondary key-home bucket kept changing under {path}")))
    }

    /// Destroys `relative` in both buckets by a plain delete, primary first; a missing object is destroyed already.
    /// Unlike a tombstone it leaves nothing that keeps the name from being created again, so its caller guards that.
    pub(crate) async fn delete(&self, relative: &str) -> Result<()> {
        let path = self.path(relative);
        self.primary.delete(&path).await?;
        self.secondary.delete(&path).await
    }

    /// Retires `relative` in both buckets: its key material is overwritten, and no later write or create succeeds.
    /// Retiring a retired object succeeds.
    pub(crate) async fn tombstone(&self, relative: &str) -> Result<()> {
        let path = self.path(relative);
        for _ in 0..crate::keyring::RETRIES {
            let condition = match self.primary.get(&path).await? {
                None => Precondition::Absent,
                Some((held, tag)) => match unwrap_envelope(&held) {
                    Ok((_, None)) => return self.follow(&path, u64::MAX, tombstone()).await,
                    _ => Precondition::Matches(tag),
                },
            };
            match self.primary.put(&path, tombstone(), Some(condition)).await {
                Ok(_) => return self.follow(&path, u64::MAX, tombstone()).await,
                Err(Error::Conflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(Error::Busy(format!("{path} kept changing while it was retired")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryKeyBucket;

    #[tokio::test]
    async fn the_key_home_refuses_a_versioned_bucket_and_a_single_bucket_twice() {
        let versioned: Arc<dyn KeyBucket> = Arc::new(MemoryKeyBucket::with_versioning("b", Versioning::Versioned));
        let plain: Arc<dyn KeyBucket> = Arc::new(MemoryKeyBucket::new("a"));
        assert!(matches!(KeyHome::open("d", Arc::clone(&plain), versioned).await, Err(Error::Versioned(name)) if name == "b"));
        assert!(matches!(KeyHome::open("d", Arc::clone(&plain), Arc::clone(&plain)).await, Err(Error::Invalid(_))));
    }

    #[tokio::test]
    async fn a_write_reaches_both_buckets_and_a_stale_writer_never_rolls_the_secondary_back() {
        let (primary, secondary) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = KeyHome::open("d", primary.clone(), secondary.clone()).await.unwrap();
        home.write("k", None, b"one").await.unwrap();
        let first = home.read("k").await.unwrap().unwrap();
        home.write("k", Some(&first), b"two").await.unwrap();
        assert_eq!(secondary.paths(), ["keys/d/k"]);
        home.follow("keys/d/k", first.revision, envelope(first.revision, b"one")).await.unwrap();
        let (held, _) = secondary.get("keys/d/k").await.unwrap().unwrap();
        assert_eq!(&unwrap_envelope(&held).unwrap().1.unwrap()[..], b"two", "the later revision stays");
        assert!(matches!(home.write("k", Some(&first), b"stale").await, Err(Error::Conflict)));
    }

    /// A secondary that refuses every overwrite, as IAM refuses If-Match outside the paths it grants it on.
    struct NoOverwrite(MemoryKeyBucket);

    impl KeyBucket for NoOverwrite {
        fn name(&self) -> &str { self.0.name() }
        fn versioning(&self) -> futures::future::BoxFuture<'_, Result<Versioning>> { self.0.versioning() }
        fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, Result<Option<(Bytes, Tag)>>> { self.0.get(path) }
        fn put<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Option<Precondition>) -> futures::future::BoxFuture<'a, Result<Tag>> {
            match condition {
                Some(Precondition::Matches(_)) => Box::pin(async { Err(Error::Unavailable("AccessDenied".into())) }),
                condition => self.0.put(path, bytes, condition),
            }
        }
    }

    #[tokio::test]
    async fn a_refused_repair_of_a_corrupt_secondary_is_counted_and_the_valid_primary_is_still_read() {
        let primary = Arc::new(MemoryKeyBucket::new("a"));
        let secondary = Arc::new(NoOverwrite(MemoryKeyBucket::new("b")));
        secondary.0.put("keys/d/k", Bytes::from_static(b"garbage"), None).await.unwrap();
        let home = KeyHome::open("d", primary.clone(), secondary.clone()).await.unwrap();
        assert!(home.write("k", None, b"key").await.is_err(), "the write that finds the corrupt copy is not acknowledged");
        assert_eq!(home.stuck_secondary_repairs(), 1);
        let read = home.read("k").await.unwrap().expect("the primary took the write");
        assert_eq!(&read.payload[..], b"key", "a stuck repair never fails a read of the valid primary");
    }

    #[tokio::test]
    async fn a_tombstone_overwrites_the_key_in_both_buckets_and_nothing_writes_over_it() {
        let (primary, secondary) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = KeyHome::open("d", primary.clone(), secondary.clone()).await.unwrap();
        home.write("k", None, b"key").await.unwrap();
        let live = home.read("k").await.unwrap().unwrap();
        home.tombstone("k").await.unwrap();
        home.tombstone("k").await.unwrap();
        for bucket in [&primary, &secondary] {
            let (held, _) = bucket.get("keys/d/k").await.unwrap().unwrap();
            assert_eq!(held, tombstone(), "{}", bucket.name());
        }
        assert!(matches!(home.read("k").await, Err(Error::Punctured)));
        assert!(matches!(home.write("k", None, b"again").await, Err(Error::Punctured)));
        assert!(matches!(home.write("k", Some(&live), b"again").await, Err(Error::Punctured)));
        home.follow("keys/d/k", live.revision + 1, envelope(live.revision + 1, b"late")).await.unwrap();
        assert_eq!(secondary.get("keys/d/k").await.unwrap().unwrap().0, tombstone(), "a late follower cannot revive it");
        home.tombstone("never-written").await.unwrap();
        assert!(matches!(home.read("never-written").await, Err(Error::Punctured)));
    }
}
