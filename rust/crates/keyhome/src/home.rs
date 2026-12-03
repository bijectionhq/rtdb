//! Two unversioned buckets holding the same key objects.
//!
//! - The primary decides every conditional write. The secondary follows by revision: each object carries a revision
//!   that only grows, and the secondary takes a write only over a lower revision, so a slow writer never rolls it back
//!   to a key a later puncture removed.
//! - A write or delete is acknowledged only once both buckets acknowledge it. One that fails after the primary took it
//!   is not acknowledged, and its retry finishes it.
//! - A read prefers the primary and falls back to the secondary only while the primary is unreachable.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};

use crate::{Error, KeyBucket, Precondition, Result, Tag, Versioning};

const MAGIC: &[u8; 4] = b"RKH1";
const HEADER: usize = MAGIC.len() + 8;

pub struct KeyHome {
    domain: String,
    prefix: String,
    primary: Arc<dyn KeyBucket>,
    secondary: Arc<dyn KeyBucket>,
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

fn unwrap_envelope(bytes: &Bytes) -> Result<(u64, Bytes)> {
    if bytes.len() < HEADER || &bytes[..MAGIC.len()] != MAGIC {
        return Err(Error::Corrupt("a key object lacks its envelope".into()));
    }
    let revision = u64::from_be_bytes(bytes[MAGIC.len()..HEADER].try_into().expect("eight bytes"));
    Ok((revision, bytes.slice(HEADER..)))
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
        Ok(Self { domain: domain.to_owned(), prefix: format!("keys/{domain}/"), primary, secondary })
    }

    /// The domain, or the cell, whose keys this home keeps.
    pub fn domain(&self) -> &str { &self.domain }

    fn path(&self, relative: &str) -> String { format!("{}{relative}", self.prefix) }

    pub(crate) async fn read(&self, relative: &str) -> Result<Option<Stored>> {
        let path = self.path(relative);
        let found = match self.primary.get(&path).await {
            Ok(found) => found,
            Err(Error::Unavailable(_)) => self.secondary.get(&path).await?,
            Err(error) => return Err(error),
        };
        found.map(|(bytes, tag)| {
            let (revision, payload) = unwrap_envelope(&bytes)?;
            Ok(Stored { payload, revision, tag })
        }).transpose()
    }

    /// Writes `payload` over `current` (`None`: only where nothing is stored), in both buckets.
    pub(crate) async fn write(&self, relative: &str, current: Option<&Stored>, payload: &[u8]) -> Result<()> {
        let path = self.path(relative);
        let revision = current.map_or(1, |current| current.revision + 1);
        let condition = match current {
            None => Precondition::Absent,
            Some(current) => Precondition::Matches(current.tag.clone()),
        };
        let bytes = envelope(revision, payload);
        self.primary.put(&path, bytes.clone(), Some(condition)).await?;
        self.follow(&path, revision, bytes).await
    }

    /// Brings the secondary up to `revision`, unless it already holds that revision or a later one.
    async fn follow(&self, path: &str, revision: u64, bytes: Bytes) -> Result<()> {
        for _ in 0..crate::keyring::RETRIES {
            let condition = match self.secondary.get(path).await? {
                None => Precondition::Absent,
                Some((held, tag)) => {
                    if unwrap_envelope(&held).is_ok_and(|(held, _)| held >= revision) { return Ok(()); }
                    Precondition::Matches(tag)
                }
            };
            match self.secondary.put(path, bytes.clone(), Some(condition)).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(Error::Busy(format!("the secondary key-home bucket kept changing under {path}")))
    }

    /// Deletes `relative` from both buckets.
    pub(crate) async fn delete(&self, relative: &str) -> Result<()> {
        let path = self.path(relative);
        self.primary.delete(&path).await?;
        self.secondary.delete(&path).await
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
    async fn a_write_and_a_delete_reach_both_buckets_and_a_stale_writer_never_rolls_the_secondary_back() {
        let (primary, secondary) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = KeyHome::open("d", primary.clone(), secondary.clone()).await.unwrap();
        home.write("k", None, b"one").await.unwrap();
        let first = home.read("k").await.unwrap().unwrap();
        home.write("k", Some(&first), b"two").await.unwrap();
        assert_eq!(secondary.paths(), ["keys/d/k"]);
        home.follow("keys/d/k", first.revision, envelope(first.revision, b"one")).await.unwrap();
        let (held, _) = secondary.get("keys/d/k").await.unwrap().unwrap();
        assert_eq!(&unwrap_envelope(&held).unwrap().1[..], b"two", "the later revision stays");
        assert!(matches!(home.write("k", Some(&first), b"stale").await, Err(Error::Conflict)));
        home.delete("k").await.unwrap();
        assert!(primary.paths().is_empty() && secondary.paths().is_empty());
    }
}
