use std::{fs::File, io::Read, ops::Range, path::Path};

use async_trait::async_trait;
use bytes::Bytes;

use rtdb_value::position::PhysicalObjectPublication;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

/// What a write requires of the object its key holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    /// The key holds no object: a claim, which a second writer loses even with the same bytes.
    Absent,
    /// The key holds no object or exactly these bytes: an immutable publication, which a retry repeats.
    AbsentOrIdentical,
    /// Replaces the value identified by a tag from this store and key.
    Matches(Tag),
}

/// A provider's conditional-write token, with the physical publication receipt when available.
#[derive(Clone, Debug)]
pub struct Tag {
    entity_tag: Option<String>,
    generation: Option<String>,
    publication: Option<PhysicalObjectPublication>,
}

impl PartialEq for Tag {
    fn eq(&self, other: &Self) -> bool {
        self.entity_tag == other.entity_tag && self.generation == other.generation
    }
}

impl Eq for Tag {}

impl Tag {
    pub fn new(entity_tag: String) -> Self {
        Self { entity_tag: Some(entity_tag), generation: None, publication: None }
    }

    pub fn provider(entity_tag: Option<String>, generation: Option<String>) -> Option<Self> {
        (entity_tag.is_some() || generation.is_some())
            .then_some(Self { entity_tag, generation, publication: None })
    }

    pub fn content(bytes: &[u8]) -> Self {
        Self::new(rtdb_value::ordered_hex::hex_bytes(&sha256(bytes)))
    }

    pub fn entity_tag(&self) -> Option<&str> { self.entity_tag.as_deref() }
    pub fn generation(&self) -> Option<&str> { self.generation.as_deref() }

    pub fn with_publication(mut self, publication: Option<PhysicalObjectPublication>) -> Self {
        self.publication = publication;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutOutcome {
    Applied(Tag),
    Conflict,
}

/// Result of a store deletion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteOutcome {
    Deleted,
    Absent,
}

impl PutOutcome {
    pub fn applied(self) -> Option<Tag> {
        match self {
            Self::Applied(tag) => Some(tag),
            Self::Conflict => None,
        }
    }

    pub fn publication(self, key: &ObjectKey) -> Result<Option<PhysicalObjectPublication>> {
        self.applied().map(|tag| tag.publication).ok_or_else(|| Error::ConflictingObject(key.to_string()))
    }
}

pub enum TaggedRead {
    Missing,
    Unchanged,
    Changed(Bytes, Tag),
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut digest = [0; 32];
    digest.copy_from_slice(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    digest
}

/// What a catalog records of a published object: the digest of its bytes as stored and, where it records it, its
/// plaintext length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpectedObject {
    pub sha256: [u8; 32],
    pub length: Option<u64>,
}

pub fn digest_mismatch(key: &ObjectKey) -> Error {
    Error::CorruptUnit { key: key.to_string(), reason: "the object does not match the digest its reader expects".into() }
}

pub fn file_sha256(path: &Path) -> Result<([u8; 32], u64)> {
    let mut file = File::open(path).map_err(|error| Error::io(path, error))?;
    reader_sha256(&mut file, path)
}

pub fn reader_sha256(file: &mut impl Read, path: &Path) -> Result<([u8; 32], u64)> {
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buffer = vec![0; 1 << 20];
    let mut length = 0;
    loop {
        let read = file.read(&mut buffer).map_err(|error| Error::io(path, error))?;
        if read == 0 { break; }
        context.update(&buffer[..read]);
        length += read as u64;
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(context.finish().as_ref());
    Ok((digest, length))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredObject {
    pub key: ObjectKey,
    pub size: u64,
}

pub fn strong_entity_tag(tag: &str) -> bool {
    tag.strip_prefix('"').and_then(|tag| tag.strip_suffix('"')).is_some_and(|value| {
        !value.is_empty() && value != "*"
            && value.bytes().all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'"' | b'\\' | b','))
    })
}

/// Metadata or bytes and the physical version named by the same provider response.
pub struct ObjectObservation<T> {
    pub value: T,
    pub version: Option<rtdb_value::position::PhysicalObjectVersion>,
}

/// Reads the provider's current hold on a specific physical version.
#[async_trait]
pub trait ObjectVersionHold: Send + Sync {
    async fn require_held(&self, key: &ObjectKey, version: &rtdb_value::position::PhysicalObjectVersion)
        -> rtdb_value::error::Result<()>;

    /// Observes length, physical version and active hold in the same provider response.
    async fn observe_held_current(&self, key: &ObjectKey)
        -> rtdb_value::error::Result<(u64, rtdb_value::position::PhysicalObjectVersion)>;
}

#[derive(Clone, Debug)]
pub struct FrameRange {
    pub range: Range<u64>,
    pub digest: [u8; 32],
}

/// One read of an object's bytes, and the tiers it may be served from.
/// A cached read may be served by any tier the store reads through; a fresh read bypasses every node-local cache and
/// leaves no durable copy behind. A digest check names a cached read: a fresh read has no copy to doubt.
#[derive(Clone, Debug)]
pub enum ObjectRead<'a> {
    /// The whole object, cached.
    Whole,
    /// The whole object, cached, whose bytes as this store returns them hash to the digest.
    /// A store that reads through a cache discards a cached or peer-served copy that does not match and reads the
    /// provider; only a read that names its digest may be served by a peer.
    Expecting(&'a [u8; 32]),
    /// The whole object, cached, whose bytes as stored, before any opening, hash to the digest a catalog entry records.
    /// A store that reads through tiers checks the stored bytes before it opens them, wherever they come from, and drops
    /// a copy that does not match for the next tier; a store that checks nothing says why at its `read_object`.
    Sealed(&'a ExpectedObject),
    /// Exactly the half-open byte range, cached; an unavailable range is an error.
    Range(Range<u64>),
    /// The whole object, without creating or trusting a node-local durable cache copy.
    /// A wrapper forwards it across any cache boundary.
    Fresh,
    /// A fresh read of an immutable object that must be exactly `length` bytes.
    /// Providers with response metadata can validate the size and read the body in one operation.
    FreshExact(usize),
}

/// A read whose response names the physical version that supplied its bytes.
#[derive(Clone, Debug)]
pub enum ObservedRead {
    /// Exactly the expected full object length.
    Exact(usize),
    /// Exactly the half-open range.
    Range(Range<u64>),
}

pub fn wrong_size(key: &ObjectKey, length: usize) -> Error {
    Error::ImmutableLength { key: key.to_string(), length }
}

#[cfg(test)]
mod tests {
    use super::DeleteOutcome;

    #[test]
    fn delete_outcome_distinguishes_deleted_from_absent() {
        assert_ne!(DeleteOutcome::Deleted, DeleteOutcome::Absent);
        assert_eq!(DeleteOutcome::Deleted, DeleteOutcome::Deleted);
        assert_eq!(DeleteOutcome::Absent, DeleteOutcome::Absent);
    }
}
