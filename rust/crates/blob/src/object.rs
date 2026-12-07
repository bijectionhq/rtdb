use std::{fs::File, io::Read, ops::Range, path::{Path, PathBuf}};

use bytes::Bytes;
use rtdb_value::{position::PhysicalObjectVersion, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    key::ObjectKey,
    namespace::NamespaceId,
};

/// A provider's conditional-write token (ETag or generation).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Tag {
    entity_tag: Option<String>,
    generation: Option<String>,
}

impl Tag {
    pub fn new(entity_tag: impl Into<String>) -> Self {
        Self { entity_tag: Some(entity_tag.into()), generation: None }
    }

    pub fn provider(entity_tag: Option<String>, generation: Option<String>) -> Option<Self> {
        (entity_tag.is_some() || generation.is_some()).then_some(Self { entity_tag, generation })
    }

    pub fn content(bytes: &[u8]) -> Self {
        Self::new(rtdb_value::ordered_hex::hex_bytes(&sha256(bytes)))
    }

    pub fn entity_tag(&self) -> Option<&str> {
        self.entity_tag.as_deref()
    }

    pub fn generation(&self) -> Option<&str> {
        self.generation.as_deref()
    }
}

/// Metadata observed for a stored blob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobMeta {
    pub key: ObjectKey,
    pub size: u64,
    pub tag: Tag,
    /// Native provider SHA-256 checksum when returned by the provider without reading the body.
    pub sha256: Option<[u8; 32]>,
    pub version: Option<PhysicalObjectVersion>,
}

/// Outcome of a create-only write (`BlobStore::create` or `BlobStore::complete`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    Created(Tag),
    Occupied,
}

/// Outcome of a tag-CAS replacement (`BlobStore::replace`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplaceOutcome {
    Replaced(Tag),
    Conflict,
}

/// Opaque continuation token for unordered paged listing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ListContinuation(String);

impl ListContinuation {
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One page of an unordered complete listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    pub entries: Vec<BlobMeta>,
    pub next: Option<ListContinuation>,
}

/// Source bytes for a staged upload.
#[derive(Clone, Debug)]
pub enum StagePayload {
    Bytes(Bytes),
    File(PathBuf),
}

/// Opaque, namespace-bound fence token minted privately by a provider leaf on `stage`
/// (Pass L §3.1, invariant 8).
/// Generic code treats `opaque` as bytes and never branches on provider names.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadToken {
    namespace: NamespaceId,
    key: ObjectKey,
    opaque: Vec<u8>,
}

impl UploadToken {
    /// Minted by a provider leaf when staging an upload in its probed namespace.
    pub fn mint(namespace: NamespaceId, key: ObjectKey, opaque: Vec<u8>) -> Self {
        Self { namespace, key, opaque }
    }

    pub fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    pub fn opaque(&self) -> &[u8] {
        &self.opaque
    }

    /// Checks that this token was minted by `expected_namespace` before a leaf acts on it.
    pub fn verify_namespace(&self, expected_namespace: &NamespaceId) -> Result<()> {
        if &self.namespace != expected_namespace {
            return Err(Error::ForeignUploadToken {
                token_namespace: self.namespace.to_string(),
                store_namespace: expected_namespace.to_string(),
            });
        }
        Ok(())
    }
}

impl std::fmt::Debug for UploadToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadToken")
            .field("namespace", &self.namespace)
            .field("key", &self.key)
            .field("opaque_len", &self.opaque.len())
            .finish()
    }
}

/// Outcome of an exact all-versions erasure (`RetirementHandle::erase`).
/// A retention hold is a temporal answer, never a missing capability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseOutcome {
    Settled,
    Held { until: Timestamp },
}

/// What a catalog records of a published object: the digest of its stored bytes and optional plaintext length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpectedObject {
    pub sha256: [u8; 32],
    pub length: Option<u64>,
}

/// A frame range within an object for aligned reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameRange {
    pub range: Range<u64>,
    pub ends: Vec<u64>,
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut digest = [0; 32];
    digest.copy_from_slice(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    digest
}

pub fn digest_mismatch(key: &ObjectKey) -> Error {
    Error::CorruptUnit {
        key: key.to_string(),
        reason: "the object does not match the digest its reader expects".into(),
    }
}

pub fn wrong_size(key: &ObjectKey, expected: usize) -> Error {
    Error::ImmutableLength { key: key.to_string(), length: expected }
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
        if read == 0 {
            break;
        }
        context.update(&buffer[..read]);
        length += read as u64;
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(context.finish().as_ref());
    Ok((digest, length))
}

pub fn strong_entity_tag(tag: Option<&str>) -> Option<String> {
    let trimmed = tag?.trim();
    if trimmed.is_empty() || trimmed.starts_with("W/") || trimmed.starts_with("w/") {
        return None;
    }
    Some(trimmed.to_string())
}
