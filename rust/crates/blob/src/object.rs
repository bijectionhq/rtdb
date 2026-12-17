use std::{collections::BTreeSet, fs::File, io::Read, num::NonZeroUsize, path::{Path, PathBuf}};

use bytes::Bytes;
use rtdb_value::{position::PhysicalObjectVersion, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    error::{Error, Result},
    key::ObjectKey,
    namespace::NamespaceId,
};

use logkeeper_proto::Tag;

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

/// Outcome of a single-send conditional tagged delete (`BlobStore::delete_tagged`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteOutcome {
    /// The object matched `tag` and was removed by this call.
    Deleted,
    /// The object was already absent (`404` / `NotFound`); this call removed nothing and cannot
    /// rule out an intervening `tag -> B -> deleted` transition.
    Missing,
    /// Another version occupies the key (`412`); this call removed nothing.
    Conflict,
}

impl DeleteOutcome {
    /// Whether this call itself matched `tag` and removed the object.
    pub fn is_deleted(self) -> bool {
        matches!(self, Self::Deleted)
    }

    /// Whether the key is absent after the call (either deleted by this call or already missing).
    pub fn is_absent(self) -> bool {
        matches!(self, Self::Deleted | Self::Missing)
    }
}

/// Evidence returned by revoking a staged upload (`BlobStore::abort`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortOutcome {
    /// This call revoked the active staged upload; no future `complete` of this token can publish.
    Revoked,
    /// The staged upload had already ended (aborted, expired, or consumed by completion).
    /// Callers settling an upload intent must still inspect the target key to determine whether
    /// completion won before cancellation.
    AlreadyEnded,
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

/// Continuations observed during one complete listing or erasure.
#[derive(Default)]
pub struct ListingCursors {
    seen: BTreeSet<String>,
}

impl ListingCursors {
    pub fn observe(&mut self, next: Option<&ListContinuation>, prefix: Option<&ObjectKey>) -> Result<()> {
        let Some(next) = next else { return Ok(()) };
        if next.as_str().is_empty() || !self.seen.insert(next.as_str().to_owned()) {
            return Err(Error::Remote {
                key: prefix.map_or_else(|| "/".into(), ToString::to_string),
                message: "provider listing returned an empty or repeated continuation".into(),
            });
        }
        Ok(())
    }
}

/// One bounded page of direct child keys.
pub struct ChildRequest {
    pub limit: NonZeroUsize,
    pub cursor: Option<ChildCursor>,
}

impl ChildRequest {
    pub fn provider_page(self, max: NonZeroUsize, key: &ObjectKey) -> Result<(NonZeroUsize, Option<ListContinuation>)> {
        let token = match self.cursor {
            None => None,
            Some(ChildCursor::Provider(token)) => Some(token),
            Some(ChildCursor::Local(_)) => return Err(Error::InvalidKey(key.to_string())),
        };
        Ok((self.limit.min(max), token))
    }
}

/// A continuation carries a provider token or a passive provider-owned cursor.
pub enum ChildCursor {
    Provider(ListContinuation),
    Local(Box<dyn std::any::Any + Send>),
}

impl std::fmt::Debug for ChildCursor {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Provider(token) => out.debug_tuple("Provider").field(token).finish(),
            Self::Local(_) => out.write_str("Local"),
        }
    }
}

#[derive(Debug)]
pub enum ChildTail {
    End,
    More(ChildCursor),
    Unknown,
}

/// Direct child names and the coverage actually supplied by a storage response.
#[derive(Debug)]
pub struct ChildPage<K = ObjectKey> {
    /// Valid supplied names, including any overflow a census can reconcile.
    pub keys: Vec<K>,
    /// Valid immediate subdirectory names reported by a delimiter-based provider.
    pub child_prefixes: Vec<String>,
    pub unreadable: u64,
    /// Whether this response may have omitted an unknown number of names.
    pub missing_names: bool,
    pub tail: ChildTail,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ProviderChild<'a> {
    Object(Option<&'a str>),
    Prefix(Option<&'a str>),
}

impl ChildPage {
    pub fn from_provider_entries<'a>(
        entries: impl IntoIterator<Item = ProviderChild<'a>>,
        prefix: &ObjectKey,
        base: Option<&ObjectKey>,
        physical_prefix: &str,
        limit: NonZeroUsize,
        tail: ChildTail,
        missing_names: bool,
    ) -> Self {
        let directory = format!("{}/", prefix.as_str());
        let mut keys = Vec::new();
        let mut unreadable = 0;
        let mut missing_names = missing_names;
        let mut observed_objects = BTreeSet::new();
        let mut observed_prefixes = BTreeSet::new();
        for (index, entry) in entries.into_iter().enumerate() {
            missing_names |= index >= limit.get();
            match entry {
                ProviderChild::Object(raw) => {
                    if raw.is_some_and(|raw| !observed_objects.insert(raw)) {
                        missing_names = true;
                        continue;
                    }
                    match ObjectKey::from_provider_listing(raw, base, Some(physical_prefix), prefix) {
                        Ok(Some(key)) if key.as_str().strip_prefix(&directory)
                            .is_some_and(|name| !name.contains('/')) => keys.push(key),
                        _ => unreadable += 1,
                    }
                }
                ProviderChild::Prefix(raw) => {
                    let component = raw.and_then(|name| name.strip_prefix(physical_prefix))
                        .and_then(|name| name.strip_suffix('/'));
                    missing_names |= !component.is_some_and(|name| {
                        ObjectKey::valid_component(name) && observed_prefixes.insert(name)
                    });
                }
            }
        }
        let child_prefixes = observed_prefixes.into_iter().map(str::to_owned).collect();
        Self { keys, child_prefixes, unreadable, missing_names, tail }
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

impl StagePayload {
    /// Reads an owned payload for providers whose upload request takes a whole buffer.
    async fn into_bytes(self) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            Self::File(path) => tokio::fs::read(&path).await
                .map(Bytes::from)
                .map_err(|error| Error::io(&path, error)),
        }
    }

    pub async fn into_verified_bytes(self, key: &ObjectKey, expected: ExpectedObject) -> Result<Bytes> {
        let bytes = self.into_bytes().await?;
        expected.check(key, sha256(&bytes), bytes.len() as u64)?;
        Ok(bytes)
    }
}

/// Identity of one upload within a due-armed fork attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ForkUploadId(pub uuid::Uuid);

/// Payload-free native handle for one admitted fork upload.
/// Only the provider that minted the handle interprets its opaque bytes.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkUploadToken {
    id: ForkUploadId,
    native: UploadToken,
}

impl ForkUploadToken {
    pub fn mint(id: ForkUploadId, namespace: NamespaceId, key: ObjectKey, opaque: Vec<u8>) -> Self {
        Self { id, native: UploadToken::mint(namespace, key, opaque) }
    }

    pub fn id(&self) -> ForkUploadId { self.id }
    pub fn key(&self) -> &ObjectKey { self.native.key() }
    pub fn opaque(&self) -> &[u8] { self.native.opaque() }

    pub fn verify_namespace(&self, expected: &NamespaceId) -> Result<()> {
        self.native.verify_namespace(expected)
    }
}

impl std::fmt::Debug for ForkUploadToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForkUploadToken").field("id", &self.id).field("key", self.key()).finish()
    }
}

/// Evidence returned by a cancellation of an attached native handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkCancellation {
    Fenced,
    Unconfirmed,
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

impl ExpectedObject {
    pub fn check(self, key: &ObjectKey, digest: [u8; 32], size: u64) -> Result<()> {
        if self.sha256 != digest || self.length.is_some_and(|length| length != size) {
            return Err(Error::CorruptUnit {
                key: key.to_string(),
                reason: "payload differs from its expected digest or size".into(),
            });
        }
        Ok(())
    }
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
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
    let mut context = Sha256::new();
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
    Ok((context.finalize().into(), length))
}

pub fn strong_entity_tag(tag: Option<&str>) -> Option<String> {
    let trimmed = tag?.trim();
    if trimmed.is_empty() || trimmed.starts_with("W/") || trimmed.starts_with("w/") {
        return None;
    }
    Some(trimmed.to_string())
}

/// A whole response has no Content-Range. A single range must cover the exact
/// requested interval, even when another interval would have the same size.
pub fn matches_read_response<'a>(
    requested: Option<&std::ops::Range<u64>>, status: u16, mut content_ranges: impl Iterator<Item = &'a [u8]>,
) -> bool {
    let Some(range) = requested else {
        return status == 200 && content_ranges.next().is_none();
    };
    if status != 206 || range.is_empty() {
        return false;
    }
    let Some(value) = content_ranges.next().and_then(|bytes| std::str::from_utf8(bytes).ok()) else {
        return false;
    };
    let Some((unit, bounds)) = value.split_once(' ') else { return false };
    let Some((interval, size)) = bounds.split_once('/') else { return false };
    let Some((first, last)) = interval.split_once('-') else { return false };
    fn decimal(value: &str) -> Option<u64> {
        value.bytes().all(|byte| byte.is_ascii_digit()).then(|| value.parse().ok()).flatten()
    }
    content_ranges.next().is_none()
        && unit.eq_ignore_ascii_case("bytes")
        && decimal(first) == Some(range.start)
        && decimal(last) == Some(range.end - 1)
        && (size == "*" || decimal(size).is_some_and(|total| total >= range.end))
}

#[cfg(test)]
mod tests {
    use super::matches_read_response;

    #[test]
    fn read_response_binds_one_range_to_the_requested_interval() {
        let range = Some(&(2..4));
        let header = "bytes 2-3/4".as_bytes();
        assert!(matches_read_response(None, 200, std::iter::empty()));
        assert!(!matches_read_response(None, 200, [header].into_iter()));
        assert!(!matches_read_response(None, 206, std::iter::empty()));
        assert!(matches_read_response(range, 206, [header].into_iter()));
        assert!(matches_read_response(range, 206, [b"Bytes 2-3/*".as_slice()].into_iter()));
        assert!(!matches_read_response(range, 200, [header].into_iter()));
        assert!(!matches_read_response(range, 206, std::iter::empty()));
        assert!(!matches_read_response(range, 206, [header, header].into_iter()));
        for invalid in [
            "bytes 0-1/4", "bytes 2-4/5", "bytes 2-3/3", "bytes +2-3/4", "bytes 2-3/+4",
            "bytes 2-3/18446744073709551616", "items 2-3/4", "bytes */4", "bytes 2-3/4, bytes 2-3/4",
        ] {
            assert!(!matches_read_response(range, 206, [invalid.as_bytes()].into_iter()), "{invalid}");
        }
    }
}
