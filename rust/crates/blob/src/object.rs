use std::{collections::BTreeSet, fs::File, io::Read, num::NonZeroUsize, path::{Path, PathBuf}};

use bytes::Bytes;
use rtdb_value::{format_tag, position::PhysicalObjectVersion, timestamp::Timestamp};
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AbortOutcome {
    /// This call revoked the active staged upload and the provider fenced any future completion.
    Revoked,
    /// The provider confirmed the staged upload had already ended (aborted, expired, or consumed
    /// by completion) and no late write from this handle can still land.
    /// `completed` carries the verified `BlobMeta` iff THIS exact upload token published the
    /// object (matching operation identity, size, and content digest); `None` means this token
    /// did not publish the current object (or the key is absent). Callers settling an intent must
    /// not assume key absence from `AlreadyEnded { completed: None }` alone.
    AlreadyEnded { completed: Option<BlobMeta> },
    /// Cancellation ran without confirming that THIS upload completed, and the provider cannot
    /// rule out a racing or delayed write (such as an in-flight S3 `CompleteMultipartUpload`, a
    /// delayed Azure `Put Block` / `Put Block List`, or an ambiguous GCS `2xx` cancel with no
    /// owned object). Callers must keep the upload/intent pending until settled.
    Unconfirmed,
}

impl AbortOutcome {
    /// Whether this call revoked an active upload.
    pub fn is_revoked(&self) -> bool {
        matches!(self, Self::Revoked)
    }

    /// Whether the provider fenced any future write from this staged upload handle.
    pub fn is_fenced(&self) -> bool {
        matches!(self, Self::Revoked | Self::AlreadyEnded { .. })
    }

    /// Returns the verified object metadata if this exact upload had already completed.
    pub fn completed(&self) -> Option<&BlobMeta> {
        match self {
            Self::Revoked | Self::Unconfirmed => None,
            Self::AlreadyEnded { completed } => completed.as_ref(),
        }
    }
}

mod gathering;
mod walked;
mod listing;
mod reading;

pub use listing::{ListContinuation, ListingCursors};
pub use reading::{Dated, Gathering, Listing, Observed, ReadSince};
pub use walked::Walked;

impl ListContinuation {
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }
}

impl ListingCursors {
    pub fn observe(&mut self, next: Option<&ListContinuation>, prefix: Option<&ObjectKey>) -> Result<()> {
        if !self.accept(next) {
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

pub(crate) async fn read_staged_file(path: &std::path::Path) -> std::io::Result<Vec<u8>> {
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread)
    {
        std::fs::read(path)
    } else {
        tokio::fs::read(path).await
    }
}

impl StagePayload {
    /// Reads an owned payload for providers whose upload request takes a whole buffer.
    async fn into_bytes(self) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            Self::File(path) => read_staged_file(&path).await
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

/// One provider reply, bound at the native leaf before crossing any decorator.
/// Transfers and completion probes include the expected content, even on a miss.
/// Cancellation addresses only the native handle.
#[derive(Debug)]
pub struct ForkReply<T, Request = ExpectedObject> {
    token: ForkUploadToken,
    request: Request,
    outcome: T,
}

impl<T, Request: PartialEq> ForkReply<T, Request> {
    pub fn open(self, token: &ForkUploadToken, request: Request) -> Result<T> {
        if &self.token != token || self.request != request {
            return Err(Error::CorruptUnit {
                key: token.key().to_string(),
                reason: "provider reply belongs to a different fork upload".into(),
            });
        }
        Ok(self.outcome)
    }
}

impl ForkUploadToken {
    pub fn reply<T, Request>(&self, request: Request, outcome: T) -> ForkReply<T, Request> {
        ForkReply { token: self.clone(), request, outcome }
    }

    pub fn mint(id: ForkUploadId, namespace: NamespaceId, key: ObjectKey, format: &'static [u8], body: &[u8]) -> Self {
        Self { id, native: UploadToken::mint(namespace, key, format, body) }
    }

    pub fn id(&self) -> ForkUploadId { self.id }
    pub fn key(&self) -> &ObjectKey { self.native.key() }
    /// See [`UploadToken::body`].
    pub fn body(&self, format: &'static [u8]) -> Option<&[u8]> { self.native.body(format) }

    pub fn verify_namespace(&self, expected: &NamespaceId) -> Result<()> {
        self.native.verify_namespace(expected)
    }
}

impl std::fmt::Debug for ForkUploadToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForkUploadToken").field("id", &self.id).field("key", self.key()).finish()
    }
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
    /// `format` is the [`format_tag`] of the leaf's handle: a token outlives the process that minted it.
    pub fn mint(namespace: NamespaceId, key: ObjectKey, format: &'static [u8], body: &[u8]) -> Self {
        Self { namespace, key, opaque: [format, body].concat() }
    }

    pub fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// The leaf's handle, or `None` when another leaf or another version of this one wrote it.
    pub fn body(&self, format: &'static [u8]) -> Option<&[u8]> {
        format_tag::body(format, &self.opaque)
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

/// Custom object-metadata key binding a cloud object to the exact staged or fork upload operation
/// that created it (valid in S3 `x-amz-meta-*`, Azure `x-ms-meta-*`, and GCS `metadata`).
pub const UPLOAD_OPERATION_METADATA_KEY: &str = "rtdb_upload_op";

/// Unique per-attempt operation identity minted on `stage` (or derived from [`ForkUploadId`])
/// and attached to provider object metadata so completion recovery, `completed`, and `abort` bind
/// to the exact upload operation rather than object size or bytes alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UploadOperationId(pub uuid::Uuid);

impl UploadOperationId {
    pub fn mint() -> Self {
        Self(uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()))
    }

    pub fn from_uuid(id: uuid::Uuid) -> Self {
        Self(id)
    }

    pub fn as_hex(self) -> String {
        self.0.simple().to_string()
    }

    pub fn parse_hex(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        (trimmed.len() == 32 && trimmed.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| uuid::Uuid::parse_str(trimmed).ok())
            .flatten()
            .map(Self)
    }
}

/// Streaming Castagnoli CRC32C hasher matching GCS's base64-encoded big-endian `crc32c` field.
#[derive(Clone, Copy, Debug)]
pub struct Crc32c {
    crc: u32,
}

impl Default for Crc32c {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc32c {
    pub fn new() -> Self {
        Self { crc: 0xFFFF_FFFF }
    }

    pub fn update(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.crc ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (self.crc & 1).wrapping_neg();
                self.crc = (self.crc >> 1) ^ (0x82F6_3B78 & mask);
            }
        }
    }

    pub fn finalize(self) -> u32 {
        !self.crc
    }

    pub fn finalize_base64(self) -> String {
        let [b0, b1, b2, b3] = self.finalize().to_be_bytes();
        let sextets = [
            b0 >> 2,
            ((b0 & 0x03) << 4) | (b1 >> 4),
            ((b1 & 0x0F) << 2) | (b2 >> 6),
            b2 & 0x3F,
            b3 >> 2,
            (b3 & 0x03) << 4,
        ];
        let digits = sextets.into_iter().map(|sextet| char::from(match sextet {
            0..=25 => b'A' + sextet,
            26..=51 => b'a' + (sextet - 26),
            52..=61 => b'0' + (sextet - 52),
            62 => b'+',
            // Six bits hold no more than 63.
            _ => b'/',
        }));
        digits.chain(['=', '=']).collect()
    }
}

pub fn crc32c_base64(bytes: &[u8]) -> String {
    let mut hasher = Crc32c::new();
    hasher.update(bytes);
    hasher.finalize_base64()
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
        let bytes = buffer.get(..read)
            .ok_or_else(|| Error::io(path, std::io::Error::other("a read returned more than its buffer holds")))?;
        context.update(bytes);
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

/// Whether an HTTP/1.1 response says where its body ends, by its length or by its last chunk. The client then fails a body
/// that was cut. A response without either ends where its connection does, and a cut one looks whole.
pub fn names_its_end(content_length: Option<&[u8]>, transfer_encoding: Option<&[u8]>) -> bool {
    content_length.is_some()
        || transfer_encoding.and_then(|codings| codings.rsplit(|byte| *byte == b',').next())
            .is_some_and(|last| last.trim_ascii().eq_ignore_ascii_case(b"chunked"))
}

/// A whole response has no Content-Range. A single range must cover the exact
/// requested interval, even when another interval would have the same size, and its caller compares the length of the bytes.
/// A whole one must say where it ends ([`names_its_end`]), because nothing else tells a cut object from a short one.
pub fn matches_read_response<'a>(
    requested: Option<&std::ops::Range<u64>>, status: u16, mut content_ranges: impl Iterator<Item = &'a [u8]>, names_end: bool,
) -> bool {
    let Some(range) = requested else {
        return status == 200 && content_ranges.next().is_none() && names_end;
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
    use super::{Crc32c, UploadOperationId, crc32c_base64, matches_read_response, names_its_end};

    #[test]
    fn a_whole_object_is_read_only_from_a_response_that_says_where_it_ends() {
        assert!(names_its_end(Some(b"0"), None));
        assert!(names_its_end(None, Some(b"chunked")) && names_its_end(None, Some(b"gzip, Chunked")));
        assert!(!names_its_end(None, None) && !names_its_end(None, Some(b"chunked, gzip")));
        assert!(matches_read_response(None, 200, std::iter::empty(), true));
        assert!(!matches_read_response(None, 200, std::iter::empty(), false));
        assert!(matches_read_response(Some(&(2..4)), 206, [b"bytes 2-3/9".as_slice()].into_iter(), false));
    }

    #[test]
    fn crc32c_matches_rfc3720_and_gcs_base64_encoding() {
        assert_eq!(crc32c_base64(b""), "AAAAAA==");
        let mut streamed = Crc32c::new();
        streamed.update(b"1234");
        streamed.update(b"56789");
        assert_eq!(streamed.finalize(), 0xE306_9283);
        assert_eq!(streamed.finalize_base64(), "4waSgw==");
        assert_eq!(crc32c_base64(b"123456789"), "4waSgw==");
    }

    #[test]
    fn upload_operation_id_round_trips_strict_hex() {
        let id = UploadOperationId::from_uuid(uuid::Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210));
        let hex = id.as_hex();
        assert_eq!(hex, "0123456789abcdeffedcba9876543210");
        assert_eq!(UploadOperationId::parse_hex(&hex), Some(id));
        assert_eq!(UploadOperationId::parse_hex("not-hex"), None);
        assert_eq!(UploadOperationId::parse_hex("01234567-89ab-cdef-fedc-ba9876543210"), None);
    }

    #[test]
    fn read_response_binds_one_range_to_the_requested_interval() {
        let range = Some(&(2..4));
        let header = "bytes 2-3/4".as_bytes();
        assert!(matches_read_response(None, 200, std::iter::empty(), true));
        assert!(!matches_read_response(None, 200, [header].into_iter(), true));
        assert!(!matches_read_response(None, 206, std::iter::empty(), true));
        assert!(matches_read_response(range, 206, [header].into_iter(), true));
        assert!(matches_read_response(range, 206, [b"Bytes 2-3/*".as_slice()].into_iter(), true));
        assert!(!matches_read_response(range, 200, [header].into_iter(), true));
        assert!(!matches_read_response(range, 206, std::iter::empty(), true));
        assert!(!matches_read_response(range, 206, [header, header].into_iter(), true));
        for invalid in [
            "bytes 0-1/4", "bytes 2-4/5", "bytes 2-3/3", "bytes +2-3/4", "bytes 2-3/+4",
            "bytes 2-3/18446744073709551616", "items 2-3/4", "bytes */4", "bytes 2-3/4, bytes 2-3/4",
        ] {
            assert!(!matches_read_response(range, 206, [invalid.as_bytes()].into_iter(), true), "{invalid}");
        }
    }
}
