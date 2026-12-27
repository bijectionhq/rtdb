#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod object_step;

use std::{collections::BTreeSet, fs::File, io::Read, num::NonZeroUsize, path::{Path, PathBuf}};

use bytes::Bytes;
use rtdb_value::{format_tag, position::PhysicalObjectVersion, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    error::{Error, Result},
    key::ObjectKey,
    namespace::NamespaceId,
    read_back::{answers_range, holds},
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod delete_outcome;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod provider_text;
use provider_text::{Entry, Unsaid, is_chunked, is_strong, stated_range};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gathering;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod listing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod listing_walk;
mod reading;

pub use delete_outcome::DeleteOutcome;
pub use listing::ListContinuation;
pub use listing_walk::{Astray, ListingWalk};
pub use reading::{Dated, Gathering, Listing, Observed, ReadSince};
pub use walked::Walked;

impl ListContinuation {
    pub fn new(token: impl rtdb_value::error::Wording) -> Self {
        Self(token.worded())
    }
}

impl ListingWalk {
    /// [`Self::take`], whose refusal names the listing.
    pub fn advance(&mut self, next: Option<ListContinuation>, prefix: Option<&ObjectKey>) -> Result<()> {
        self.take(next).map_err(|Astray| Error::Remote {
            key: prefix.map_or_else(|| "/".into(), ToString::to_string),
            message: "provider listing returned an empty or repeated continuation, or a page after the last one".into(),
        })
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
        let limit = if object_step::requested_page_fits(self.limit.get(), max.get()) { self.limit } else { max };
        Ok((limit, token))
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

fn listed_entry(twice: bool, named: bool) -> Entry {
    match object_step::entry_kind(twice, named) {
        object_step::Seen::Duplicate => Entry::Twice,
        object_step::Seen::Child => Entry::Named,
        object_step::Seen::Unreadable => Entry::Unreadable,
    }
}

fn listed_child(raw: Option<&str>, base: Option<&ObjectKey>, physical_prefix: &str, prefix: &ObjectKey, directory: &str) -> Option<ObjectKey> {
    ObjectKey::from_provider_listing(raw, base, Some(physical_prefix), prefix).ok().flatten()
        .filter(|key| key.as_str().strip_prefix(directory).is_some_and(|name| !name.contains('/')))
}

fn listed_directory<'a>(raw: Option<&'a str>, physical_prefix: &str, observed: &mut BTreeSet<&'a str>) -> Entry {
    let name = raw.and_then(|name| name.strip_prefix(physical_prefix))
        .and_then(|name| name.strip_suffix('/')).filter(|name| ObjectKey::valid_component(name));
    listed_entry(name.is_some_and(|name| !observed.insert(name)), name.is_some())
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
        let mut unsaid = Unsaid { unreadable: 0, missing: missing_names };
        let mut observed_objects = BTreeSet::new();
        let mut observed_prefixes = BTreeSet::new();
        for (index, entry) in entries.into_iter().enumerate() {
            let beyond = object_step::beyond_page(index, limit.get());
            match entry {
                ProviderChild::Object(raw) => {
                    let twice = raw.is_some_and(|raw| !observed_objects.insert(raw));
                    let child = listed_child(raw, base, physical_prefix, prefix, &directory);
                    let seen = listed_entry(twice, child.is_some());
                    if unsaid.object(seen, beyond) { keys.extend(child); }
                }
                ProviderChild::Prefix(raw) => {
                    let seen = listed_directory(raw, physical_prefix, &mut observed_prefixes);
                    unsaid.directory(seen, beyond);
                }
            }
        }
        let child_prefixes = observed_prefixes.into_iter().map(str::to_owned).collect();
        Self { keys, child_prefixes, unreadable: unsaid.unreadable, missing_names: unsaid.missing, tail }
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
        if !holds(&self.sha256, self.length, &digest, size) {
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

    /// The id that [`Self::as_hex`] writes as `raw`, and no other spelling of it.
    pub fn parse_hex(raw: &str) -> Option<Self> {
        rtdb_value::ordered_hex::parse_simple_uuid(raw).map(Self)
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
            self.crc = object_step::crc_inject(self.crc, byte);
            for _ in 0..8 {
                self.crc = object_step::crc_round(self.crc);
            }
        }
    }

    pub fn finalize(self) -> u32 {
        object_step::crc_finish(self.crc)
    }

    pub fn finalize_base64(self) -> String {
        let [b0, b1, b2, b3] = self.finalize().to_be_bytes();
        let sextets = object_step::crc_sextets(b0, b1, b2, b3);
        let digits = sextets.into_iter().map(object_step::base64_digit).map(char::from);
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

/// `tag` if it is a strong entity tag as it stands. A tag with blanks around it names no version: the HTTP parser cuts them
/// from a header value, so one that still has them is not what the store sent.
pub fn strong_entity_tag(tag: Option<&str>) -> Option<String> {
    tag.filter(|tag| tag.trim().len() == tag.len() && is_strong(tag.as_bytes())).map(str::to_owned)
}

/// Whether an HTTP/1.1 response says where its body ends, by its length or by its last chunk. The client then fails a body
/// that was cut. A response without either ends where its connection does, and a cut one looks whole.
pub fn names_its_end(content_length: Option<&[u8]>, transfer_encoding: Option<&[u8]>) -> bool {
    object_step::framed(content_length.is_some(), transfer_encoding.is_some_and(is_chunked))
}

/// A whole response has no Content-Range. A single range must cover the exact
/// requested interval, even when another interval would have the same size, and its caller compares the length of the bytes.
/// A whole one must say where it ends ([`names_its_end`]), because nothing else tells a cut object from a short one.
pub fn matches_read_response<'a>(
    requested: Option<&std::ops::Range<u64>>, status: u16, mut content_ranges: impl Iterator<Item = &'a [u8]>, names_end: bool,
) -> bool {
    if !object_step::status_matches(status, requested.is_some()) { return false; }
    let Some(range) = requested else {
        return object_step::whole_response(content_ranges.next().is_some(), names_end);
    };
    let Some(stated) = content_ranges.next().and_then(stated_range) else { return false };
    object_step::range_response(content_ranges.next().is_some(),
        answers_range(range.start, range.end, stated.first, stated.last, stated.total))
}

#[cfg(test)]
mod tests {
    use super::{Crc32c, UploadOperationId, crc32c_base64, matches_read_response, names_its_end, strong_entity_tag};

    #[test]
    fn a_strong_entity_tag_is_taken_as_it_stands_or_not_at_all() {
        assert_eq!(strong_entity_tag(Some("\"v1\"")).as_deref(), Some("\"v1\""));
        for refused in [None, Some(""), Some(" \"v1\""), Some("\"v1\" "), Some("\t\"v1\""), Some("\"v1\"\r\n"), Some("W/\"v1\"")] {
            assert_eq!(strong_entity_tag(refused), None, "{refused:?}");
        }
    }

    #[test]
    fn a_whole_object_is_read_only_from_a_response_that_says_where_it_ends() {
        assert!(names_its_end(Some(b"0"), None));
        assert!(names_its_end(None, Some(b"chunked")) && names_its_end(None, Some(b"gzip, Chunked")));
        assert!(!names_its_end(None, None) && !names_its_end(None, Some(b"chunked, gzip")));
        for (codings, ends) in [(" gzip ,\tCHUNKED ", true), ("notchunked", false), ("chunked,", false), ("", false), ("gzip chunked", false)] {
            assert_eq!(names_its_end(None, Some(codings.as_bytes())), ends, "{codings}");
        }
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
        assert_eq!(UploadOperationId::parse_hex(&hex.to_uppercase()), None);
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
            "bytes 2-3/18446744073709551616", "items 2-3/4", "bytes */4", "bytes 2-3/", "bytes 2-/4", "bytes 2-3/*4", "bytes 2-3", "bytes  2-3/4", "", "bytes 2-3/4, bytes 2-3/4",
        ] {
            assert!(!matches_read_response(range, 206, [invalid.as_bytes()].into_iter(), true), "{invalid}");
        }
    }
}
