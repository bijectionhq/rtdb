//! Units: the data files, catalog pages and derived artefacts of a database, each sealed under its publication's keyring.
//!
//! A unit is a fixed header, a chunk table, and then its plaintext as one AEAD frame per chunk, so a range read opens
//! only the chunks it covers. Its pages are its plaintext's own ([`PageLayout`]): a declared Arrow IPC file's schema,
//! blocks and footer, else 64 KiB runs. Page `p` is leaf `p` of the unit's object in its keyring, so a page is the unit of
//! encryption, and a puncture of one leaf leaves the unit's other pages opening.
//!
//! A chunk of a page's own bytes is sealed under that page key's `seal_key` of the header's salt; a chunk of
//! top-level column `c` under the page key's `chunk_key` for `c`, keyed again by the salt. Unit seals derive the salt
//! deterministically from `(salt_key, object, plaintext_sha256, layout_digest)` via `rtdb_seal::derive_unit_salt`
//! (Pass L §3.4, Amendment 4), so identical retries produce identical bytes while distinct plaintexts, layouts or
//! object names derive independent salts and never reuse an AES-GCM nonce. Every chunk authenticates the digest of the
//! header and chunk table, and the object key, so neither can be moved to another object; only the last chunk is sealed
//! as last, so a truncated unit does not open.

use rtdb_crypto::symmetric::{Aes256Gcm, GCM_NONCE_BYTES, fill_random, hkdf_sha256};
use std::{
    collections::BTreeSet,
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
};

use bytes::Bytes;
use rtdb_keys::keyrings::{Keyring, Leaf, PAGE_BITS};
use sha2::{Digest, Sha256};
use rtdb_keys::names::{LineageId, UnitSeal};
use rtdb_seal::layout::{Chunk, ChunkOf, PageLayout};

use rtdb_keys::keyrings::key_error;
pub use rtdb_keys::keyrings::SealingKeyring;
use rtdb_blob::{error::Error, key::ObjectKey};

const MAGIC: &[u8; 5] = b"RTDBU";
/// The unit envelope's format; an older build refuses an envelope whose format byte differs.
pub const FORMAT: u8 = 3;
/// The fixed header: magic, format, lineage, keyring, object ordinal, plaintext length, salt, page and chunk counts.
pub const FIXED_BYTES: usize = MAGIC.len() + 1 + 16 + 16 + 2 + 8 + 16 + 4 + 4;
/// One chunk table entry: its plaintext length, what it holds, and whether it starts a page.
const ENTRY_BYTES: usize = 4 + 2 + 1;
const TAG_BYTES: u64 = 16;
/// A page is a leaf of the keyring, whose page ordinals are [`PAGE_BITS`] wide.
pub const MAX_PAGES: u64 = 1 << PAGE_BITS;
/// The most chunks one unit's table holds.
pub const MAX_CHUNKS: u64 = 1 << 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    /// The chunk's plaintext offset.
    start: u64,
    length: u32,
    code: u16,
    page: u32,
}

/// A unit's header: what it is sealed under, its plaintext length, its salt and its chunk table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnitHeader {
    pub seal: UnitSeal,
    pub length: u64,
    salt: [u8; 16],
    pages: u32,
    entries: Vec<Entry>,
    digest: [u8; 32],
}

fn corrupt(object: &ObjectKey, reason: &str) -> Error {
    Error::CorruptUnit { key: object.to_string(), reason: reason.into() }
}

fn of_code(object: &ObjectKey, of: ChunkOf) -> rtdb_blob::error::Result<u16> {
    match of {
        ChunkOf::Page => Ok(0),
        ChunkOf::Column(column) => column.checked_add(1).ok_or_else(|| Error::MalformedUnit {
            key: object.to_string(), reason: "Column 65535 cannot be represented in the unit format".into(),
        }),
    }
}

fn code_of(code: u16) -> ChunkOf {
    match code {
        0 => ChunkOf::Page,
        column => ChunkOf::Column(column - 1),
    }
}

/// The fixed header's page and chunk counts and plaintext length, where `prefix` holds it.
fn counts(object: &ObjectKey, prefix: &[u8]) -> rtdb_blob::error::Result<(u64, u32, u64)> {
    let malformed = || corrupt(object, "The unit header is malformed");
    let fixed = prefix.get(..FIXED_BYTES).ok_or_else(malformed)?;
    if &fixed[..MAGIC.len()] != MAGIC || fixed[MAGIC.len()] != FORMAT {
        return Err(malformed());
    }
    let at = MAGIC.len() + 1 + 16 + 16 + 2;
    let length = u64::from_be_bytes(fixed[at..at + 8].try_into().map_err(|_| malformed())?);
    let at = at + 8 + 16;
    let pages = u32::from_be_bytes(fixed[at..at + 4].try_into().map_err(|_| malformed())?);
    let chunks = u32::from_be_bytes(fixed[at + 4..at + 8].try_into().map_err(|_| malformed())?);
    if pages == 0 || u64::from(pages) > MAX_PAGES || u64::from(chunks) > MAX_CHUNKS || chunks < pages {
        return Err(corrupt(object, "A unit's pages exceed its keyring's leaves"));
    }
    Ok((length, pages, u64::from(chunks)))
}

/// The bytes of a unit's header and chunk table, read from `prefix`, at least its fixed header.
pub fn header_bytes(object: &ObjectKey, prefix: &[u8]) -> rtdb_blob::error::Result<usize> {
    let (_, _, chunks) = counts(object, prefix)?;
    Ok(FIXED_BYTES + chunks as usize * ENTRY_BYTES)
}

/// The plaintext length declared by a unit's fixed header.
pub(crate) fn plaintext_length(object: &ObjectKey, fixed: &[u8]) -> rtdb_blob::error::Result<u64> {
    counts(object, fixed).map(|(length, _, _)| length)
}

/// The stored length of the unit whose fixed header `prefix` holds.
pub fn stored_length(object: &ObjectKey, prefix: &[u8]) -> rtdb_blob::error::Result<u64> {
    let (length, _, chunks) = counts(object, prefix)?;
    (header_bytes(object, prefix)? as u64 + chunks * TAG_BYTES).checked_add(length)
        .ok_or_else(|| corrupt(object, "The stored unit length overflows"))
}

impl UnitHeader {
    fn with_salt(object: &ObjectKey, seal: UnitSeal, layout: &PageLayout, salt: [u8; 16]) -> rtdb_blob::error::Result<Self> {
        let too_large = || Error::MalformedUnit {
            key: object.to_string(), reason: format!("The layout exceeds {MAX_PAGES} pages or {MAX_CHUNKS} chunks"),
        };
        let pages = u32::try_from(layout.page_count()).map_err(|_| too_large())?;
        if u64::from(pages) > MAX_PAGES || layout.chunk_count() as u64 > MAX_CHUNKS {
            return Err(too_large());
        }
        let mut entries = Vec::with_capacity(layout.chunk_count());
        let mut start = 0;
        for (page, chunks) in layout.pages().iter().enumerate() {
            for Chunk { length, of } in chunks {
                entries.push(Entry { start, length: *length, code: of_code(object, *of)?, page: page as u32 });
                start += u64::from(*length);
            }
        }
        let mut header = Self { seal, length: start, salt, pages, entries, digest: [0; 32] };
        header.digest = digest(&header.encode());
        Ok(header)
    }

    fn derived(
        keyring: &Keyring,
        object: &ObjectKey,
        seal: UnitSeal,
        layout: &PageLayout,
        plaintext_digest: Option<&[u8; 32]>,
    ) -> rtdb_blob::error::Result<Self> {
        let salt = match plaintext_digest {
            Some(plaintext_digest) => {
                let salt_key = unit_salt_key(keyring, seal, object)?;
                let layout_digest = layout_digest(object, layout)?;
                rtdb_seal::derive_unit_salt(&salt_key, object.as_str().as_bytes(), plaintext_digest, &layout_digest)
            }
            None => {
                let mut salt = [0; 16];
                fill_random(&mut salt).map_err(|_| Error::Task("No randomness for a unit salt".into()))?;
                salt
            }
        };
        Self::with_salt(object, seal, layout, salt)
    }

    #[cfg(test)]
    fn fresh(object: &ObjectKey, seal: UnitSeal, layout: &PageLayout) -> rtdb_blob::error::Result<Self> {
        let mut salt = [0; 16];
        fill_random(&mut salt).map_err(|_| Error::Task("No randomness for a unit salt".into()))?;
        Self::with_salt(object, seal, layout, salt)
    }

    /// The header `bytes` begins with, which holds at least its chunk table ([`header_bytes`]).
    pub fn parse(object: &ObjectKey, bytes: &[u8]) -> rtdb_blob::error::Result<Self> {
        let malformed = || corrupt(object, "The unit header is malformed");
        let (length, pages, chunks) = counts(object, bytes)?;
        let end = header_bytes(object, bytes)?;
        let encoded = bytes.get(..end).ok_or_else(malformed)?;
        let (lineage, rest) = encoded[MAGIC.len() + 1..].split_first_chunk::<16>().ok_or_else(malformed)?;
        let (keyring, rest) = rest.split_first_chunk::<16>().ok_or_else(malformed)?;
        let (ordinal, rest) = rest.split_first_chunk::<2>().ok_or_else(malformed)?;
        let salt: [u8; 16] = rest[8..24].try_into().map_err(|_| malformed())?;
        let mut entries = Vec::with_capacity(chunks as usize);
        let (mut start, mut page) = (0u64, None::<u32>);
        for entry in encoded[FIXED_BYTES..].chunks_exact(ENTRY_BYTES) {
            let length = u32::from_be_bytes(entry[..4].try_into().map_err(|_| malformed())?);
            let code = u16::from_be_bytes(entry[4..6].try_into().map_err(|_| malformed())?);
            let current = match (entry[6], page) {
                (1, None) => 0,
                (1, Some(previous)) => previous + 1,
                (0, Some(current)) => current,
                _ => return Err(malformed()),
            };
            page = Some(current);
            entries.push(Entry { start, length, code, page: current });
            start += u64::from(length);
        }
        if start != length || entries.last().map(|entry| entry.page + 1) != Some(pages) {
            return Err(corrupt(object, "A unit's chunk table does not tile its plaintext"));
        }
        Ok(Self {
            seal: UnitSeal { lineage: LineageId(*lineage), keyring: *keyring, object: u16::from_be_bytes(*ordinal) },
            length,
            salt,
            pages,
            entries,
            digest: digest(encoded),
        })
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.header_bytes());
        bytes.extend_from_slice(MAGIC);
        bytes.push(FORMAT);
        bytes.extend_from_slice(&self.seal.lineage.0);
        bytes.extend_from_slice(&self.seal.keyring);
        bytes.extend_from_slice(&self.seal.object.to_be_bytes());
        bytes.extend_from_slice(&self.length.to_be_bytes());
        bytes.extend_from_slice(&self.salt);
        bytes.extend_from_slice(&self.pages.to_be_bytes());
        bytes.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        let mut previous = None;
        for entry in &self.entries {
            bytes.extend_from_slice(&entry.length.to_be_bytes());
            bytes.extend_from_slice(&entry.code.to_be_bytes());
            bytes.push(u8::from(previous != Some(entry.page)));
            previous = Some(entry.page);
        }
        bytes
    }

    fn header_bytes(&self) -> usize { FIXED_BYTES + self.entries.len() * ENTRY_BYTES }

    /// The unit's pages, each a leaf of its keyring.
    pub fn page_count(&self) -> u32 { self.pages }

    pub fn sealed_length(&self) -> u64 {
        self.header_bytes() as u64 + self.length + self.entries.len() as u64 * TAG_BYTES
    }

    /// The plaintext of page `page`.
    pub fn page_range(&self, page: u32) -> Option<Range<u64>> {
        let mut chunks = self.entries.iter().filter(|entry| entry.page == page);
        let first = chunks.next()?;
        let end = chunks.last().unwrap_or(first);
        Some(first.start..end.start + u64::from(end.length))
    }

    /// The chunks holding the plaintext `range`.
    pub fn covering(&self, object: &ObjectKey, range: &Range<u64>) -> rtdb_blob::error::Result<Range<usize>> {
        if range.start > range.end || range.end > self.length {
            return Err(Error::InvalidRange { key: object.to_string(), start: range.start, end: range.end, length: self.length });
        }
        if range.start == range.end { return Ok(0..0); }
        let first = self.entries.partition_point(|entry| entry.start + u64::from(entry.length) <= range.start);
        let last = self.entries.partition_point(|entry| entry.start < range.end);
        Ok(first..last.max(first))
    }

    /// The pages holding any byte of the plaintext `ranges`.
    pub fn pages_covering(&self, object: &ObjectKey, ranges: &[Range<u64>]) -> rtdb_blob::error::Result<BTreeSet<u32>> {
        let mut pages = BTreeSet::new();
        for range in ranges {
            pages.extend(self.entries[self.covering(object, range)?].iter().map(|entry| entry.page));
        }
        Ok(pages)
    }

    pub(crate) fn chunk_batch(&self, first: usize, target: u64) -> Option<Range<usize>> {
        if first >= self.entries.len() { return None; }
        let start = self.physical(&(first..first)).start;
        let mut end = first + 1;
        while end < self.entries.len() && self.physical(&(first..end + 1)).end - start <= target {
            end += 1;
        }
        Some(first..end)
    }

    /// The sealed bytes holding `chunks`.
    pub fn physical(&self, chunks: &Range<usize>) -> Range<u64> {
        let offset = |chunk: usize| {
            let start = self.entries.get(chunk).map_or(self.length, |entry| entry.start);
            self.header_bytes() as u64 + start + chunk as u64 * TAG_BYTES
        };
        offset(chunks.start)..offset(chunks.end)
    }
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Derives the unit salt key for `(seal, object)` from page 0 of the keyring under a dedicated HKDF domain.
fn unit_salt_key(keyring: &Keyring, seal: UnitSeal, object: &ObjectKey) -> rtdb_blob::error::Result<[u8; 32]> {
    let page0 = keyring
        .page_key(Leaf { object: u32::from(seal.object), page: 0 })
        .map_err(|error| key_error(object, error))?;
    let base = page0.seal_key(&[0u8; 16]);
    Ok(*hkdf_sha256(&[], base.as_bytes(), &[b"rtdb/unit-salt-key/v1"])
        .map_err(|_| Error::Task("HKDF refused a unit salt key".into()))?)
}

/// Canonical SHA-256 commitment to a unit's page and chunk layout.
fn layout_digest(object: &ObjectKey, layout: &PageLayout) -> rtdb_blob::error::Result<[u8; 32]> {
    let mut ctx = Sha256::new();
    ctx.update(&(layout.page_count() as u32).to_be_bytes());
    ctx.update(&(layout.chunk_count() as u32).to_be_bytes());
    for chunks in layout.pages() {
        for (chunk_idx, Chunk { length, of }) in chunks.iter().enumerate() {
            ctx.update(&length.to_be_bytes());
            ctx.update(&of_code(object, *of)?.to_be_bytes());
            ctx.update(&[u8::from(chunk_idx == 0)]);
        }
    }
    Ok(ctx.finalize().into())
}

fn hash_seekable<R: Read + Seek>(reader: &mut R) -> std::io::Result<[u8; 32]> {
    let start = reader.stream_position()?;
    let mut ctx = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        ctx.update(&buf[..n]);
    }
    reader.seek(SeekFrom::Start(start))?;
    Ok(ctx.finalize().into())
}

/// Plaintext reader for [`seal_stream`] that optionally provides its SHA-256 digest without consuming its stream,
/// enabling deterministic unit-salt derivation (Pass L §3.4).
pub trait SealSource: Read {
    fn plaintext_digest(&mut self) -> std::io::Result<Option<[u8; 32]>> {
        Ok(None)
    }
}

impl SealSource for &[u8] {
    fn plaintext_digest(&mut self) -> std::io::Result<Option<[u8; 32]>> {
        Ok(Some(digest(self)))
    }
}

impl<T: AsRef<[u8]>> SealSource for std::io::Cursor<T> {
    fn plaintext_digest(&mut self) -> std::io::Result<Option<[u8; 32]>> {
        let pos = usize::try_from(self.position()).unwrap_or(usize::MAX);
        let slice = self.get_ref().as_ref();
        Ok(Some(digest(slice.get(pos..).unwrap_or(&[]))))
    }
}

impl SealSource for std::fs::File {
    fn plaintext_digest(&mut self) -> std::io::Result<Option<[u8; 32]>> {
        hash_seekable(self).map(Some)
    }
}

impl SealSource for rtdb_scratch::ScratchReader {
    fn plaintext_digest(&mut self) -> std::io::Result<Option<[u8; 32]>> {
        hash_seekable(self).map(Some)
    }
}

struct Frames<'a> {
    keyring: &'a Keyring,
    object: &'a ObjectKey,
    header: &'a UnitHeader,
}

impl<'a> Frames<'a> {
    fn new(keyring: &'a Keyring, header: &'a UnitHeader, object: &'a ObjectKey) -> Self {
        Self { keyring, object, header }
    }

    /// Chunk `chunk`'s key: its page key's key for this sealing, or its column's chunk key's.
    fn key(&self, chunk: usize) -> rtdb_blob::error::Result<Aes256Gcm> {
        let entry = &self.header.entries[chunk];
        let page_key = self.keyring.page_key(Leaf { object: u32::from(self.header.seal.object), page: entry.page })
            .map_err(|error| key_error(self.object, error))?;
        let key = match code_of(entry.code) {
            ChunkOf::Page => *page_key.seal_key(&self.header.salt).as_bytes(),
            ChunkOf::Column(column) => {
                *hkdf_sha256(
                    &self.header.salt,
                    page_key.chunk_key(&column.to_string()).as_bytes(),
                    &[b"rtdb/unit/chunk-seal/v1"],
                ).map_err(|_| Error::Task("HKDF refused a chunk key".into()))?
            }
        };
        Ok(Aes256Gcm::new(&key))
    }

    fn nonce(chunk: usize) -> [u8; GCM_NONCE_BYTES] {
        let mut nonce = [0; GCM_NONCE_BYTES];
        nonce[4..].copy_from_slice(&(chunk as u64).to_be_bytes());
        nonce
    }

    fn aad(&self, chunk: usize) -> Vec<u8> {
        let mut aad = self.header.digest.to_vec();
        aad.push(u8::from(chunk + 1 == self.header.entries.len()));
        aad.extend_from_slice(self.object.as_str().as_bytes());
        aad
    }

    fn seal(&self, chunk: usize, buffer: &mut Vec<u8>) -> rtdb_blob::error::Result<()> {
        self.key(chunk)?.seal_in_place_append_tag(Self::nonce(chunk), &self.aad(chunk), buffer)
            .map_err(|_| Error::Task("AES-GCM refused a unit chunk".into()))
    }

    fn open<'b>(&self, chunk: usize, buffer: &'b mut [u8]) -> rtdb_blob::error::Result<&'b mut [u8]> {
        self.key(chunk)?.open(Self::nonce(chunk), &self.aad(chunk), buffer)
            .map_err(|_| corrupt(self.object, "A unit chunk does not authenticate"))
    }
}

/// A seal stopped before a chunk because its keyring could no longer seal; nothing it wrote is a unit.
#[derive(Debug)]
pub struct LeaseEnded;

/// Seals `plaintext`, laid out in `layout`'s pages, as the unit stored at `object`, as object `seal.object` of `keyring`.
pub fn seal(
    keyring: &impl SealingKeyring, seal: UnitSeal, object: &ObjectKey, layout: &PageLayout, plaintext: &[u8],
) -> rtdb_blob::error::Result<Result<Bytes, LeaseEnded>> {
    if layout.length() != plaintext.len() as u64 {
        return Err(Error::MalformedUnit { key: object.to_string(), reason: "The page layout does not tile the plaintext".into() });
    }
    let Some(initial) = keyring.current() else { return Ok(Err(LeaseEnded)) };
    let plaintext_digest = digest(plaintext);
    let header = UnitHeader::derived(initial, object, seal, layout, Some(&plaintext_digest))?;
    let mut sealed = Vec::with_capacity(usize::try_from(header.sealed_length()).unwrap_or(0));
    sealed.extend_from_slice(&header.encode());
    for (chunk, entry) in header.entries.iter().enumerate() {
        let start = entry.start as usize;
        let mut buffer = plaintext[start..start + entry.length as usize].to_vec();
        let Some(current) = keyring.current() else { return Ok(Err(LeaseEnded)) };
        Frames::new(current, &header, object).seal(chunk, &mut buffer)?;
        sealed.extend_from_slice(&buffer);
    }
    Ok(Ok(sealed.into()))
}

pub struct StreamSeal {
    pub sealed_digest: [u8; 32],
    pub sealed_length: u64,
    pub plaintext_digest: [u8; 32],
}

/// Seals the plaintext `source` yields, laid out in `layout`'s pages, into `sink`, and returns the SHA-256 digest and
/// length of the sealed bytes and the digest of the bytes actually read.
pub fn seal_stream(
    keyring: &impl SealingKeyring, seal: UnitSeal, object: &ObjectKey, layout: &PageLayout, source: &mut impl SealSource,
    sink: &mut impl Write,
) -> rtdb_blob::error::Result<Result<StreamSeal, LeaseEnded>> {
    let Some(initial) = keyring.current() else { return Ok(Err(LeaseEnded)) };
    let io = |error| Error::io("unit", error);
    let plaintext_digest = source.plaintext_digest().map_err(io)?;
    let header = UnitHeader::derived(initial, object, seal, layout, plaintext_digest.as_ref())?;
    let mut digest = Sha256::new();
    let mut plaintext = Sha256::new();
    let encoded = header.encode();
    sink.write_all(&encoded).map_err(io)?;
    digest.update(&encoded);
    for (chunk, entry) in header.entries.iter().enumerate() {
        let mut buffer = vec![0; entry.length as usize];
        source.read_exact(&mut buffer).map_err(io)?;
        plaintext.update(&buffer);
        let Some(current) = keyring.current() else { return Ok(Err(LeaseEnded)) };
        Frames::new(current, &header, object).seal(chunk, &mut buffer)?;
        sink.write_all(&buffer).map_err(io)?;
        digest.update(&buffer);
    }
    let actual_digest: [u8; 32] = plaintext.finalize().into();
    if source.read(&mut [0]).map_err(io)? != 0 || plaintext_digest.is_some_and(|expected| actual_digest != expected) {
        return Err(Error::MalformedUnit { key: object.to_string(), reason: "The source changed while it was being sealed".into() });
    }
    Ok(Ok(StreamSeal {
        sealed_digest: digest.finalize().into(), sealed_length: header.sealed_length(), plaintext_digest: actual_digest,
    }))
}

/// Opens a whole sealed unit under `keyring`, the keyring its header names.
pub fn open(keyring: &Keyring, object: &ObjectKey, sealed: &[u8]) -> rtdb_blob::error::Result<Bytes> {
    let header = UnitHeader::parse(object, sealed)?;
    if sealed.len() as u64 != header.sealed_length() {
        return Err(corrupt(object, "The unit's length differs from its header's"));
    }
    let chunks = 0..header.entries.len();
    let physical = header.physical(&chunks);
    open_chunks(keyring, object, &header, chunks, &sealed[physical.start as usize..]).map(Bytes::from)
}

/// Opens the plaintext `range` of a unit from `sealed`, the sealed bytes of `header.physical(header.covering(range))`.
pub fn open_range(
    keyring: &Keyring, object: &ObjectKey, header: &UnitHeader, range: Range<u64>, sealed: &[u8],
) -> rtdb_blob::error::Result<Bytes> {
    let chunks = header.covering(object, &range)?;
    if chunks.is_empty() { return Ok(Bytes::new()); }
    let first = header.entries[chunks.start].start;
    let plaintext = Bytes::from(open_chunks(keyring, object, header, chunks, sealed)?);
    let start = usize::try_from(range.start - first).map_err(|_| corrupt(object, "A unit range overflows"))?;
    let end = start + usize::try_from(range.end - range.start).map_err(|_| corrupt(object, "A unit range overflows"))?;
    if end > plaintext.len() {
        return Err(corrupt(object, "A unit's chunks are shorter than its header says"));
    }
    Ok(plaintext.slice(start..end))
}

pub(crate) fn open_chunks(
    keyring: &Keyring, object: &ObjectKey, header: &UnitHeader, chunks: Range<usize>, sealed: &[u8],
) -> rtdb_blob::error::Result<Vec<u8>> {
    let frames = Frames::new(keyring, header, object);
    let mut plaintext = Vec::new();
    let mut rest = sealed;
    for chunk in chunks {
        let length = u64::from(header.entries[chunk].length) + TAG_BYTES;
        let (bytes, tail) = rest.split_at_checked(length as usize)
            .ok_or_else(|| corrupt(object, "A unit chunk is truncated"))?;
        let mut buffer = bytes.to_vec();
        plaintext.extend_from_slice(frames.open(chunk, &mut buffer)?);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(corrupt(object, "A unit read returned more than its chunks"));
    }
    Ok(plaintext)
}

#[cfg(test)]
mod tests {
    use rtdb_seal::layout::FIXED_PAGE_BYTES;

    use super::*;

    const SEAL: UnitSeal = UnitSeal { lineage: LineageId([3; 16]), keyring: [4; 16], object: 2 };

    fn keyring() -> Keyring { Keyring::new().unwrap() }

    fn object(name: &str) -> ObjectKey {
        ObjectKey::new(name).unwrap()
    }

    fn plaintext(length: usize) -> Vec<u8> {
        (0..length).map(|byte| (byte % 251) as u8).collect()
    }

    struct BareKeyring<'a>(&'a Keyring);
    impl SealingKeyring for BareKeyring<'_> {
        fn current(&self) -> Option<&Keyring> { Some(self.0) }
    }

    fn sealed(keys: &Keyring, name: &ObjectKey, body: &[u8]) -> Bytes {
        seal(&BareKeyring(keys), SEAL, name, &PageLayout::fixed(body.len() as u64), body).unwrap().unwrap()
    }

    /// A columnar layout: a schema page, `batches` pages of a metadata chunk and two column chunks, and a footer page.
    fn columnar(batches: usize) -> PageLayout {
        let page = |length| vec![Chunk { length, of: ChunkOf::Page }];
        let batch = vec![
            Chunk { length: 300, of: ChunkOf::Page },
            Chunk { length: 800, of: ChunkOf::Column(0) },
            Chunk { length: 1200, of: ChunkOf::Column(1) },
        ];
        PageLayout::new(std::iter::once(page(200)).chain(std::iter::repeat_n(batch, batches)).chain([page(100)]).collect()).unwrap()
    }

    fn read(keys: &Keyring, name: &ObjectKey, sealed: &[u8], range: Range<u64>) -> rtdb_blob::error::Result<Bytes> {
        let header = UnitHeader::parse(name, sealed).unwrap();
        let physical = header.physical(&header.covering(name, &range).unwrap());
        open_range(keys, name, &header, range, &sealed[physical.start as usize..physical.end as usize])
    }

    #[test]
    fn a_unit_round_trips_whole_and_by_range() {
        let (keys, name) = (keyring(), object("~objects/a/0"));
        for length in [0, 1, FIXED_PAGE_BYTES as usize, 2 * FIXED_PAGE_BYTES as usize + 5] {
            let body = plaintext(length);
            let sealed = sealed(&keys, &name, &body);
            let header = UnitHeader::parse(&name, &sealed).unwrap();
            assert_eq!((header.seal, header.length, header.sealed_length()), (SEAL, length as u64, sealed.len() as u64));
            assert_eq!(stored_length(&name, &sealed[..FIXED_BYTES]).unwrap(), sealed.len() as u64);
            assert_eq!(&open(&keys, &name, &sealed).unwrap()[..], &body[..]);
            let range = (length as u64 / 3)..(length as u64 * 2 / 3 + 1).min(length as u64);
            assert_eq!(&read(&keys, &name, &sealed, range.clone()).unwrap()[..], &body[range.start as usize..range.end as usize]);
        }
    }

    #[test]
    fn a_columnar_files_pages_are_its_units_pages_and_a_page_reads_alone() {
        let (keys, name) = (keyring(), object("~objects/a/6"));
        let layout = columnar(4);
        let body = plaintext(layout.length() as usize);
        let sealed = seal(&BareKeyring(&keys), SEAL, &name, &layout, &body).unwrap().unwrap();
        let header = UnitHeader::parse(&name, &sealed).unwrap();
        assert_eq!(header.page_count() as usize, layout.page_count(), "one keyring leaf per columnar page");
        let second_batch = header.page_range(2).unwrap();
        assert_eq!(header.pages_covering(&name, std::slice::from_ref(&second_batch)).unwrap(), [2].into(),
            "a batch's bytes are exactly one page");
        assert_eq!(&read(&keys, &name, &sealed, second_batch.clone()).unwrap()[..],
            &body[second_batch.start as usize..second_batch.end as usize]);
    }

    #[test]
    fn a_columns_chunk_is_sealed_under_its_own_chunk_key() {
        let (keys, name) = (keyring(), object("~objects/a/7"));
        let layout = columnar(1);
        let sealed = seal(&BareKeyring(&keys), SEAL, &name, &layout, &plaintext(layout.length() as usize)).unwrap().unwrap();
        let header = UnitHeader::parse(&name, &sealed).unwrap();
        let frames = Frames::new(&keys, &header, &name);
        let columns: Vec<usize> = (0..header.entries.len()).filter(|chunk| header.entries[*chunk].code != 0).collect();
        assert_eq!(columns.len(), 2, "both columns of the batch are chunks: {:?}", header.entries);
        let page = |chunk: usize| keys.page_key(Leaf { object: u32::from(SEAL.object), page: header.entries[chunk].page }).unwrap();
        let unkeyed = Aes256Gcm::new(page(columns[0]).seal_key(&header.salt).as_bytes());
        let physical = header.physical(&(columns[0]..columns[0] + 1));
        let mut bytes = sealed[physical.start as usize..physical.end as usize].to_vec();
        assert!(unkeyed.open(Frames::nonce(columns[0]), &frames.aad(columns[0]), &mut bytes).is_err(),
            "a column chunk does not open under its page's own key");
        let mut bytes = sealed[physical.start as usize..physical.end as usize].to_vec();
        assert!(frames.open(columns[0], &mut bytes).is_ok());
    }

    #[test]
    fn a_streamed_seal_matches_its_digest_and_opens() {
        let (keys, name) = (keyring(), object("~objects/a/1"));
        let body = plaintext(FIXED_PAGE_BYTES as usize + 9);
        let mut sealed = Vec::new();
        let StreamSeal { sealed_digest: digest, sealed_length: length, .. } = seal_stream(&BareKeyring(&keys), SEAL, &name, &PageLayout::fixed(body.len() as u64), &mut &body[..], &mut sealed).unwrap().unwrap();
        let expected: [u8; 32] = Sha256::digest(&sealed).into();
        assert_eq!((digest, length), (expected, sealed.len() as u64));
        assert_eq!(&open(&keys, &name, &sealed).unwrap()[..], &body[..]);
    }

    #[test]
    fn a_tampered_header_another_object_key_another_keyring_or_a_truncation_is_refused() {
        let (keys, name) = (keyring(), object("~objects/a/2"));
        let sealed = sealed(&keys, &name, &plaintext(FIXED_PAGE_BYTES as usize + 3));
        let refused = |result: rtdb_blob::error::Result<Bytes>| matches!(result, Err(Error::CorruptUnit { .. }));

        for at in [MAGIC.len() + 1, MAGIC.len() + 1 + 32 + 1, FIXED_BYTES - 9, FIXED_BYTES + 1] {
            let mut tampered = sealed.to_vec();
            tampered[at] ^= 1;
            assert!(refused(open(&keys, &name, &tampered)), "a header tampered at byte {at} is refused");
        }
        assert!(refused(open(&keys, &object("~objects/a/3"), &sealed)), "the unit does not open under another object key");
        assert!(refused(open(&keyring(), &name, &sealed)), "the unit does not open under another keyring");

        let header = UnitHeader::parse(&name, &sealed).unwrap();
        let mut shortened = header.clone();
        shortened.entries.truncate(1);
        shortened.pages = 1;
        shortened.length = FIXED_PAGE_BYTES;
        let first = header.physical(&(0..1));
        let mut truncated = shortened.encode();
        truncated.extend_from_slice(&sealed[first.start as usize..first.end as usize]);
        assert!(refused(open(&keys, &name, &truncated)), "a unit cut back to its first page is refused");
    }

    #[test]
    fn a_punctured_page_refuses_its_chunks_as_erased_and_leaves_the_others_readable() {
        let (mut keys, name) = (keyring(), object("~objects/a/4"));
        let body = plaintext(2 * FIXED_PAGE_BYTES as usize);
        let sealed = sealed(&keys, &name, &body);
        keys.puncture_page(Leaf { object: u32::from(SEAL.object), page: 1 }).unwrap();
        assert!(matches!(open(&keys, &name, &sealed), Err(Error::KeyPunctured { .. })));
        let first = read(&keys, &name, &sealed, 0..FIXED_PAGE_BYTES).unwrap();
        assert_eq!(&first[..], &body[..FIXED_PAGE_BYTES as usize]);
        assert!(matches!(read(&keys, &name, &sealed, FIXED_PAGE_BYTES..FIXED_PAGE_BYTES + 1), Err(Error::KeyPunctured { .. })));
    }

    #[test]
    fn the_maximum_column_number_cannot_alias_the_previous_column() {
        let name = object("~objects/a/column");
        assert_eq!(of_code(&name, ChunkOf::Column(u16::MAX - 1)).unwrap(), u16::MAX);
        assert!(matches!(of_code(&name, ChunkOf::Column(u16::MAX)), Err(Error::MalformedUnit { .. })));
    }

    #[test]
    fn a_unit_past_its_keyrings_pages_is_refused() {
        let name = object("~objects/a/5");
        assert!(UnitHeader::fresh(&name, SEAL, &PageLayout::fixed(MAX_PAGES * FIXED_PAGE_BYTES)).is_ok());
        assert!(matches!(UnitHeader::fresh(&name, SEAL, &PageLayout::fixed(MAX_PAGES * FIXED_PAGE_BYTES + 1)), Err(Error::MalformedUnit { .. })));
    }

    #[test]
    fn unit_sealing_is_deterministic_across_memory_and_stream_and_distinct_across_inputs() {
        let keys = keyring();
        let name = object("~objects/det/0");
        let other = object("~objects/det/1");
        let body = plaintext(FIXED_PAGE_BYTES as usize + 17);
        let mut altered = body.clone();
        altered[0] ^= 1;
        let layout = PageLayout::fixed(body.len() as u64);

        let first = seal(&BareKeyring(&keys), SEAL, &name, &layout, &body).unwrap().unwrap();
        let second = seal(&BareKeyring(&keys), SEAL, &name, &layout, &body).unwrap().unwrap();
        assert_eq!(first, second, "identical unit seals produce byte-identical output");

        let mut streamed = Vec::new();
        seal_stream(&BareKeyring(&keys), SEAL, &name, &layout, &mut &body[..], &mut streamed).unwrap().unwrap();
        assert_eq!(&first[..], &streamed[..], "in-memory and streamed seals derive the same salt");

        let diff_body = seal(&BareKeyring(&keys), SEAL, &name, &layout, &altered).unwrap().unwrap();
        let diff_object = seal(&BareKeyring(&keys), SEAL, &other, &layout, &body).unwrap().unwrap();
        assert_ne!(UnitHeader::parse(&name, &first).unwrap().salt, UnitHeader::parse(&name, &diff_body).unwrap().salt);
        assert_ne!(UnitHeader::parse(&name, &first).unwrap().salt, UnitHeader::parse(&other, &diff_object).unwrap().salt);
    }

    /// A plaintext source that moves the lease clock past `L_KEY` once `lapse_after` of its bytes have been read.
    struct LapsingSource<'a> {
        body: &'a [u8],
        clock: std::sync::Arc<rtdb_keys::memory::ManualLeaseClock>,
        lapse_after: usize,
        read: usize,
    }

    impl std::io::Read for LapsingSource<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            let count = std::io::Read::read(&mut &self.body[self.read..], buffer)?;
            if self.read < self.lapse_after && self.read + count >= self.lapse_after {
                self.clock.advance(crate::keyrings::L_KEY);
            }
            self.read += count;
            Ok(count)
        }
    }

    impl SealSource for LapsingSource<'_> {}

    #[tokio::test]
    async fn a_lease_that_lapses_during_the_plaintext_reads_stops_the_seal_before_the_next_encryption() {
        use std::sync::Arc;
        use crate::keyrings::PublicationKeys;
        use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};

        let clock = Arc::new(ManualLeaseClock::default());
        let keyrings = memory_keyrings(clock.clone()).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        publication.assign(&ObjectKey::new("~objects/f/0").unwrap()).await.unwrap();
        let object = ObjectKey::new("~objects/f/1").unwrap();
        let assigned = publication.assign(&object).await.unwrap();
        let body = (0..FIXED_PAGE_BYTES as usize + 9).map(|byte| (byte % 251) as u8).collect::<Vec<_>>();
        let layout = PageLayout::fixed(body.len() as u64);

        let mut source = LapsingSource { body: &body, clock: clock.clone(), lapse_after: FIXED_PAGE_BYTES as usize + 1, read: 0 };
        let mut sink = Vec::new();
        let stopped = seal_stream(&assigned, assigned.seal, &object, &layout, &mut source, &mut sink).unwrap();
        assert!(matches!(stopped, Err(LeaseEnded)), "the lease lapsed while the second chunk was read");
        let header = UnitHeader::parse(&object, &sink).unwrap();
        assert_eq!(header.sealed_length() - sink.len() as u64, 9 + 16, "the chunk read across the lapse is never encrypted");

        let renewed = publication.renewed(&object, assigned).await.unwrap();
        let mut sealed = Vec::new();
        seal_stream(&renewed, renewed.seal, &object, &layout, &mut &body[..], &mut sealed).unwrap().unwrap();
        assert_eq!(&open(&renewed.leased().unwrap(), &object, &sealed).unwrap()[..], &body[..],
            "the seal is retried under a fresh lease");
    }
}
