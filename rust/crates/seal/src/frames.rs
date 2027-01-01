use std::{
    borrow::Cow,
    cell::OnceCell,
    collections::BTreeSet,
    io::{Read, Write},
    marker::PhantomData,
    ops::Range,
};

use bytes::Bytes;
use rtdb_storage_encoding::page_layout::{Chunk, ChunkOf, PageLayout};
use rtdb_crypto::symmetric::{Aes256Gcm, GCM_NONCE_BYTES, GCM_TAG_BYTES, HmacSha256, hkdf_sha256};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::{Binding, KeyMaterial, KeySource, Sealed, chunk_nonce::{ChunkNonces, chunk_nonce}, frame_step, place::chunk_place};

const MAGIC: &[u8; 5] = b"RTDBF";
/// Frame container wire format version.
pub const FRAME_FORMAT: u8 = 1;
/// Fixed header size: magic (5) + format (1) + plaintext length (8) + salt (16) + pages (4) + chunks (4).
pub const FIXED_HEADER_BYTES: usize = MAGIC.len() + 1 + 8 + 16 + 4 + 4;
/// Each chunk-table entry: length (4) + chunk-of code (2) + starts-page flag (1).
const ENTRY_BYTES: usize = 4 + 2 + 1;
/// Sealed bytes added by the fixed header and one chunk's table entry and authentication tag.
pub const SINGLE_CHUNK_OVERHEAD: u64 = FIXED_HEADER_BYTES as u64 + ENTRY_BYTES as u64 + FRAME_TAG_BYTES;
/// AES-256-GCM authentication tag length per chunk.
pub const FRAME_TAG_BYTES: u64 = 16;
/// Maximum pages per framed object.
pub const MAX_FRAME_PAGES: u64 = 1 << 20;

/// Derives a deterministic 16-byte unit salt:
/// `HMAC-SHA256(salt_key, "rtdb/unit/salt/v1\0" || len(unit_name) || unit_name || plaintext_sha256 || layout_digest)[..16]`.
pub fn derive_unit_salt(
    salt_key: &[u8; 32],
    unit_name: &[u8],
    plaintext_sha256: &[u8; 32],
    layout_digest: &[u8; 32],
) -> [u8; 16] {
    let key = HmacSha256::new(salt_key);
    let mut ctx = key.context();
    ctx.update(b"rtdb/unit/salt/v1\0");
    ctx.update(&(unit_name.len() as u64).to_be_bytes());
    ctx.update(unit_name);
    ctx.update(plaintext_sha256);
    ctx.update(layout_digest);
    let mut salt = [0u8; 16];
    salt.copy_from_slice(&ctx.sign()[..16]);
    salt
}

/// A sealing stopped before encrypting a chunk because its key provider reported an ended lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseStopped;

/// A frame construction, I/O, or key access failure.
#[derive(Debug, thiserror::Error)]
pub enum FrameError<E> {
    #[error(transparent)]
    Envelope(#[from] Anomaly),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Key(E),
}

/// Supplies the chunk encryption key for `(page, of, salt)`.
pub trait FrameKeyProvider<S: KeySource> {
    type Error;

    /// Supplies a key only if every chunk uses it and its authority cannot expire.
    /// Leased and page- or column-specific providers must use the default, which
    /// requests a fresh `chunk_key` decision after each read.
    fn unleased_frame_key(&self, _salt: &[u8; 16]) -> std::result::Result<Option<KeyMaterial<S>>, Self::Error> {
        Ok(None)
    }

    /// Returning `Ok(None)` here ends the lease and stops sealing before this chunk.
    fn chunk_key(&self, page: u32, of: ChunkOf, salt: &[u8; 16])
        -> std::result::Result<Option<KeyMaterial<S>>, Self::Error>;
}

impl<S: KeySource> FrameKeyProvider<S> for KeyMaterial<S> {
    type Error = Anomaly;

    fn unleased_frame_key(&self, salt: &[u8; 16]) -> Result<Option<KeyMaterial<S>>> {
        let derived = hkdf_sha256::<32>(salt, self.expose(), &[b"rtdb/seal/frames/v1", S::DOMAIN.as_bytes()])
            .map_err(|_| invalid_frame("HKDF refused a frame key"))?;
        Ok(Some(KeyMaterial::from_zeroizing(derived)))
    }

    fn chunk_key(&self, _page: u32, _of: ChunkOf, salt: &[u8; 16]) -> Result<Option<KeyMaterial<S>>> {
        self.unleased_frame_key(salt)
    }
}

/// One operation on one frame. A leased provider never stores a schedule here.
enum FrameKeys<'a, S: KeySource, K> {
    Fixed { cipher: Aes256Gcm, _source: PhantomData<fn() -> S> },
    PerChunk(&'a K),
}

enum ChunkKey<'a, S: KeySource> {
    Fixed(&'a Aes256Gcm),
    Fresh(KeyMaterial<S>),
}

impl<'a, S: KeySource, K: FrameKeyProvider<S>> FrameKeys<'a, S, K> {
    fn new(keys: &'a K, salt: &[u8; 16]) -> std::result::Result<Self, K::Error> {
        Ok(match keys.unleased_frame_key(salt)? {
            Some(material) => Self::Fixed { cipher: Aes256Gcm::new(material.expose()), _source: PhantomData },
            None => Self::PerChunk(keys),
        })
    }

    fn chunk_key(&self, page: u32, of: ChunkOf, salt: &[u8; 16]) -> std::result::Result<Option<ChunkKey<'_, S>>, K::Error> {
        match self {
            Self::Fixed { cipher, .. } => Ok(Some(ChunkKey::Fixed(cipher))),
            Self::PerChunk(keys) => keys.chunk_key(page, of, salt).map(|key| key.map(ChunkKey::Fresh)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FrameEntry {
    start: u64,
    length: u32,
    code: u16,
    page: u32,
}

/// Parsed header and chunk table of a [`Frames`] ciphertext.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    length: u64,
    salt: [u8; 16],
    pages: u32,
    entries: Vec<FrameEntry>,
    digest: [u8; 32],
}

fn of_code(of: ChunkOf) -> Result<u16> {
    match of {
        ChunkOf::Page => Ok(0),
        ChunkOf::Column(column) => frame_step::column_code(column)
            .ok_or_else(|| invalid_frame("The frame column ordinal exceeds the chunk table encoding")),
    }
}

fn code_of(code: u16) -> ChunkOf {
    if frame_step::code_is_page(code) { ChunkOf::Page } else { ChunkOf::Column(code - 1) }
}

/// What the fixed header declares, before any of it is checked against the chunk table.
struct Counts {
    length: u64,
    salt: [u8; 16],
    pages: u32,
    chunks: u64,
}

fn parse_counts(prefix: &[u8]) -> Result<Counts> {
    fn field<const N: usize>(rest: &mut &[u8]) -> Result<[u8; N]> {
        let (field, tail) = rest
            .split_first_chunk()
            .ok_or_else(|| invalid_frame("The frame header is truncated"))?;
        *rest = tail;
        Ok(*field)
    }
    let mut rest = prefix
        .get(..FIXED_HEADER_BYTES)
        .ok_or_else(|| invalid_frame("The frame header is truncated"))?;
    if field::<{ MAGIC.len() }>(&mut rest)? != *MAGIC || field::<1>(&mut rest)? != [FRAME_FORMAT] {
        return Err(invalid_frame("The frame header magic or format is invalid"));
    }
    let length = u64::from_be_bytes(field(&mut rest)?);
    let salt = field(&mut rest)?;
    let pages = u32::from_be_bytes(field(&mut rest)?);
    let chunks = u32::from_be_bytes(field(&mut rest)?);
    if !frame_step::counts_valid(pages, chunks) {
        return Err(invalid_frame("The frame page or chunk counts exceed bounds"));
    }
    Ok(Counts { length, salt, pages, chunks: u64::from(chunks) })
}

/// Page count declared by the fixed frame header.
pub fn frame_page_count(prefix: &[u8]) -> Result<u32> {
    parse_counts(prefix).map(|counts| counts.pages)
}

/// Total header byte length (fixed header + chunk table) from at least [`FIXED_HEADER_BYTES`].
pub fn frame_header_bytes(prefix: &[u8]) -> Result<usize> {
    let Counts { length, chunks, .. } = parse_counts(prefix)?;
    let header = frame_step::header_bytes_for(chunks)
        .ok_or_else(|| invalid_frame("The stored frame length overflows"))?;
    stored_length(header, length, chunks)?;
    Ok(header as usize)
}

/// Total stored byte length of a [`Frames`] object from at least [`FIXED_HEADER_BYTES`].
pub fn frame_stored_length(prefix: &[u8]) -> Result<u64> {
    let Counts { length, chunks, .. } = parse_counts(prefix)?;
    let header = frame_step::header_bytes_for(chunks)
        .ok_or_else(|| invalid_frame("The stored frame length overflows"))?;
    stored_length(header, length, chunks)
}

fn stored_length(header: u64, plaintext: u64, chunks: u64) -> Result<u64> {
    frame_step::stored_length(header, plaintext, chunks)
        .ok_or_else(|| invalid_frame("The stored frame length overflows"))
}

/// The chunk table of `layout`, and the plaintext bytes that it covers.
fn lay_out(layout: &PageLayout, chunk_count: usize) -> Result<(Vec<FrameEntry>, u64)> {
    let mut entries = Vec::with_capacity(chunk_count);
    let mut start = 0u64;
    for (page, chunks) in layout.pages().iter().enumerate() {
        for Chunk { length, of } in chunks {
            entries.push(FrameEntry { start, length: *length, code: of_code(*of)?, page: page as u32 });
            start = frame_step::chunk_end(start, *length)
                .ok_or_else(|| invalid_frame("Frame plaintext length overflow"))?;
        }
    }
    Ok((entries, start))
}

/// The entries that a stored chunk table states, the plaintext bytes that they cover, and the last page that they begin.
fn parse_table(table: &[u8]) -> Result<(Vec<FrameEntry>, u64, Option<u32>)> {
    let (rows, _) = table.as_chunks::<ENTRY_BYTES>();
    let mut entries = Vec::with_capacity(rows.len());
    let (mut start, mut page) = (0u64, None::<u32>);
    for &[a, b, c, d, high, low, starts_page] in rows {
        let length = u32::from_be_bytes([a, b, c, d]);
        let current = frame_step::next_entry_page(starts_page, page)
            .ok_or_else(|| invalid_frame("A frame page boundary is malformed"))?;
        page = Some(current);
        entries.push(FrameEntry { start, length, code: u16::from_be_bytes([high, low]), page: current });
        start = frame_step::chunk_end(start, length)
            .ok_or_else(|| invalid_frame("Frame chunk offsets overflow"))?;
    }
    Ok((entries, start, page))
}

impl FrameHeader {
    fn build(layout: &PageLayout, salt: [u8; 16]) -> Result<(Self, Vec<u8>)> {
        let pages = u32::try_from(layout.page_count())
            .map_err(|_| invalid_frame("Frame page count exceeds u32"))?;
        let chunks = layout.chunk_count();
        if !frame_step::layout_counts_valid(layout.page_count(), chunks) {
            return Err(invalid_frame("Frame layout exceeds page or chunk limits"));
        }
        let (entries, length) = lay_out(layout, chunks)?;
        let mut header = Self {
            length,
            salt,
            pages,
            entries,
            digest: [0; 32],
        };
        let encoded = header.encode();
        header.digest = sha256(&encoded);
        Ok((header, encoded))
    }

    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let Counts { length, salt, pages, chunks } = parse_counts(bytes)?;
        let end = FIXED_HEADER_BYTES + chunks as usize * ENTRY_BYTES;
        stored_length(end as u64, length, chunks)?;
        let encoded = bytes
            .get(..end)
            .ok_or_else(|| invalid_frame("The frame chunk table is truncated"))?;
        let table = encoded
            .get(FIXED_HEADER_BYTES..)
            .ok_or_else(|| invalid_frame("The frame chunk table is truncated"))?;
        let (entries, start, page) = parse_table(table)?;
        if !frame_step::table_tiles(start, length, page, pages) {
            return Err(invalid_frame("A frame chunk table does not tile its plaintext"));
        }
        Ok(Self {
            length,
            salt,
            pages,
            entries,
            digest: sha256(encoded),
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.header_bytes());
        bytes.extend_from_slice(MAGIC);
        bytes.push(FRAME_FORMAT);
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

    pub fn header_bytes(&self) -> usize {
        FIXED_HEADER_BYTES + self.entries.len() * ENTRY_BYTES
    }

    pub fn plaintext_length(&self) -> u64 {
        self.length
    }

    pub fn page_count(&self) -> u32 {
        self.pages
    }

    pub fn chunk_count(&self) -> usize {
        self.entries.len()
    }

    /// Compare the ordered page and column assignments, including empty chunks.
    /// The salt belongs to the original upload and may differ on a retry.
    pub fn matches_layout(&self, layout: &PageLayout) -> bool {
        let expected = layout.pages().iter().enumerate().flat_map(|(page, chunks)| {
            chunks.iter().map(move |chunk| (page, chunk.length, chunk.of))
        });
        self.entries.iter().map(|entry| (entry.page as usize, entry.length, code_of(entry.code))).eq(expected)
    }

    pub fn salt(&self) -> &[u8; 16] {
        &self.salt
    }

    pub fn sealed_length(&self) -> Result<u64> {
        stored_length(self.header_bytes() as u64, self.length, self.entries.len() as u64)
    }

    pub fn page_range(&self, page: u32) -> Option<Range<u64>> {
        if page >= self.pages {
            return None;
        }
        // Every page has a chunk, even a page with no plaintext.
        let chunks = if self.entries.len() == self.pages as usize {
            std::slice::from_ref(self.entries.get(page as usize)?)
        } else {
            let first = self.entries.partition_point(|entry| entry.page < page);
            let after = self.entries.partition_point(|entry| entry.page <= page);
            self.entries.get(first..after)?
        };
        let last = chunks.last()?;
        Some(chunks.first()?.start..frame_step::chunk_end(last.start, last.length)?)
    }

    pub fn covering(&self, range: &Range<u64>) -> Result<Range<usize>> {
        if !frame_step::plaintext_range_valid(range.start, range.end, self.length) {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_RANGE,
                format!(
                    "Range {}..{} exceeds plaintext length {}",
                    range.start, range.end, self.length
                ),
            ));
        }
        if range.start == range.end {
            return Ok(0..0);
        }
        let first = self
            .entries
            .partition_point(|entry| entry.start + u64::from(entry.length) <= range.start);
        let last = self.entries.partition_point(|entry| entry.start < range.end);
        Ok(first..last.max(first))
    }

    fn entries_at(&self, chunks: Range<usize>) -> Result<&[FrameEntry]> {
        self.entries
            .get(chunks)
            .ok_or_else(|| invalid_frame("The frame chunk range is outside its header"))
    }

    pub fn pages_covering(&self, ranges: &[Range<u64>]) -> Result<BTreeSet<u32>> {
        let mut pages = BTreeSet::new();
        for range in ranges {
            let entries = self.entries_at(self.covering(range)?)?;
            if let (Some(first), Some(last)) = (entries.first(), entries.last()) {
                // The validated table advances by exactly one at each page boundary.
                pages.extend(first.page..=last.page);
            }
        }
        Ok(pages)
    }

    pub fn physical(&self, chunks: &Range<usize>) -> Range<u64> {
        let offset = |chunk: usize| {
            let start = self.entries.get(chunk).map_or(self.length, |entry| entry.start);
            self.header_bytes() as u64 + start + chunk as u64 * GCM_TAG_BYTES as u64
        };
        offset(chunks.start)..offset(chunks.end)
    }

    /// Canonical digest of the chunk table for deterministic salt derivation.
    pub fn layout_digest(layout: &PageLayout) -> Result<[u8; 32]> {
        let mut ctx = Sha256::new();
        ctx.update(&(layout.page_count() as u64).to_be_bytes());
        for chunks in layout.pages() {
            ctx.update(&(chunks.len() as u64).to_be_bytes());
            for chunk in chunks {
                ctx.update(&chunk.length.to_be_bytes());
                ctx.update(&of_code(chunk.of)?.to_be_bytes());
            }
        }
        Ok(ctx.finalize().into())
    }
}

/// Chunked, range-openable AES-256-GCM construction typed by [`KeySource`].
pub struct Frames;

impl Frames {
    /// Seals `plaintext` under a salt derived from the key, the binding and the content. Whatever state the caller
    /// repeats, as a machine restored from a snapshot does, one salt seals one plaintext.
    pub fn seal_derived<S: KeySource>(
        key: &KeyMaterial<S>, binding: &Binding, layout: &PageLayout, plaintext: &[u8],
    ) -> std::result::Result<Sealed<S>, FrameError<Anomaly>> {
        let salt_key = hkdf_sha256::<32>(&[], key.expose(), &[b"rtdb/seal/frame-salt-key/v1", S::DOMAIN.as_bytes()])
            .map_err(|_| invalid_frame("HKDF refused a frame salt key"))?;
        let salt = derive_unit_salt(
            &salt_key, binding.as_bytes(), &sha256(plaintext), &FrameHeader::layout_digest(layout)?,
        );
        Self::seal(key, binding, layout, salt, plaintext)?
            .map_err(|LeaseStopped| invalid_frame("A held frame key stopped").into())
    }

    /// `salt` must differ between two plaintexts under one key: derive it from the plaintext's digest.
    pub fn seal<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        layout: &PageLayout,
        salt: [u8; 16],
        plaintext: &[u8],
    ) -> std::result::Result<std::result::Result<Sealed<S>, LeaseStopped>, FrameError<K::Error>> {
        if layout.length() != plaintext.len() as u64 {
            return Err(invalid_frame("The page layout does not tile its plaintext").into());
        }
        let (header, mut out) = FrameHeader::build(layout, salt)?;
        let length = usize::try_from(header.sealed_length()?)
            .map_err(|_| invalid_frame("The stored frame length overflows"))?;
        out.try_reserve_exact(length - out.len())
            .map_err(|_| invalid_frame("The stored frame exceeds memory limits"))?;
        Ok(Self::seal_chunks(keys, binding, header, &mut &plaintext[..], &mut out)?
            .map(|_| Sealed::from_bytes(out)))
    }

    /// Writes the frame header and chunks and returns the total stored length. `salt` is as in [`Self::seal`].
    pub fn seal_stream<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        layout: &PageLayout,
        salt: [u8; 16],
        source: &mut impl Read,
        sink: &mut impl Write,
    ) -> std::result::Result<std::result::Result<u64, LeaseStopped>, FrameError<K::Error>> {
        let (header, encoded) = FrameHeader::build(layout, salt)?;
        let length = header.sealed_length()?;
        sink.write_all(&encoded)?;
        drop(encoded);
        Ok(Self::seal_chunks(keys, binding, header, source, sink)?.map(|()| length))
    }

    fn seal_chunks<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        header: FrameHeader,
        source: &mut impl Read,
        sink: &mut impl Write,
    ) -> std::result::Result<std::result::Result<(), LeaseStopped>, FrameError<K::Error>> {
        let largest = header.entries.iter().map(|entry| entry.length).max().unwrap_or_default();
        let capacity = usize::try_from(frame_step::sealed_chunk_bytes(largest))
            .map_err(|_| invalid_frame("Frame chunk length overflows"))?;
        let mut buffer = Zeroizing::new(Vec::with_capacity(capacity));
        let keys = FrameKeys::<S, K>::new(keys, &header.salt).map_err(FrameError::Key)?;
        let binding = &SealingBinding { place: binding, nonfinal: OnceCell::new() };
        let mut nonces = ChunkNonces::new();
        for (chunk, entry) in header.entries.iter().enumerate() {
            buffer.resize(entry.length as usize, 0);
            source.read_exact(&mut buffer)?;
            let Some(material) = keys.chunk_key(entry.page, code_of(entry.code), &header.salt)
                .map_err(FrameError::Key)? else {
                return Ok(Err(LeaseStopped));
            };
            let nonce = nonces.draw().ok_or_else(|| invalid_frame("Frame layout exceeds chunk limits"))?;
            seal_chunk(&material, &header, binding, chunk, nonce, &mut buffer)?;
            sink.write_all(&buffer)?;
        }
        exhausted(source).map(Ok)
    }

    pub fn open<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        sealed: &Sealed<S>,
    ) -> std::result::Result<Bytes, FrameError<K::Error>> {
        let raw = sealed.as_bytes();
        let header = FrameHeader::parse(raw)?;
        let chunks = raw
            .get(header.header_bytes()..)
            .ok_or_else(|| invalid_frame("The frame chunk table is truncated"))?;
        Self::open_body(keys, binding, &header, chunks)
    }

    /// Opens every chunk following a parsed header, including the chunk of an empty frame.
    pub fn open_body<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        header: &FrameHeader,
        sealed_chunks: &[u8],
    ) -> std::result::Result<Bytes, FrameError<K::Error>> {
        if sealed_chunks.len() as u64 != header.sealed_length()? - header.header_bytes() as u64 {
            return Err(invalid_frame("The framed ciphertext length differs from its header").into());
        }
        open_chunks(keys, binding, header, 0..header.entries.len(), sealed_chunks).map(Bytes::from_owner)
    }

    /// Opens exactly the stored chunks in `chunks`, including any with zero plaintext bytes. The opened bytes are zeroed
    /// when their last holder drops them, as those of [`Self::open_body`] and [`Self::open_range`] are: freed memory
    /// keeps no copy of them. What a reader decodes or copies out of them is its own.
    pub fn open_chunks<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        header: &FrameHeader,
        chunks: Range<usize>,
        sealed_chunks: &[u8],
    ) -> std::result::Result<Zeroizing<Vec<u8>>, FrameError<K::Error>> {
        if !frame_step::chunk_range_valid(chunks.start, chunks.end, header.chunk_count()) {
            return Err(invalid_frame("The frame chunk range is outside its header").into());
        }
        open_chunks(keys, binding, header, chunks, sealed_chunks)
    }

    pub fn open_range<S: KeySource, K: FrameKeyProvider<S>>(
        keys: &K,
        binding: &Binding,
        header: &FrameHeader,
        range: Range<u64>,
        sealed_chunks: &[u8],
    ) -> std::result::Result<Bytes, FrameError<K::Error>> {
        let chunks = header.covering(&range)?;
        let Some(first) = header.entries_at(chunks.clone())?.first().map(|entry| entry.start) else {
            return Ok(Bytes::new());
        };
        let plaintext = Bytes::from_owner(open_chunks(keys, binding, header, chunks, sealed_chunks)?);
        let start = usize::try_from(range.start - first)
            .map_err(|_| invalid_frame("Frame range offset overflows"))?;
        let end = usize::try_from(range.end - first)
            .map_err(|_| invalid_frame("Frame range offset overflows"))?;
        if end > plaintext.len() {
            return Err(invalid_frame("Frame chunks are shorter than the header claims").into());
        }
        Ok(plaintext.slice(start..end))
    }
}

/// Refuses a source that holds more than its layout tiles.
fn exhausted<E>(source: &mut impl Read) -> std::result::Result<(), FrameError<E>> {
    if source.read(&mut [0u8])? != 0 {
        return Err(invalid_frame("The stream source is longer than its page layout").into());
    }
    Ok(())
}

/// The sealed bytes of the next chunk, which holds `length` plaintext bytes, and those after it.
fn split_chunk(rest: &[u8], length: u32) -> Result<(&[u8], &[u8])> {
    let sealed = usize::try_from(frame_step::sealed_chunk_bytes(length))
        .map_err(|_| invalid_frame("Frame chunk length overflows"))?;
    rest.split_at_checked(sealed).ok_or_else(|| invalid_frame("A frame chunk is truncated"))
}

fn encode_chunk_aad<S: KeySource>(header: &FrameHeader, binding: &Binding, chunk: usize) -> Vec<u8> {
    let last = frame_step::is_final_chunk(chunk, header.entries.len());
    chunk_place(&header.digest, last, S::DOMAIN.as_bytes(), binding.as_bytes())
}

/// All nonfinal chunks in one sealing authenticate the same place.
struct SealingBinding<'a> {
    place: &'a Binding,
    nonfinal: OnceCell<Vec<u8>>,
}

fn chunk_aad<'a, S: KeySource>(header: &FrameHeader, binding: &'a SealingBinding<'_>, chunk: usize) -> Cow<'a, [u8]> {
    let encode = || encode_chunk_aad::<S>(header, binding.place, chunk);
    if frame_step::is_final_chunk(chunk, header.entries.len()) {
        Cow::Owned(encode())
    } else {
        Cow::Borrowed(binding.nonfinal.get_or_init(encode).as_slice())
    }
}

fn seal_chunk<S: KeySource>(
    material: &ChunkKey<'_, S>,
    header: &FrameHeader,
    binding: &SealingBinding<'_>,
    chunk: usize,
    nonce: [u8; GCM_NONCE_BYTES],
    buffer: &mut Vec<u8>,
) -> Result<()> {
    match material {
        ChunkKey::Fresh(material) => Aes256Gcm::new(material.expose())
            .seal_in_place_append_tag(nonce, &chunk_aad::<S>(header, binding, chunk), buffer),
        ChunkKey::Fixed(cipher) => cipher
            .seal_in_place_append_tag(nonce, &chunk_aad::<S>(header, binding, chunk), buffer),
    }.map_err(|_| invalid_frame("AES-256-GCM refused a frame chunk"))
}

fn open_chunks<S: KeySource, K: FrameKeyProvider<S>>(
    keys: &K,
    binding: &Binding,
    header: &FrameHeader,
    chunks: Range<usize>,
    sealed_chunks: &[u8],
) -> std::result::Result<Zeroizing<Vec<u8>>, FrameError<K::Error>> {
    // Reserve all plaintext up front so reallocation never leaves an earlier copy behind.
    let entries = header.entries_at(chunks.clone())?;
    if let (Some(first), Some(last)) = (entries.first(), entries.last())
        && usize::try_from(last.start - first.start + u64::from(last.length)).is_err()
    {
        return Err(invalid_frame("Frame plaintext length overflows").into());
    }
    let first_chunk = chunks.start;
    let lengths = || entries.iter().map(|entry| entry.length as usize);
    let mut plaintext = Zeroizing::new(Vec::with_capacity(lengths().sum::<usize>().min(sealed_chunks.len())));
    let mut buffer = Zeroizing::new(encode_chunk_aad::<S>(header, binding, first_chunk));
    let keys = FrameKeys::<S, K>::new(keys, &header.salt).map_err(FrameError::Key)?;
    let mut rest = sealed_chunks;
    for (chunk, entry) in chunks.zip(entries) {
        let (bytes, tail) = split_chunk(rest, entry.length)?;
        let material = keys
            .chunk_key(entry.page, code_of(entry.code), &header.salt)
            .map_err(FrameError::Key)?
            .ok_or_else(|| invalid_frame("Frame key unavailable"))?;
        // Only the absolute final chunk authenticates a different end marker.
        if chunk != first_chunk && frame_step::is_final_chunk(chunk, header.entries.len()) {
            buffer = Zeroizing::new(encode_chunk_aad::<S>(header, binding, chunk));
        }
        let (body, tag) = bytes.split_last_chunk::<GCM_TAG_BYTES>()
            .ok_or_else(|| invalid_frame("A frame chunk is truncated"))?;
        let start = plaintext.len();
        plaintext.extend_from_slice(body);
        let destination = plaintext.get_mut(start..).ok_or_else(|| invalid_frame("Frame chunk offset overflows"))?;
        let nonce = chunk_nonce(chunk as u64);
        match material {
            ChunkKey::Fixed(cipher) => cipher.open_detached(nonce, &buffer, tag, destination),
            ChunkKey::Fresh(key) => Aes256Gcm::new(key.expose()).open_detached(nonce, &buffer, tag, destination),
        }.map_err(|_| invalid_frame("A frame chunk failed authentication"))?;
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(invalid_frame("A frame read returned trailing bytes").into());
    }
    Ok(plaintext)
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn invalid_frame(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ENVELOPE, message)
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::page_layout::FIXED_PAGE_BYTES;

    use crate::errors::INVALID_ENVELOPE;

    use super::*;

    struct ScratchSource;
    impl KeySource for ScratchSource {
        const DOMAIN: &'static str = "rtdb/test/scratch";
    }

    struct UnitSource;
    impl KeySource for UnitSource {
        const DOMAIN: &'static str = "rtdb/test/unit";
    }

    #[test]
    fn page_search_keeps_empty_pages_and_all_chunks_of_a_page_together() {
        let column = |length| Chunk { length, of: ChunkOf::Column(0) };
        let layout = PageLayout::new(vec![
            vec![column(0), column(3), column(1)],
            vec![column(0)],
            vec![column(2), column(0), column(4)],
            vec![column(0)],
        ]).unwrap();
        let (built, encoded) = FrameHeader::build(&layout, [0; 16]).unwrap();
        let header = FrameHeader::parse(&encoded).unwrap();
        assert_eq!(header, built);
        assert_eq!(header.page_range(0), Some(0..4));
        assert_eq!(header.page_range(1), Some(4..4));
        assert_eq!(header.page_range(2), Some(4..10));
        assert_eq!(header.page_range(3), Some(10..10));
        assert_eq!(header.page_range(4), None);
        assert_eq!(header.page_range(u32::MAX), None);
        assert_eq!(header.pages_covering(&[1..7, 6..10]).unwrap(), BTreeSet::from([0, 1, 2]));
        assert_eq!(header.pages_covering(&[0..4, 4..4, 4..10]).unwrap(), BTreeSet::from([0, 2]));
        assert!(header.pages_covering(&[4..4, 10..10]).unwrap().is_empty());
        assert!(header.pages_covering(&[0..1, 10..11]).is_err());

        let (fixed, _) = FrameHeader::build(&PageLayout::fixed(FIXED_PAGE_BYTES + 9), [0; 16]).unwrap();
        assert_eq!(fixed.page_range(1), Some(FIXED_PAGE_BYTES..FIXED_PAGE_BYTES + 9));
        assert_eq!(fixed.page_range(2), None);
    }

    #[test]
    fn frame_layout_refuses_the_reserved_column_overflow() {
        let layout = |ordinal| {
            PageLayout::new(vec![vec![Chunk { length: 1, of: ChunkOf::Column(ordinal) }]]).unwrap()
        };
        let key = KeyMaterial::<UnitSource>::new([0x42; 32]);
        let binding = Binding::new("test/column");
        let salt = [0; 16];
        let last = layout(u16::MAX - 1);
        let sealed = Frames::seal(&key, &binding, &last, salt, b"a").unwrap().unwrap();
        let header = FrameHeader::parse(sealed.as_bytes()).unwrap();
        assert_eq!(code_of(header.entries[0].code), ChunkOf::Column(u16::MAX - 1));

        let invalid = layout(u16::MAX);
        assert_eq!(FrameHeader::layout_digest(&invalid).unwrap_err().code, INVALID_ENVELOPE);
        let refused = Frames::seal(&key, &binding, &invalid, [0; 16], b"a");
        assert!(matches!(refused, Err(FrameError::Envelope(error)) if error.code == INVALID_ENVELOPE));
    }

    #[test]
    fn frame_length_overflow_is_refused_before_reading_the_chunk_table() {
        let (mut header, _) = FrameHeader::build(&PageLayout::fixed(1), [0; 16]).unwrap();
        header.length = u64::MAX;
        let bytes = header.encode();
        let prefix = &bytes[..FIXED_HEADER_BYTES];
        assert_eq!(frame_header_bytes(prefix).unwrap_err().code, INVALID_ENVELOPE);
        assert_eq!(frame_stored_length(prefix).unwrap_err().code, INVALID_ENVELOPE);
        assert_eq!(FrameHeader::parse(&bytes[..FIXED_HEADER_BYTES]).unwrap_err().code, INVALID_ENVELOPE);
        assert_eq!(header.sealed_length().unwrap_err().code, INVALID_ENVELOPE);
    }

    #[test]
    fn frame_aad_delimits_the_key_source_domain() {
        let (header, _) = FrameHeader::build(&PageLayout::fixed(1), [0; 16]).unwrap();
        let binding = Binding::new("test/binding").with_u64(42);
        let mut expected = header.digest.to_vec();
        expected.push(1);
        expected.extend_from_slice(&(UnitSource::DOMAIN.len() as u64).to_be_bytes());
        expected.extend_from_slice(UnitSource::DOMAIN.as_bytes());
        expected.extend_from_slice(binding.as_bytes());
        assert_eq!(encode_chunk_aad::<UnitSource>(&header, &binding, 0), expected);
    }

    #[test]
    fn nonfinal_chunks_share_one_framed_place_and_the_final_marker_is_distinct() {
        let (header, _) = FrameHeader::build(&PageLayout::fixed(FIXED_PAGE_BYTES * 3), [3; 16]).unwrap();
        let place = Binding::new("test/places").with_part(&[7; 257]);
        let binding = SealingBinding { place: &place, nonfinal: OnceCell::new() };
        let first = chunk_aad::<UnitSource>(&header, &binding, 0);
        let second = chunk_aad::<UnitSource>(&header, &binding, 1);
        let last = chunk_aad::<UnitSource>(&header, &binding, 2);
        assert_eq!(first.as_ptr(), second.as_ptr());
        assert_eq!(first.len(), 41 + UnitSource::DOMAIN.len() + place.as_bytes().len());
        assert_eq!(first[32], 0);
        assert_eq!(last[32], 1);
        assert_eq!(first[..32], last[..32]);
        assert_eq!(first[33..], last[33..]);
        assert_eq!(last.as_ref(), encode_chunk_aad::<UnitSource>(&header, &place, 2));
        let purpose = b"test/places";
        assert_eq!(&place.as_bytes()[..8], &(purpose.len() as u64).to_be_bytes());
        assert!(place.as_bytes()[8..].starts_with(purpose));
    }

    #[test]
    fn frames_round_trip_whole_and_by_range_with_a_derived_salt() {
        let key = KeyMaterial::<UnitSource>::new([0x77; 32]);
        let binding = Binding::new("test/unit").with_str("u/0");
        let body: Vec<u8> = (0..(2 * FIXED_PAGE_BYTES as usize + 19))
            .map(|i| (i % 251) as u8)
            .collect();
        let layout = PageLayout::fixed(body.len() as u64);
        let layout_digest = FrameHeader::layout_digest(&layout).unwrap();
        let salt = derive_unit_salt(&[0x55; 32], b"u/0", &sha256(&body), &layout_digest);

        let sealed_a = Frames::seal(&key, &binding, &layout, salt, &body)
            .unwrap()
            .unwrap();
        let sealed_b = Frames::seal(&key, &binding, &layout, salt, &body)
            .unwrap()
            .unwrap();
        assert_eq!(sealed_a, sealed_b, "derived salt sealing is deterministic");
        assert_eq!(
            frame_stored_length(&sealed_a.as_bytes()[..FIXED_HEADER_BYTES]).unwrap(),
            sealed_a.len() as u64
        );
        assert_eq!(&Frames::open(&key, &binding, &sealed_a).unwrap()[..], &body[..]);

        let header = FrameHeader::parse(sealed_a.as_bytes()).unwrap();
        let range = (FIXED_PAGE_BYTES - 10)..(FIXED_PAGE_BYTES + 25);
        let physical = header.physical(&header.covering(&range).unwrap());
        let slice = &sealed_a.as_bytes()[physical.start as usize..physical.end as usize];
        assert_eq!(
            &Frames::open_range(&key, &binding, &header, range.clone(), slice).unwrap()[..],
            &body[range.start as usize..range.end as usize]
        );

    }

    #[test]
    fn a_repeated_key_and_binding_share_a_salt_only_for_one_plaintext() {
        let key = KeyMaterial::<ScratchSource>::new([0x88; 32]);
        let binding = Binding::new("test/scratch").with_u64(1);
        let seal = |binding: &Binding, body: &[u8]| {
            Frames::seal_derived(&key, binding, &PageLayout::fixed(body.len() as u64), body).unwrap()
        };
        let salt = |sealed: &Sealed<ScratchSource>| *FrameHeader::parse(sealed.as_bytes()).unwrap().salt();
        let first = seal(&binding, b"before the snapshot");
        assert_eq!(first, seal(&binding, b"before the snapshot"));
        assert_ne!(salt(&first), salt(&seal(&binding, b"after it, resumed 1")));
        assert_ne!(salt(&first), salt(&seal(&Binding::new("test/scratch").with_u64(2), b"before the snapshot")));
        assert_eq!(&Frames::open(&key, &binding, &first).unwrap()[..], b"before the snapshot");
    }

    #[test]
    fn frame_authentication_refuses_wrong_key_binding_and_every_body_or_tag_bit() {
        let key = KeyMaterial::<UnitSource>::new([7; 32]);
        let other = KeyMaterial::<UnitSource>::new([8; 32]);
        let binding = Binding::new("test/unit");
        let body = b"chunk";
        let layout = PageLayout::fixed(body.len() as u64);
        let sealed = Frames::seal(&key, &binding, &layout, [1; 16], body)
            .unwrap()
            .unwrap();
        let refused = |key: &KeyMaterial<UnitSource>, binding: &Binding, bytes: &Sealed<UnitSource>| {
            assert!(matches!(Frames::open(key, binding, bytes),
                Err(FrameError::Envelope(error)) if error.code == INVALID_ENVELOPE));
        };
        refused(&other, &binding, &sealed);
        refused(&key, &Binding::new("test/other"), &sealed);
        let start = frame_header_bytes(sealed.as_bytes()).unwrap();
        assert_eq!(sealed.len() - start, body.len() + GCM_TAG_BYTES);
        for index in start..sealed.len() {
            for bit in 0..8 {
                let mut bytes = sealed.as_bytes().to_vec();
                bytes[index] ^= 1 << bit;
                refused(&key, &binding, &Sealed::<UnitSource>::from_bytes(bytes));
            }
        }
    }

    #[test]
    fn every_chunk_window_authenticates_its_absolute_position_and_empty_tags() {
        let chunk = |length| Chunk { length, of: ChunkOf::Page };
        let layout = PageLayout::new(vec![vec![chunk(1), chunk(0)], vec![chunk(2), chunk(3), chunk(0)]]).unwrap();
        let key = KeyMaterial::<UnitSource>::new([9; 32]);
        let binding = Binding::new("test/windows");
        let body = b"abcdef";
        let sealed = Frames::seal(&key, &binding, &layout, [7; 16], body).unwrap().unwrap();
        let header = FrameHeader::parse(sealed.as_bytes()).unwrap();
        let offsets = [0, 1, 1, 3, 6, 6];
        for start in 0..header.chunk_count() {
            for end in start + 1..=header.chunk_count() {
                let physical = header.physical(&(start..end));
                let window = &sealed.as_bytes()[physical.start as usize..physical.end as usize];
                let open = |bytes: &[u8]| Frames::open_chunks(&key, &binding, &header, start..end, bytes);
                assert_eq!(open(window).unwrap().as_slice(), &body[offsets[start]..offsets[end]]);
                assert!(open(&window[1..]).is_err());
                let mut damaged = window.to_vec();
                *damaged.last_mut().unwrap() ^= 1;
                assert!(open(&damaged).is_err());
                let mut extra = window.to_vec();
                extra.push(0);
                assert!(open(&extra).is_err());
            }
        }
        let empty = header.physical(&(1..2));
        let tag = &sealed.as_bytes()[empty.start as usize..empty.end as usize];
        assert!(Frames::open_chunks(&key, &binding, &header, 4..5, tag).is_err());
    }

    #[test]
    fn frames_refuse_wrong_binding_wrong_source_and_truncation() {
        let key = KeyMaterial::<UnitSource>::new([0x99; 32]);
        let binding = Binding::new("test/unit").with_str("a");
        let body = vec![42u8; FIXED_PAGE_BYTES as usize + 5];
        let layout = PageLayout::fixed(body.len() as u64);
        let sealed = Frames::seal(&key, &binding, &layout, [1; 16], &body)
            .unwrap()
            .unwrap();

        assert!(Frames::open(&key, &Binding::new("test/unit").with_str("b"), &sealed).is_err());

        let other_key = KeyMaterial::<ScratchSource>::new([0x99; 32]);
        let recast = Sealed::<ScratchSource>::from_bytes(sealed.clone().into_bytes());
        assert!(Frames::open(&other_key, &binding, &recast).is_err());

        let header = FrameHeader::parse(sealed.as_bytes()).unwrap();
        let mut truncated = header.clone();
        truncated.entries.truncate(1);
        truncated.pages = 1;
        truncated.length = FIXED_PAGE_BYTES;
        let first = header.physical(&(0..1));
        let mut bytes = truncated.encode();
        bytes.extend_from_slice(&sealed.as_bytes()[first.start as usize..first.end as usize]);
        assert!(Frames::open(&key, &binding, &Sealed::<UnitSource>::from_bytes(bytes)).is_err());
    }

    #[test]
    fn only_unleased_frames_prepare_one_key_per_operation() {
        use std::cell::{Cell, RefCell};

        struct Fixed(KeyMaterial<UnitSource>, Cell<usize>);
        impl FrameKeyProvider<UnitSource> for Fixed {
            type Error = Anomaly;

            fn unleased_frame_key(&self, salt: &[u8; 16]) -> Result<Option<KeyMaterial<UnitSource>>> {
                self.1.set(self.1.get() + 1);
                self.0.unleased_frame_key(salt)
            }

            fn chunk_key(&self, _: u32, _: ChunkOf, _: &[u8; 16]) -> Result<Option<KeyMaterial<UnitSource>>> {
                panic!("unexpected key derivation")
            }
        }

        struct Checked<'a>(&'a KeyMaterial<UnitSource>, RefCell<Vec<(u32, ChunkOf)>>);
        impl FrameKeyProvider<UnitSource> for Checked<'_> {
            type Error = Anomaly;

            fn chunk_key(&self, page: u32, of: ChunkOf, salt: &[u8; 16]) -> Result<Option<KeyMaterial<UnitSource>>> {
                self.1.borrow_mut().push((page, of));
                self.0.chunk_key(page, of, salt)
            }
        }

        let fixed = Fixed(KeyMaterial::new([0xab; 32]), Cell::new(0));
        let checked = Checked(&fixed.0, RefCell::new(Vec::new()));
        let layout = PageLayout::new(vec![
            vec![Chunk { length: 1, of: ChunkOf::Page }, Chunk { length: 0, of: ChunkOf::Column(3) }],
            vec![Chunk { length: 2, of: ChunkOf::Column(1) }],
        ]).unwrap();
        let expected = [(0, ChunkOf::Page), (0, ChunkOf::Column(3)), (1, ChunkOf::Column(1))];
        let binding = Binding::new("test/keys");
        let sealed = Frames::seal(&fixed, &binding, &layout, [1; 16], b"abc").unwrap().unwrap();
        assert_eq!(fixed.1.get(), 1);
        assert_eq!(sealed, Frames::seal(&checked, &binding, &layout, [1; 16], b"abc").unwrap().unwrap());
        assert_eq!(checked.1.take(), expected);
        assert_eq!(Frames::open(&fixed, &binding, &sealed).unwrap().as_ref(), b"abc");
        assert_eq!(fixed.1.get(), 2);
        assert_eq!(Frames::open(&checked, &binding, &sealed).unwrap().as_ref(), b"abc");
        assert_eq!(checked.1.take(), expected);
        let next = Frames::seal(&fixed, &binding, &layout, [2; 16], b"abc").unwrap().unwrap();
        assert_eq!(fixed.1.get(), 3);
        assert_eq!(Frames::open(&checked, &binding, &next).unwrap().as_ref(), b"abc");
    }

    #[test]
    fn lease_ending_during_read_stops_before_writing_that_chunk() {
        use std::cell::Cell;

        struct Source<'a>(&'a Cell<usize>);
        impl Read for Source<'_> {
            fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                self.0.set(self.0.get() + 1);
                bytes.fill(1);
                Ok(bytes.len())
            }
        }

        struct Lease<'a>(&'a Cell<usize>);
        impl FrameKeyProvider<UnitSource> for Lease<'_> {
            type Error = Anomaly;

            fn chunk_key(&self, page: u32, _: ChunkOf, _: &[u8; 16]) -> Result<Option<KeyMaterial<UnitSource>>> {
                assert_eq!(self.0.get(), page as usize + 1);
                Ok((self.0.get() < 2).then(|| KeyMaterial::new([7; 32])))
            }
        }

        let reads = Cell::new(0);
        let layout = PageLayout::new(vec![vec![Chunk { length: 1, of: ChunkOf::Page }]; 3]).unwrap();
        let mut out = Vec::new();
        let sealed = Frames::seal_stream(
            &Lease(&reads), &Binding::new("test/lease"), &layout, [3; 16], &mut Source(&reads), &mut out,
        ).unwrap();
        assert_eq!(sealed, Err(LeaseStopped));
        assert_eq!(reads.get(), 2);
        assert_eq!(out.len(), frame_header_bytes(&out).unwrap() + 1 + GCM_TAG_BYTES);
    }

    #[test]
    fn streamed_chunks_share_one_buffer_and_reject_short_or_trailing_sources() {
        #[derive(Default)]
        struct Sink {
            writes: Vec<(*const u8, usize)>,
            bytes: Vec<u8>,
        }

        impl Write for Sink {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.writes.push((data.as_ptr(), data.len()));
                self.bytes.extend_from_slice(data);
                Ok(data.len())
            }

            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }

        let chunk = |length| Chunk { length, of: ChunkOf::Page };
        let layout = PageLayout::new(vec![vec![chunk(0)], vec![chunk(2), chunk(4096)], vec![chunk(1)]]).unwrap();
        let key = KeyMaterial::<UnitSource>::new([1; 32]);
        let binding = Binding::new("test/stream");
        let mut sink = Sink::default();
        let body = vec![3; 4099];
        let len = Frames::seal_stream(&key, &binding, &layout, [4; 16], &mut body.as_slice(), &mut sink)
            .unwrap().unwrap();
        let (header, encoded) = FrameHeader::build(&layout, [4; 16]).unwrap();
        assert_eq!(header.sealed_length().unwrap(), len);
        assert!(sink.bytes.starts_with(&encoded));
        let ptr = sink.writes[1].0;
        assert_eq!(sink.writes[1..], [(ptr, 16), (ptr, 18), (ptr, 4112), (ptr, 17)]);
        assert_eq!(Frames::open(&key, &binding, &Sealed::from_bytes(sink.bytes)).unwrap().as_ref(), body);
        let stream = |mut bytes: &[u8]| {
            Frames::seal_stream(&key, &binding, &layout, [4; 16], &mut bytes, &mut Vec::new())
        };
        assert!(matches!(stream(&body[..4098]), Err(FrameError::Io(_))));
        assert!(matches!(stream(&[3; 4100]), Err(FrameError::Envelope(_))));
    }

    #[test]
    fn frames_stream_matches_in_memory_seal() {
        let key = KeyMaterial::<UnitSource>::new([0xaa; 32]);
        let binding = Binding::new("test/stream");
        let body: Vec<u8> = (0..(FIXED_PAGE_BYTES as usize + 7)).map(|i| i as u8).collect();
        let layout = PageLayout::fixed(body.len() as u64);
        let salt = [0xbc; 16];

        let in_mem = Frames::seal(&key, &binding, &layout, salt, &body)
            .unwrap()
            .unwrap();
        let mut streamed = Vec::new();
        let len = Frames::seal_stream(
            &key,
            &binding,
            &layout,
            salt,
            &mut &body[..],
            &mut streamed,
        )
        .unwrap()
        .unwrap();
        assert_eq!(streamed.as_slice(), in_mem.as_bytes());
        assert_eq!(len, in_mem.len() as u64);
    }
}
