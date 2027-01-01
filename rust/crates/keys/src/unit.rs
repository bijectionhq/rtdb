//! Units store a key locator followed by one `rtdb_seal::Frames` container.
//!
//! Page `p` is leaf `p` of the unit's object in its keyring.
//! Column chunks use separate keys derived from their page leaf.
//! A punctured leaf makes its own page unreadable and leaves the other pages opening.

use std::{
    collections::BTreeSet,
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
};

use bytes::Bytes;
use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use rtdb_crypto::symmetric::hkdf_sha256;
use crate::{
    keyrings::{Keyring, Leaf, LeafError, PAGE_BITS},
    names::{LineageId, UnitSeal},
};
use rtdb_storage_encoding::page_layout::{ChunkOf, PageLayout};
use rtdb_seal::{
    Binding, FrameError, FrameHeader, FrameKeyProvider, Frames, KeyMaterial, KeySource, LeaseStopped,
    derive_unit_salt, frame_header_bytes, frame_page_count, frame_stored_length,
};
use rtdb_value::error::Anomaly;
use sha2::{Digest, Sha256};

pub use crate::keyrings::SealingKeyring;
pub use rtdb_seal::LeaseStopped as LeaseEnded;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod locator;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_step;

use rtdb_blob::digest_step::digest_is;
use locator::{LOCATOR_BYTES, Located};
use unit_step as step;

pub const FIXED_BYTES: usize = LOCATOR_BYTES + rtdb_seal::FIXED_HEADER_BYTES;
const MAX_PAGES: u64 = 1 << PAGE_BITS;

struct UnitFrameKey;

impl KeySource for UnitFrameKey {
    const DOMAIN: &'static str = "rtdb/unit/frame-key/v1";
}

/// A unit's key locator and parsed frame header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnitHeader {
    pub seal: UnitSeal,
    frame: FrameHeader,
    stored_length: u64,
}

fn corrupt(object: &ObjectKey, reason: &str) -> Error {
    Error::CorruptUnit { key: object.to_string(), reason: reason.into() }
}

fn corrupt_frame(object: &ObjectKey, error: Anomaly) -> Error {
    corrupt(object, &error.to_string())
}

fn encode_locator(seal: UnitSeal) -> [u8; LOCATOR_BYTES] {
    locator::encode(&Located { lineage: seal.lineage.0, keyring: seal.keyring, object: seal.object })
}

fn decode_locator(bytes: &[u8; LOCATOR_BYTES]) -> UnitSeal {
    let Located { lineage, keyring, object } = locator::decode(bytes);
    UnitSeal { lineage: LineageId(lineage), keyring, object }
}

fn binding(object: &ObjectKey, locator: &[u8; LOCATOR_BYTES]) -> Binding {
    Binding::new("rtdb/unit/frame/v1").with_str(object.as_str()).with_part(locator)
}

fn split_locator<'a>(object: &ObjectKey, bytes: &'a [u8]) -> Result<(&'a [u8; LOCATOR_BYTES], &'a [u8])> {
    let (locator, frame) = bytes.split_first_chunk::<LOCATOR_BYTES>()
        .ok_or_else(|| corrupt(object, "The unit key locator is truncated"))?;
    let pages = frame_page_count(frame).map_err(|error| corrupt_frame(object, error))?;
    if !step::pages_fit(u64::from(pages), MAX_PAGES) {
        return Err(corrupt(object, "A unit's pages exceed its keyring's leaves"));
    }
    Ok((locator, frame))
}

fn with_locator_length(object: &ObjectKey, frame_length: u64) -> Result<u64> {
    step::stored_end(frame_length, LOCATOR_BYTES as u64)
        .ok_or_else(|| corrupt(object, "The stored unit length overflows"))
}

/// The unit's key locator, fixed frame header and chunk table length.
pub fn header_bytes(object: &ObjectKey, prefix: &[u8]) -> Result<usize> {
    let (_, frame) = split_locator(object, prefix)?;
    let len = frame_header_bytes(frame).map_err(|error| corrupt_frame(object, error))?;
    Ok(LOCATOR_BYTES + len)
}

/// The stored length of the unit whose fixed header `prefix` holds.
pub fn stored_length(object: &ObjectKey, prefix: &[u8]) -> Result<u64> {
    let (_, frame) = split_locator(object, prefix)?;
    let len = frame_stored_length(frame).map_err(|error| corrupt_frame(object, error))?;
    with_locator_length(object, len)
}

/// The plaintext length of the unit whose fixed header `prefix` holds.
pub fn plaintext_length(object: &ObjectKey, prefix: &[u8]) -> Result<u64> {
    let (_, frame) = split_locator(object, prefix)?;
    let _ = frame_stored_length(frame).map_err(|error| corrupt_frame(object, error))?;
    let bytes = frame.get(6..14).and_then(|bytes| bytes.first_chunk::<8>())
        .ok_or_else(|| corrupt(object, "The unit frame length is truncated"))?;
    Ok(u64::from_be_bytes(*bytes))
}

impl UnitHeader {
    /// Parses the key locator and complete frame header, including the chunk table.
    pub fn parse(object: &ObjectKey, bytes: &[u8]) -> Result<Self> {
        let (locator, frame) = split_locator(object, bytes)?;
        let frame = FrameHeader::parse(frame).map_err(|error| corrupt_frame(object, error))?;
        let length = frame.sealed_length().map_err(|error| corrupt_frame(object, error))?;
        Ok(Self {
            seal: decode_locator(locator),
            frame,
            stored_length: with_locator_length(object, length)?,
        })
    }

    pub fn plaintext_length(&self) -> u64 { self.frame.plaintext_length() }

    pub fn matches_layout(&self, layout: &PageLayout) -> bool { self.frame.matches_layout(layout) }

    pub fn page_count(&self) -> u32 { self.frame.page_count() }

    pub fn sealed_length(&self) -> u64 { self.stored_length }

    pub fn page_range(&self, page: u32) -> Option<Range<u64>> { self.frame.page_range(page) }

    fn invalid_range(&self, object: &ObjectKey, range: &Range<u64>) -> Error {
        Error::InvalidRange { key: object.to_string(), start: range.start, end: range.end, length: self.plaintext_length() }
    }

    pub fn covering(&self, object: &ObjectKey, range: &Range<u64>) -> Result<Range<usize>> {
        self.frame.covering(range).map_err(|_| self.invalid_range(object, range))
    }

    pub fn pages_covering(&self, object: &ObjectKey, ranges: &[Range<u64>]) -> Result<BTreeSet<u32>> {
        if let Some(invalid) = ranges.iter().find(|range| !step::range_within(range.start, range.end, self.plaintext_length())) {
            return Err(self.invalid_range(object, invalid));
        }
        self.frame.pages_covering(ranges).map_err(|error| corrupt_frame(object, error))
    }

    /// The range of sealed bytes holding `chunks`, measured from the beginning of the unit.
    pub fn physical(&self, chunks: &Range<usize>) -> Range<u64> {
        let position = self.frame.physical(chunks);
        let (start, end) = step::unit_range(position.start, position.end, LOCATOR_BYTES as u64);
        start..end
    }
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// The part of `buffer` that a read or a write says it moved.
fn moved(buffer: &[u8], length: usize) -> std::io::Result<&[u8]> {
    buffer.get(..length).ok_or_else(|| std::io::Error::other("an I/O call moved more bytes than its buffer holds"))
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
        ctx.update(moved(&buf, n)?);
    }
    reader.seek(SeekFrom::Start(start))?;
    Ok(ctx.finalize().into())
}

/// Plaintext reader for [`seal_stream`] that provides its SHA-256 digest without consuming its stream,
/// enabling deterministic unit-salt derivation (Pass L §3.4). The digest chooses the keys, so [`seal_stream`] refuses
/// to complete a unit whose second read gave other bytes.
pub trait SealSource: Read {
    fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]>;
}

impl SealSource for &[u8] {
    fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]> {
        Ok(digest(self))
    }
}

impl<T: AsRef<[u8]>> SealSource for std::io::Cursor<T> {
    fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]> {
        let slice = self.get_ref().as_ref();
        let (_, left) = slice.split_at(step::cursor_start(self.position(), slice.len()));
        Ok(digest(left))
    }
}

/// A source that is read once for its digest and then again from the position where it stood.
pub struct SeekableSource<'a, R>(pub &'a mut R);

impl<R: Read> Read for SeekableSource<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> { self.0.read(buf) }
}

impl<R: Read + Seek> SealSource for SeekableSource<'_, R> {
    fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]> { hash_seekable(self.0) }
}

#[derive(Clone, Copy)]
pub enum Opening<'a> {
    Cached(&'a Keyring, &'a crate::keyrings::RangeLease),
    Fresh(&'a dyn SealingKeyring),
}

impl<'a> Opening<'a> {
    fn current(self, object: &ObjectKey) -> Result<&'a Keyring> {
        match self {
            Self::Cached(ring, lease) => lease.live().then_some(ring),
            Self::Fresh(assignment) => assignment.current(),
        }.ok_or_else(|| Error::KeyLeaseExpired { key: object.to_string() })
    }
}

enum UnitKeyring<'a> {
    Read(Opening<'a>),
    Write(&'a dyn SealingKeyring),
}

struct UnitKeys<'a> {
    keyring: UnitKeyring<'a>,
    object: &'a ObjectKey,
    seal: UnitSeal,
    /// Cached page-0 key derived during salt generation and reused by page-0 chunk sealing.
    page0: std::cell::OnceCell<crate::keyrings::PageKey>,
}

fn leaf_error(object: &ObjectKey, error: LeafError) -> Error {
    let key = object.to_string();
    match error {
        LeafError::Punctured => Error::KeyPunctured { key },
        LeafError::Invalid(reason) => Error::KeyHomeInvalid { key, reason },
        LeafError::Corrupt(reason) => Error::KeyHomeDamaged { key, reason },
    }
}

impl UnitKeys<'_> {
    fn page_key(&self, ring: &Keyring, page: u32) -> Result<crate::keyrings::PageKey> {
        let derive = || ring.page_key(Leaf { object: u32::from(self.seal.object), page })
            .map_err(|error| leaf_error(self.object, error));
        match step::page_source(page, self.page0.get()) {
            step::PageSource::Cached(key) => Ok(key.clone()),
            step::PageSource::Fill => {
                let key = derive()?;
                Ok(self.page0.get_or_init(|| key).clone())
            }
            step::PageSource::Derive => derive(),
        }
    }

    fn derived_salt(&self, ring: &Keyring, layout: &PageLayout, digest: &[u8; 32]) -> Result<[u8; 16]> {
        let layout_digest = FrameHeader::layout_digest(layout).map_err(|error| Error::Unsent(error.to_string()))?;
        let page = self.page_key(ring, 0)?;
        let base = page.seal_key(&[0; 16]);
        let locator = encode_locator(self.seal);
        let salt_key = hkdf_sha256::<32>(&[], base.as_bytes(), &[b"rtdb/unit/frame-salt-key/v1", &locator])
            .map_err(|_| Error::Unsent("HKDF refused a unit salt key".into()))?;
        Ok(derive_unit_salt(&salt_key, self.object.as_str().as_bytes(), digest, &layout_digest))
    }
}

impl FrameKeyProvider<UnitFrameKey> for UnitKeys<'_> {
    type Error = Error;

    fn chunk_key(&self, page: u32, of: ChunkOf, salt: &[u8; 16]) -> Result<Option<KeyMaterial<UnitFrameKey>>> {
        let ring = match self.keyring {
            UnitKeyring::Read(opening) => opening.current(self.object)?,
            UnitKeyring::Write(lease) => {
                let Some(ring) = lease.current() else { return Ok(None) };
                ring
            }
        };
        let page_key = self.page_key(ring, page)?;
        chunk_material(&page_key, of, salt).map(Some)
    }
}

fn chunk_material(page_key: &crate::keyrings::PageKey, of: ChunkOf, salt: &[u8; 16]) -> Result<KeyMaterial<UnitFrameKey>> {
    let key = match of {
        ChunkOf::Page => KeyMaterial::copy_from(page_key.seal_key(salt).as_bytes()),
        ChunkOf::Column(column) => {
            let derived = hkdf_sha256::<32>(
                salt,
                page_key.chunk_key(&column.to_string()).as_bytes(),
                &[b"rtdb/unit/chunk-seal/v1"],
            ).map_err(|_| Error::Unsent("HKDF refused a chunk key".into()))?;
            KeyMaterial::from_zeroizing(derived)
        }
    };
    Ok(key)
}

fn check_layout(object: &ObjectKey, layout: &PageLayout) -> Result<()> {
    if !step::pages_fit(layout.page_count() as u64, MAX_PAGES) {
        return Err(Error::Unsent(format!("Unit {object} exceeds its keyring's {MAX_PAGES} pages")));
    }
    Ok(())
}

/// A sealed unit and the plaintext digest its keys were derived for. The keys may encrypt no other plaintext: chunk
/// nonces are ordinals, so two plaintexts under one digest would share every key and nonce.
struct Keyed {
    sealed_length: u64,
    digest: [u8; 32],
}

fn seal_error(error: FrameError<Error>) -> Error {
    match error {
        FrameError::Envelope(error) => Error::Unsent(error.to_string()),
        FrameError::Io(error) => Error::io("unit", error),
        FrameError::Key(error) => error,
    }
}

fn seal_to(
    keyring: &impl SealingKeyring, seal: UnitSeal, object: &ObjectKey, layout: &PageLayout, source: &mut impl SealSource,
    sink: &mut impl Write,
) -> Result<std::result::Result<Keyed, LeaseStopped>> {
    let Some(initial) = keyring.current() else { return Ok(Err(LeaseStopped)) };
    check_layout(object, layout)?;
    let io = |error| Error::io("unit", error);
    let keys = UnitKeys { keyring: UnitKeyring::Write(keyring), object, seal, page0: std::cell::OnceCell::new() };
    let digest = source.plaintext_digest().map_err(io)?;
    let salt = keys.derived_salt(initial, layout, &digest)?;
    let locator = encode_locator(seal);
    sink.write_all(&locator).map_err(io)?;
    let frame = Frames::seal_stream(&keys, &binding(object, &locator), layout, salt, source, sink)
        .map_err(seal_error)?;
    match frame {
        Ok(length) => Ok(Ok(Keyed { sealed_length: with_locator_length(object, length)?, digest })),
        Err(stopped) => Ok(Err(stopped)),
    }
}

/// Seals plaintext as the unit stored at `object` under the nominated publication keyring.
pub fn seal(
    keyring: &impl SealingKeyring, seal: UnitSeal, object: &ObjectKey, layout: &PageLayout, plaintext: &[u8],
) -> Result<std::result::Result<Bytes, LeaseStopped>> {
    if !step::layout_tiles(layout.length(), plaintext.len() as u64) {
        return Err(Error::Unsent(format!("The page layout of unit {object} does not tile its plaintext")));
    }
    let mut bytes = Vec::with_capacity(step::seal_capacity(plaintext.len(), LOCATOR_BYTES, 128));
    Ok(seal_to(keyring, seal, object, layout, &mut &plaintext[..], &mut bytes)?.map(|_| Bytes::from(bytes)))
}

pub struct StreamSeal {
    pub sealed_digest: [u8; 32],
    pub sealed_length: u64,
    pub plaintext_digest: [u8; 32],
}

/// Seals `source` into `sink` and returns the stored bytes' SHA-256 digest, length, and plaintext digest. Refuses a
/// source that changed after its digest was taken. The caller must then discard what `sink` holds.
pub fn seal_stream(
    keyring: &impl SealingKeyring, seal: UnitSeal, object: &ObjectKey, layout: &PageLayout, source: &mut impl SealSource,
    sink: &mut impl Write,
) -> Result<std::result::Result<StreamSeal, LeaseStopped>> {
    let mut source = DigestReader { reader: source, digest: Sha256::new() };
    let mut sink = DigestWriter { writer: sink, digest: Sha256::new() };
    let keyed = match seal_to(keyring, seal, object, layout, &mut source, &mut sink)? {
        Ok(keyed) => keyed,
        Err(stopped) => return Ok(Err(stopped)),
    };
    let plaintext_digest: [u8; 32] = source.digest.finalize().into();
    if !digest_is(&keyed.digest, &plaintext_digest) {
        return Err(Error::Unsent(format!("The plaintext of unit {object} changed while it was sealed")));
    }
    Ok(Ok(StreamSeal { sealed_digest: sink.digest.finalize().into(), sealed_length: keyed.sealed_length, plaintext_digest }))
}

struct DigestReader<'a, R> {
    reader: &'a mut R,
    digest: Sha256,
}

impl<R: Read> Read for DigestReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let len = self.reader.read(buf)?;
        self.digest.update(moved(buf, len)?);
        Ok(len)
    }
}

impl<R: SealSource> SealSource for DigestReader<'_, R> {
    fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]> {
        self.reader.plaintext_digest()
    }
}

struct DigestWriter<W> {
    writer: W,
    digest: Sha256,
}

impl<W: Write> Write for DigestWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let len = self.writer.write(bytes)?;
        self.digest.update(moved(bytes, len)?);
        Ok(len)
    }

    fn flush(&mut self) -> std::io::Result<()> { self.writer.flush() }
}

fn open_error(object: &ObjectKey, error: FrameError<Error>) -> Error {
    match error {
        FrameError::Envelope(error) => corrupt_frame(object, error),
        FrameError::Io(error) => Error::io("unit", error),
        FrameError::Key(error) => error,
    }
}

/// Opens every chunk of a sealed unit under the keyring its header names.
pub fn open(keyring: &impl SealingKeyring, object: &ObjectKey, sealed: &[u8]) -> Result<Bytes> {
    let header = UnitHeader::parse(object, sealed)?;
    open_parsed(keyring, object, &header, sealed)
}

/// Opens every chunk of a sealed unit whose header has already been parsed.
pub fn open_parsed(keyring: &impl SealingKeyring, object: &ObjectKey, header: &UnitHeader, sealed: &[u8]) -> Result<Bytes> {
    open_with_header(Opening::Fresh(keyring), object, header, sealed)
}

pub fn open_with_header(keyring: Opening<'_>, object: &ObjectKey, header: &UnitHeader, sealed: &[u8]) -> Result<Bytes> {
    let keys = UnitKeys { keyring: UnitKeyring::Read(keyring), object, seal: header.seal, page0: std::cell::OnceCell::new() };
    let chunks = step::body_start(LOCATOR_BYTES, header.frame.header_bytes()).and_then(|start| sealed.get(start..))
        .ok_or_else(|| corrupt(object, "The framed ciphertext is truncated"))?;
    let bytes = Frames::open_body(&keys, &binding(object, &encode_locator(header.seal)), &header.frame, chunks)
        .map_err(|error| open_error(object, error))?;
    keyring.current(object)?;
    Ok(bytes)
}

impl UnitHeader {
    pub fn chunk_count(&self) -> usize { self.frame.chunk_count() }

    /// The chunks one request reads from `start`: that one, and each next one while their sealed bytes stay within `target`.
    pub fn transfer(&self, start: usize, target: u64) -> Range<usize> {
        let from = self.physical(&(start..start)).start;
        let mut end = start + 1;
        while let Some(next) = step::chunk_after(end, self.chunk_count())
            && step::chunk_joins(from, self.physical(&(end..next)).end, target)
        {
            end = next;
        }
        start..end
    }

    pub fn open_chunks(
        &self, keyring: Opening<'_>, object: &ObjectKey, chunks: Range<usize>, sealed: &[u8],
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let keys = UnitKeys { keyring: UnitKeyring::Read(keyring), object, seal: self.seal, page0: std::cell::OnceCell::new() };
        let bytes = Frames::open_chunks(&keys, &binding(object, &encode_locator(self.seal)), &self.frame, chunks, sealed)
            .map_err(|error| open_error(object, error))?;
        keyring.current(object)?;
        Ok(bytes)
    }
}

/// Opens `range` from the sealed bytes at `header.physical(header.covering(range))`.
pub fn open_range(
    keyring: Opening<'_>, object: &ObjectKey, header: &UnitHeader, range: Range<u64>, sealed: &[u8],
) -> Result<Bytes> {
    let keys = UnitKeys { keyring: UnitKeyring::Read(keyring), object, seal: header.seal, page0: std::cell::OnceCell::new() };
    let bytes = Frames::open_range(&keys, &binding(object, &encode_locator(header.seal)), &header.frame, range.clone(), sealed)
        .map_err(|error| match error {
            FrameError::Envelope(error) if error.code == rtdb_seal::errors::INVALID_RANGE => header.invalid_range(object, &range),
            error => open_error(object, error),
        })?;
    keyring.current(object)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::page_layout::{Chunk, FIXED_PAGE_BYTES};

    use super::*;

    const SEAL: UnitSeal = UnitSeal { lineage: LineageId([3; 16]), keyring: [4; 16], object: 2 };

    fn keyring() -> Keyring { Keyring::new(rtdb_effects::system::entropy().as_ref()).unwrap() }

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

    /// A file that another process rewrites between the digest and the read.
    struct Rewritten<'a>(&'a [u8], &'a [u8]);
    impl Read for Rewritten<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> { self.1.read(buf) }
    }
    impl SealSource for Rewritten<'_> {
        fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]> { Ok(digest(self.0)) }
    }

    #[test]
    fn a_source_that_changes_after_its_digest_seals_no_unit() {
        let (keys, name) = (keyring(), object("~objects/a/8"));
        let layout = PageLayout::fixed(6);
        let seal = |first, second| seal_stream(&BareKeyring(&keys), SEAL, &name, &layout, &mut Rewritten(first, second), &mut Vec::new());
        assert_eq!(seal(b"before", b"before").unwrap().unwrap().plaintext_digest, digest(b"before"));
        assert!(matches!(seal(b"before", b"after!"), Err(Error::Unsent(_))));
    }

    fn read(keys: &Keyring, name: &ObjectKey, sealed: &[u8], range: Range<u64>) -> rtdb_unit_contract::error::Result<Bytes> {
        let header = UnitHeader::parse(name, sealed).unwrap();
        let physical = header.physical(&header.covering(name, &range).unwrap());
        open_range(Opening::Fresh(&BareKeyring(keys)), name, &header, range, &sealed[physical.start as usize..physical.end as usize])
    }

    #[test]
    fn a_unit_round_trips_whole_and_by_range() {
        let (keys, name) = (keyring(), object("~objects/a/0"));
        for length in [0, 1, FIXED_PAGE_BYTES as usize, 2 * FIXED_PAGE_BYTES as usize + 5] {
            let body = plaintext(length);
            let sealed = sealed(&keys, &name, &body);
            let header = UnitHeader::parse(&name, &sealed).unwrap();
            assert_eq!((header.seal, header.plaintext_length(), header.sealed_length()), (SEAL, length as u64, sealed.len() as u64));
            assert_eq!(&sealed[LOCATOR_BYTES..LOCATOR_BYTES + 6], b"RTDBF\x01");
            assert_eq!(stored_length(&name, &sealed[..FIXED_BYTES]).unwrap(), sealed.len() as u64);
            assert_eq!(&open(&BareKeyring(&keys), &name, &sealed).unwrap()[..], &body[..]);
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
        let assignment = BareKeyring(&keys);
        let keys = UnitKeys { keyring: UnitKeyring::Read(Opening::Fresh(&assignment)), object: &name, seal: SEAL, page0: std::cell::OnceCell::new() };
        let salt = header.frame.salt();
        let column0 = keys.chunk_key(1, ChunkOf::Column(0), salt).unwrap().unwrap();
        let column1 = keys.chunk_key(1, ChunkOf::Column(1), salt).unwrap().unwrap();
        let page = keys.chunk_key(1, ChunkOf::Page, salt).unwrap().unwrap();
        assert_ne!(column0, column1);
        assert_ne!(column0, page);
    }

    #[test]
    fn a_streamed_seal_matches_its_digest_and_opens() {
        let (keys, name) = (keyring(), object("~objects/a/1"));
        let body = plaintext(FIXED_PAGE_BYTES as usize + 9);
        let mut sealed = Vec::new();
        let streamed = seal_stream(&BareKeyring(&keys), SEAL, &name, &PageLayout::fixed(body.len() as u64), &mut &body[..], &mut sealed).unwrap().unwrap();
        let expected: [u8; 32] = Sha256::digest(&sealed).into();
        let plaintext: [u8; 32] = Sha256::digest(&body).into();
        assert_eq!((streamed.sealed_digest, streamed.sealed_length, streamed.plaintext_digest), (expected, sealed.len() as u64, plaintext));
        assert_eq!(&open(&BareKeyring(&keys), &name, &sealed).unwrap()[..], &body[..]);
    }

    #[test]
    fn a_tampered_header_another_object_key_another_keyring_or_a_truncation_is_refused() {
        let (keys, name) = (keyring(), object("~objects/a/2"));
        let sealed = sealed(&keys, &name, &plaintext(FIXED_PAGE_BYTES as usize + 3));
        let refused = |result: rtdb_unit_contract::error::Result<Bytes>| matches!(result, Err(Error::CorruptUnit { .. }));

        for at in [0, 16, 33, LOCATOR_BYTES, FIXED_BYTES - 9, FIXED_BYTES + 1] {
            let mut tampered = sealed.to_vec();
            tampered[at] ^= 1;
            assert!(refused(open(&BareKeyring(&keys), &name, &tampered)), "a header tampered at byte {at} is refused");
        }
        assert!(refused(open(&BareKeyring(&keys), &object("~objects/a/3"), &sealed)), "the unit does not open under another object key");
        assert!(refused(open(&BareKeyring(&keyring()), &name, &sealed)), "the unit does not open under another keyring");

        let header = UnitHeader::parse(&name, &sealed).unwrap();
        let first = header.physical(&(0..1));
        let mut truncated = sealed[..FIXED_BYTES].to_vec();
        let length_offset = LOCATOR_BYTES + b"RTDBF\x01".len();
        truncated[length_offset..length_offset + 8].copy_from_slice(&FIXED_PAGE_BYTES.to_be_bytes());
        truncated[FIXED_BYTES - 8..FIXED_BYTES - 4].copy_from_slice(&1_u32.to_be_bytes());
        truncated[FIXED_BYTES - 4..FIXED_BYTES].copy_from_slice(&1_u32.to_be_bytes());
        truncated.extend_from_slice(&sealed[FIXED_BYTES..FIXED_BYTES + 7]);
        truncated.extend_from_slice(&sealed[first.start as usize..first.end as usize]);
        assert!(refused(open(&BareKeyring(&keys), &name, &truncated)), "a unit cut back to its first page is refused");
    }

    #[test]
    fn a_punctured_page_refuses_its_chunks_as_erased_and_leaves_the_others_readable() {
        let (mut keys, name) = (keyring(), object("~objects/a/4"));
        let body = plaintext(2 * FIXED_PAGE_BYTES as usize);
        let sealed = sealed(&keys, &name, &body);
        keys.puncture_page(Leaf { object: u32::from(SEAL.object), page: 1 }).unwrap();
        assert!(matches!(open(&BareKeyring(&keys), &name, &sealed), Err(Error::KeyPunctured { .. })));
        let first = read(&keys, &name, &sealed, 0..FIXED_PAGE_BYTES).unwrap();
        assert_eq!(&first[..], &body[..FIXED_PAGE_BYTES as usize]);
        assert!(matches!(read(&keys, &name, &sealed, FIXED_PAGE_BYTES..FIXED_PAGE_BYTES + 1), Err(Error::KeyPunctured { .. })));
    }

    #[test]
    fn units_refuse_a_column_ordinal_outside_the_frame_encoding() {
        let (keys, name) = (keyring(), object("~objects/a/column"));
        let layout = PageLayout::new(vec![vec![Chunk { length: 1, of: ChunkOf::Column(u16::MAX) }]]).unwrap();
        assert!(matches!(seal(&BareKeyring(&keys), SEAL, &name, &layout, b"a"), Err(Error::Unsent(_))));
    }

    #[test]
    fn stored_unit_length_rejects_overflow_and_the_previous_unit_format() {
        let (keys, name) = (keyring(), object("~objects/a/overflow"));
        let mut bytes = sealed(&keys, &name, b"body").to_vec();
        let length_at = LOCATOR_BYTES + b"RTDBF\x01".len();
        bytes[length_at..length_at + 8].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(matches!(stored_length(&name, &bytes[..FIXED_BYTES]), Err(Error::CorruptUnit { .. })));
        assert!(matches!(UnitHeader::parse(&name, &bytes), Err(Error::CorruptUnit { .. })));

        let frame_overhead = (bytes.len() - LOCATOR_BYTES - b"body".len()) as u64;
        bytes[length_at..length_at + 8].copy_from_slice(&(u64::MAX - frame_overhead).to_be_bytes());
        assert_eq!(frame_stored_length(&bytes[LOCATOR_BYTES..FIXED_BYTES]).unwrap(), u64::MAX);
        assert!(matches!(stored_length(&name, &bytes[..FIXED_BYTES]), Err(Error::CorruptUnit { .. })));

        let mut old = b"RTDBU\x03".to_vec();
        old.resize(FIXED_BYTES, 0);
        assert!(matches!(UnitHeader::parse(&name, &old), Err(Error::CorruptUnit { .. })));
    }

    #[test]
    fn a_unit_past_its_keyrings_pages_is_refused() {
        let name = object("~objects/a/5");
        assert!(check_layout(&name, &PageLayout::fixed(MAX_PAGES * FIXED_PAGE_BYTES)).is_ok());
        assert!(matches!(check_layout(&name, &PageLayout::fixed(MAX_PAGES * FIXED_PAGE_BYTES + 1)), Err(Error::Unsent(_))));
    }

    #[test]
    fn a_unit_prefix_past_its_keyrings_pages_is_refused_before_fetching_its_table() {
        let (keys, name) = (keyring(), object("~objects/a/pages"));
        let mut prefix = sealed(&keys, &name, b"body")[..FIXED_BYTES].to_vec();
        let pages = ((MAX_PAGES + 1) as u32).to_be_bytes();
        prefix[FIXED_BYTES - 8..FIXED_BYTES - 4].copy_from_slice(&pages);
        prefix[FIXED_BYTES - 4..].copy_from_slice(&pages);
        assert!(matches!(header_bytes(&name, &prefix), Err(Error::CorruptUnit { .. })));
        assert!(matches!(stored_length(&name, &prefix), Err(Error::CorruptUnit { .. })));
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
        let other_locator = UnitSeal { keyring: [5; 16], ..SEAL };
        let diff_locator = seal(&BareKeyring(&keys), other_locator, &name, &layout, &body).unwrap().unwrap();
        let salt = *UnitHeader::parse(&name, &first).unwrap().frame.salt();
        assert_ne!(&salt, UnitHeader::parse(&name, &diff_body).unwrap().frame.salt());
        assert_ne!(&salt, UnitHeader::parse(&other, &diff_object).unwrap().frame.salt());
        assert_ne!(&salt, UnitHeader::parse(&name, &diff_locator).unwrap().frame.salt());
    }

    /// A plaintext source that moves the lease clock past `L_KEY` once `lapse_after` of its bytes have been read.
    struct LapsingSource<'a> {
        body: &'a [u8],
        clock: std::sync::Arc<crate::memory::ManualLeaseClock>,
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

    impl SealSource for LapsingSource<'_> {
        fn plaintext_digest(&mut self) -> std::io::Result<[u8; 32]> {
            Ok(digest(&self.body[self.read..]))
        }
    }

    #[tokio::test]
    async fn a_lease_that_lapses_during_the_plaintext_reads_stops_the_seal_before_the_next_encryption() {
        use std::sync::Arc;
        use crate::keyrings::PublicationKeys;
        use crate::memory::{ManualLeaseClock, memory_keyrings};

        let clock = Arc::new(ManualLeaseClock::default());
        let keyrings = memory_keyrings(clock.clone()).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        publication.assign(&ObjectKey::new("~objects/f/0").unwrap()).await.unwrap();
        let object = ObjectKey::new("~objects/f/1").unwrap();
        let assigned = publication.assign(&object).await.unwrap();
        let body = (0..FIXED_PAGE_BYTES as usize + 9).map(|byte| (byte % 251) as u8).collect::<Vec<_>>();
        let layout = PageLayout::fixed(body.len() as u64);

        let mut source = LapsingSource { body: &body, clock: clock.clone(), lapse_after: FIXED_PAGE_BYTES as usize + 1, read: 0 };
        let mut sink = Vec::new();
        let stopped = seal_stream(&assigned, assigned.seal, &object, &layout, &mut source, &mut sink).unwrap();
        assert!(matches!(stopped, Err(LeaseStopped)), "the lease lapsed while the second chunk was read");
        let header = UnitHeader::parse(&object, &sink).unwrap();
        assert_eq!(header.sealed_length() - sink.len() as u64, 9 + 16, "the chunk read across the lapse is never encrypted");

        let renewed = publication.renewed(&object, assigned).await.unwrap();
        let mut sealed = Vec::new();
        seal_stream(&renewed, renewed.seal, &object, &layout, &mut &body[..], &mut sealed).unwrap().unwrap();
        assert_eq!(&open(&renewed, &object, &sealed).unwrap()[..], &body[..],
            "the seal is retried under a fresh lease");
    }
}
