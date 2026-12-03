//! Units: the data files, catalog pages and derived artefacts of an incarnation, each sealed under one of its key
//! generations.
//!
//! A unit is a fixed header and then its plaintext in 64 KiB frames, each sealed with AES-256-GCM, so a range read opens
//! only the frames it covers. The frame key is derived by HKDF-SHA256 from the generation's unit key, the header's
//! random salt and the object key, and every frame authenticates the header, so neither a header nor a frame can be
//! moved to another object. Only the last frame is sealed as last, so a truncated unit does not open.

use std::{
    io::{Read, Write},
    ops::Range,
};

use bytes::Bytes;
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    digest::{Context, SHA256},
    hkdf,
    rand::{SecureRandom, SystemRandom},
};
use rtdb_types::kernel::{Incarnation, KeyName};

use crate::{Error, ObjectKey};

const MAGIC: &[u8; 5] = b"RTDBU";
/// The unit envelope's format; changing it raises `rtdb_format::FORMAT_VERSION`, since an older build refuses the envelope.
pub const FORMAT: u8 = 1;
const INFO: &[u8] = b"rtdb/unit/v1";
pub const HEADER_BYTES: usize = MAGIC.len() + 1 + 32 + 8 + 8 + 16;
pub const FRAME_BYTES: u64 = 64 * 1024;
const TAG_BYTES: u64 = 16;
/// The frame index fills the low 64 bits of the nonce, but nothing near 2^32 frames is a legitimate unit.
const MAX_FRAMES: u64 = 1 << 32;

/// A unit's header: the generation it is sealed under, its plaintext length and its salt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnitHeader {
    pub key: KeyName,
    pub length: u64,
    salt: [u8; 16],
}

fn corrupt(object: &ObjectKey, reason: &str) -> Error {
    Error::CorruptUnit { key: object.to_string(), reason: reason.into() }
}

/// The stored length of a unit of `length` plaintext bytes: its header, its frames and a tag for each frame, an empty
/// unit having one.
pub fn sealed_length(length: u64) -> u64 {
    HEADER_BYTES as u64 + length + length.div_ceil(FRAME_BYTES).max(1) * TAG_BYTES
}

impl UnitHeader {
    fn fresh(object: &ObjectKey, key: KeyName, length: u64) -> crate::Result<Self> {
        let mut salt = [0; 16];
        SystemRandom::new().fill(&mut salt).map_err(|_| Error::Task("No randomness for a unit salt".into()))?;
        Self { key, length, salt }.checked(object)
    }

    fn checked(self, object: &ObjectKey) -> crate::Result<Self> {
        if self.frames() > MAX_FRAMES {
            return Err(corrupt(object, "A unit exceeds 2^32 frames"));
        }
        Ok(self)
    }

    pub fn parse(object: &ObjectKey, bytes: &[u8]) -> crate::Result<Self> {
        let malformed = || corrupt(object, "The unit header is malformed");
        let header = bytes.get(..HEADER_BYTES).ok_or_else(malformed)?;
        let (magic, rest) = header.split_at(MAGIC.len());
        let (format, rest) = rest.split_first().ok_or_else(malformed)?;
        if magic != MAGIC || *format != FORMAT {
            return Err(malformed());
        }
        let (domain, rest) = rest.split_first_chunk::<32>().ok_or_else(malformed)?;
        let (generation, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (length, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let salt: [u8; 16] = rest.try_into().map_err(|_| malformed())?;
        Self {
            key: KeyName { domain: Incarnation(*domain), generation: u64::from_be_bytes(*generation) },
            length: u64::from_be_bytes(*length),
            salt,
        }
        .checked(object)
    }

    fn encode(&self) -> [u8; HEADER_BYTES] {
        let mut bytes = [0; HEADER_BYTES];
        let (generation, length) = (self.key.generation.to_be_bytes(), self.length.to_be_bytes());
        let parts: [&[u8]; 6] = [MAGIC, &[FORMAT], &self.key.domain.0, &generation, &length, &self.salt];
        let mut at = 0;
        for part in parts {
            bytes[at..at + part.len()].copy_from_slice(part);
            at += part.len();
        }
        bytes
    }

    /// An empty unit still has one frame, whose tag authenticates the header.
    pub fn frames(&self) -> u64 {
        self.length.div_ceil(FRAME_BYTES).max(1)
    }

    pub fn sealed_length(&self) -> u64 { sealed_length(self.length) }

    /// The frames holding the plaintext `range`.
    pub fn covering(&self, object: &ObjectKey, range: &Range<u64>) -> crate::Result<Range<u64>> {
        if range.start > range.end || range.end > self.length {
            return Err(Error::InvalidRange { key: object.to_string(), start: range.start, end: range.end, length: self.length });
        }
        let first = range.start / FRAME_BYTES;
        Ok(first..range.end.div_ceil(FRAME_BYTES).max(first))
    }

    /// The sealed bytes holding `frames`.
    pub fn physical(&self, frames: &Range<u64>) -> Range<u64> {
        let offset = |frame: u64| HEADER_BYTES as u64 + frame * (FRAME_BYTES + TAG_BYTES);
        offset(frames.start)..offset(frames.end).min(self.sealed_length())
    }

    fn frame_length(&self, frame: u64) -> u64 {
        self.length.saturating_sub(frame * FRAME_BYTES).min(FRAME_BYTES)
    }
}

struct Frames {
    key: LessSafeKey,
    header: [u8; HEADER_BYTES],
    frames: u64,
}

impl Frames {
    fn new(unit_key: &[u8; 32], header: &UnitHeader, object: &ObjectKey) -> crate::Result<Self> {
        let info = [INFO, object.as_str().as_bytes()];
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, &header.salt).extract(unit_key);
        let okm = prk
            .expand(&info, &AES_256_GCM)
            .map_err(|_| Error::Task("HKDF refused the unit frame key".into()))?;
        Ok(Self { key: LessSafeKey::new(UnboundKey::from(okm)), header: header.encode(), frames: header.frames() })
    }

    fn nonce(frame: u64) -> Nonce {
        let mut nonce = [0; 12];
        nonce[4..].copy_from_slice(&frame.to_be_bytes());
        Nonce::assume_unique_for_key(nonce)
    }

    fn aad(&self, frame: u64) -> Vec<u8> {
        let mut aad = self.header.to_vec();
        aad.push(u8::from(frame + 1 == self.frames));
        aad
    }

    fn seal(&self, frame: u64, buffer: &mut Vec<u8>) -> crate::Result<()> {
        self.key.seal_in_place_append_tag(Self::nonce(frame), Aad::from(self.aad(frame)), buffer)
            .map_err(|_| Error::Task("AES-GCM refused a unit frame".into()))
    }

    fn open<'a>(&self, object: &ObjectKey, frame: u64, buffer: &'a mut [u8]) -> crate::Result<&'a mut [u8]> {
        self.key.open_in_place(Self::nonce(frame), Aad::from(self.aad(frame)), buffer)
            .map_err(|_| corrupt(object, "A unit frame does not authenticate"))
    }
}

/// Seals `plaintext` as the unit stored at `object`, under generation `key` whose unit key is `unit_key`.
pub fn seal(unit_key: &[u8; 32], key: KeyName, object: &ObjectKey, plaintext: &[u8]) -> crate::Result<Bytes> {
    let header = UnitHeader::fresh(object, key, plaintext.len() as u64)?;
    let frames = Frames::new(unit_key, &header, object)?;
    let mut sealed = Vec::with_capacity(usize::try_from(header.sealed_length()).unwrap_or(0));
    sealed.extend_from_slice(&frames.header);
    let mut chunks = plaintext.chunks(FRAME_BYTES as usize);
    for frame in 0..header.frames() {
        let mut buffer = chunks.next().unwrap_or_default().to_vec();
        frames.seal(frame, &mut buffer)?;
        sealed.extend_from_slice(&buffer);
    }
    Ok(sealed.into())
}

/// Seals the `length` bytes `source` yields into `sink`, and returns the SHA-256 digest and length of the sealed bytes.
pub fn seal_stream(
    unit_key: &[u8; 32], key: KeyName, object: &ObjectKey, length: u64, source: &mut impl Read, sink: &mut impl Write,
) -> crate::Result<([u8; 32], u64)> {
    let header = UnitHeader::fresh(object, key, length)?;
    let frames = Frames::new(unit_key, &header, object)?;
    let mut digest = Context::new(&SHA256);
    let io = |error| Error::io("unit", error);
    sink.write_all(&frames.header).map_err(io)?;
    digest.update(&frames.header);
    for frame in 0..header.frames() {
        let mut buffer = vec![0; header.frame_length(frame) as usize];
        source.read_exact(&mut buffer).map_err(io)?;
        frames.seal(frame, &mut buffer)?;
        sink.write_all(&buffer).map_err(io)?;
        digest.update(&buffer);
    }
    if source.read(&mut [0]).map_err(io)? != 0 {
        return Err(Error::Task(format!("The source of unit {object} is longer than {length} bytes")));
    }
    let digest = digest.finish().as_ref().try_into().map_err(|_| Error::Task("SHA-256 has 32 bytes".into()))?;
    Ok((digest, header.sealed_length()))
}

/// Opens a whole sealed unit.
pub fn open(unit_key: &[u8; 32], object: &ObjectKey, sealed: &[u8]) -> crate::Result<Bytes> {
    let header = UnitHeader::parse(object, sealed)?;
    if sealed.len() as u64 != header.sealed_length() {
        return Err(corrupt(object, "The unit's length differs from its header's"));
    }
    open_frames(unit_key, object, &header, 0..header.frames(), &sealed[HEADER_BYTES..]).map(Bytes::from)
}

/// Opens the plaintext `range` of a unit from `sealed`, the sealed bytes of `header.physical(header.covering(range))`.
pub fn open_range(
    unit_key: &[u8; 32], object: &ObjectKey, header: &UnitHeader, range: Range<u64>, sealed: &[u8],
) -> crate::Result<Bytes> {
    let frames = header.covering(object, &range)?;
    let plaintext = Bytes::from(open_frames(unit_key, object, header, frames.clone(), sealed)?);
    let start = usize::try_from(range.start - frames.start * FRAME_BYTES).map_err(|_| corrupt(object, "A unit range overflows"))?;
    let end = start + usize::try_from(range.end - range.start).map_err(|_| corrupt(object, "A unit range overflows"))?;
    if end > plaintext.len() {
        return Err(corrupt(object, "A unit's frames are shorter than its header says"));
    }
    Ok(plaintext.slice(start..end))
}

fn open_frames(
    unit_key: &[u8; 32], object: &ObjectKey, header: &UnitHeader, range: Range<u64>, sealed: &[u8],
) -> crate::Result<Vec<u8>> {
    let frames = Frames::new(unit_key, header, object)?;
    let mut plaintext = Vec::new();
    let mut rest = sealed;
    for frame in range {
        let (chunk, tail) = rest.split_at_checked((header.frame_length(frame) + TAG_BYTES) as usize)
            .ok_or_else(|| corrupt(object, "A unit frame is truncated"))?;
        let mut buffer = chunk.to_vec();
        plaintext.extend_from_slice(frames.open(object, frame, &mut buffer)?);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(corrupt(object, "A unit read returned more than its frames"));
    }
    Ok(plaintext)
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNIT_KEY: [u8; 32] = [7; 32];

    fn generation(generation: u64) -> KeyName {
        KeyName { domain: Incarnation([3; 32]), generation }
    }

    fn object(name: &str) -> ObjectKey {
        ObjectKey::new(name).unwrap()
    }

    fn plaintext(length: usize) -> Vec<u8> {
        (0..length).map(|byte| (byte % 251) as u8).collect()
    }

    #[test]
    fn a_unit_round_trips_whole_and_by_range() {
        let name = object("~objects/a/0");
        for length in [0, 1, FRAME_BYTES as usize, 2 * FRAME_BYTES as usize + 5] {
            let body = plaintext(length);
            let sealed = seal(&UNIT_KEY, generation(2), &name, &body).unwrap();
            let header = UnitHeader::parse(&name, &sealed).unwrap();
            assert_eq!((header.key, header.length, header.sealed_length()), (generation(2), length as u64, sealed.len() as u64));
            assert_eq!(&open(&UNIT_KEY, &name, &sealed).unwrap()[..], &body[..]);
            let range = (length as u64 / 3)..(length as u64 * 2 / 3 + 1).min(length as u64);
            let physical = header.physical(&header.covering(&name, &range).unwrap());
            let opened = open_range(&UNIT_KEY, &name, &header, range.clone(), &sealed[physical.start as usize..physical.end as usize]).unwrap();
            assert_eq!(&opened[..], &body[range.start as usize..range.end as usize]);
        }
    }

    #[test]
    fn a_streamed_seal_matches_its_digest_and_opens() {
        let name = object("~objects/a/1");
        let body = plaintext(FRAME_BYTES as usize + 9);
        let mut sealed = Vec::new();
        let (digest, length) = seal_stream(&UNIT_KEY, generation(1), &name, body.len() as u64, &mut &body[..], &mut sealed).unwrap();
        let expected: [u8; 32] = ring::digest::digest(&SHA256, &sealed).as_ref().try_into().unwrap();
        assert_eq!((digest, length), (expected, sealed.len() as u64));
        assert_eq!(&open(&UNIT_KEY, &name, &sealed).unwrap()[..], &body[..]);
    }

    #[test]
    fn a_tampered_header_another_object_key_or_a_truncation_is_refused() {
        let name = object("~objects/a/2");
        let sealed = seal(&UNIT_KEY, generation(1), &name, &plaintext(FRAME_BYTES as usize + 3)).unwrap();
        let refused = |result: crate::Result<Bytes>| matches!(result, Err(Error::CorruptUnit { .. }));

        for at in [MAGIC.len() + 1, MAGIC.len() + 1 + 32 + 7, HEADER_BYTES - 1] {
            let mut tampered = sealed.to_vec();
            tampered[at] ^= 1;
            assert!(refused(open(&UNIT_KEY, &name, &tampered)), "a header tampered at byte {at} is refused");
        }
        assert!(refused(open(&UNIT_KEY, &object("~objects/a/3"), &sealed)), "the unit does not open under another object key");
        assert!(refused(open(&[8; 32], &name, &sealed)), "the unit does not open under another unit key");

        let header = UnitHeader::parse(&name, &sealed).unwrap();
        let first = header.physical(&(0..1));
        let mut shortened = header;
        shortened.length = FRAME_BYTES;
        let mut truncated = shortened.encode().to_vec();
        truncated.extend_from_slice(&sealed[first.start as usize..first.end as usize]);
        assert!(refused(open(&UNIT_KEY, &name, &truncated)), "a unit cut back to its first frame is refused");
    }
}
