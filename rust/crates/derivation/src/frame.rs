//! The frames of RTDB's own stored bodies, and the checksum of its local files.
//!
//! A frame is a fixed prefix and a body:
//!
//! | Bytes | Field |
//! | --- | --- |
//! | 0..8 | [`MAGIC`] |
//! | 8..16 | the length of the body |
//! | 16..24 | the position of the stamp |
//! | 24..56 | the digest of the stamp |
//! | 56..60 | the checksum of the body |
//! | 60..64 | the checksum of the 60 bytes before it |
//!
//! Integers are little endian.
//! The checksum of the prefix covers the length, so no length is believed before it is checked.
//! An extent is an immutable object that was published whole, so a frame that ends early is damage and never a torn tail.
//! A checksum finds damaged media. It authenticates nothing: the owner compares the stamp with its own replay.

use std::io::{self, Read};

/// What begins every frame. The number is the version of the format.
pub const MAGIC: [u8; 8] = *b"RTDBFRM1";
/// The bytes before a body.
pub const PREFIX: usize = 64;
/// The bytes that the checksum of the prefix covers.
const FIELDS: usize = PREFIX - 4;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// The IEEE CRC-32 of `bytes` behind the bytes whose checksum is `seed`. The checksum of nothing is 0.
#[allow(clippy::indexing_slicing, reason = "The low byte indexes a table of 256 entries.")]
pub fn crc(seed: u32, bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut index = 0;
        while index < 256 {
            let mut entry = index as u32;
            let mut bit = 0;
            while bit < 8 {
                entry = if entry & 1 == 1 { (entry >> 1) ^ 0xedb8_8320 } else { entry >> 1 };
                bit += 1;
            }
            table[index] = entry;
            index += 1;
        }
        table
    };
    !bytes.iter().fold(!seed, |sum, byte| (sum >> 8) ^ TABLE[usize::from(sum as u8 ^ byte)])
}

/// A position in a chain of decisions, and the digest of the chain up to it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Stamp {
    pub position: u64,
    pub digest: [u8; 32],
}

/// A frame that was read whole. Its body is in the buffer of the caller.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Frame {
    pub stamp: Stamp,
    /// The bytes of the prefix and of the body.
    pub bytes: u64,
}

/// What stands before `body` in the frame that commits to `stamp`.
pub fn prefix(stamp: Stamp, body: &[u8]) -> [u8; PREFIX] {
    let mut bytes = [0; PREFIX];
    let (fields, checksum) = bytes.split_at_mut(FIELDS);
    let mut rest: &mut [u8] = &mut *fields;
    for field in [
        MAGIC.as_slice(),
        // A slice has at most `isize::MAX` bytes.
        &(body.len() as u64).to_le_bytes(),
        &stamp.position.to_le_bytes(),
        &stamp.digest,
        &crc(0, body).to_le_bytes(),
    ] {
        let (place, after) = std::mem::take(&mut rest).split_at_mut(field.len());
        place.copy_from_slice(field);
        rest = after;
    }
    checksum.copy_from_slice(&crc(0, fields).to_le_bytes());
    bytes
}

fn take<const N: usize>(source: &mut impl Read) -> io::Result<[u8; N]> {
    let mut field = [0; N];
    source.read_exact(&mut field)?;
    Ok(field)
}

/// Read the next frame of an extent that has `remaining` bytes left, and put its body in `body`.
///
/// No memory is taken for a body that the extent cannot hold.
pub fn read(input: &mut impl Read, remaining: u64, body: &mut Vec<u8>) -> io::Result<Frame> {
    body.clear();
    let room = remaining.checked_sub(PREFIX as u64).ok_or_else(|| invalid("incomplete frame prefix"))?;
    let fields = take::<FIELDS>(input)?;
    let checksum = take::<4>(input)?;
    let mut rest = fields.as_slice();
    if take::<8>(&mut rest)? != MAGIC {
        return Err(invalid("not a frame of RTDB"));
    }
    if crc(0, &fields).to_le_bytes() != checksum {
        return Err(invalid("invalid frame prefix checksum"));
    }
    let length = u64::from_le_bytes(take(&mut rest)?);
    let stamp = Stamp { position: u64::from_le_bytes(take(&mut rest)?), digest: take(&mut rest)? };
    let expected = take::<4>(&mut rest)?;
    if length > room {
        return Err(invalid("incomplete frame body"));
    }
    let count = usize::try_from(length).map_err(|_| invalid("frame body too large"))?;
    body.try_reserve_exact(count).map_err(io::Error::other)?;
    body.resize(count, 0);
    input.read_exact(body)?;
    if crc(0, body).to_le_bytes() != expected {
        return Err(invalid("invalid frame body checksum"));
    }
    Ok(Frame { stamp, bytes: PREFIX as u64 + length })
}

#[cfg(test)]
mod tests {
    use super::*;

    const STAMP: Stamp = Stamp { position: 9, digest: [8; 32] };

    fn framed(body: &[u8]) -> Vec<u8> {
        let mut wire = prefix(STAMP, body).to_vec();
        wire.extend_from_slice(body);
        wire
    }

    #[test]
    fn the_checksum_is_the_ieee_crc_32_and_is_incremental() {
        assert_eq!(crc(0, b""), 0);
        assert_eq!(crc(0, b"123456789"), 0xcbf4_3926);
        assert_eq!(crc(crc(0, b"1234"), b"56789"), crc(0, b"123456789"));
    }

    #[test]
    fn a_frame_begins_with_the_name_of_rtdb_and_reads_back() -> io::Result<()> {
        for body in [b"".as_slice(), b"abc"] {
            let wire = framed(body);
            assert!(wire.starts_with(b"RTDBFRM1"));
            let mut out = vec![7];
            let length = wire.len() as u64;
            assert_eq!(read(&mut wire.as_slice(), length, &mut out)?, Frame { stamp: STAMP, bytes: length });
            assert_eq!(out, body);
        }
        Ok(())
    }

    #[test]
    fn a_short_frame_and_a_changed_byte_are_refused() {
        let mut wire = framed(b"abc");
        let length = wire.len() as u64;
        let mut out = Vec::new();
        for end in 0..wire.len() {
            assert!(read(&mut &wire[..end], end as u64, &mut out).is_err(), "{end}");
            assert!(read(&mut &wire[..end], length, &mut out).is_err(), "{end}");
        }
        for place in 0..wire.len() {
            wire[place] ^= 1;
            assert!(read(&mut wire.as_slice(), length, &mut out).is_err(), "{place}");
            wire[place] ^= 1;
        }
    }

    #[test]
    fn a_frame_without_the_name_of_rtdb_is_refused() {
        let mut wire = framed(b"abc");
        let (fields, checksum) = wire.split_at_mut(FIELDS);
        fields[..8].copy_from_slice(b"RTDBFRM0");
        checksum[..4].copy_from_slice(&crc(0, fields).to_le_bytes());
        let error = read(&mut wire.as_slice(), wire.len() as u64, &mut Vec::new()).unwrap_err();
        assert_eq!(error.to_string(), "not a frame of RTDB");
    }
}
