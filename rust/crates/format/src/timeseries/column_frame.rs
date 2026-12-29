//! One stored column of a time series block: taken from bytes that are not trusted yet, and written.
//!
//! A column is its name behind a two-byte length, the tag of its value type, a byte that says whether its payload is
//! compressed, the length before compression where the payload is compressed, and the payload behind a four-byte length.
//! Numbers are little-endian. A column is read whole or not at all, and each column has one stored form: the bytes that are
//! read are the form of the column that they give, and the bytes after it stay for the next.
//! `verification/verus/ts_column` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::{bytes16, bytes32, number16, number32, taken};

/// The most bytes that a payload may declare for itself before compression.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_UNPACKED_BYTES: u32 = 0x1000_0000;

/// A column as it is stored, borrowed from the block's bytes.
pub struct ColumnFrame<'a> {
    pub name: &'a [u8],
    pub name_len: u16,
    /// The byte that names the value type.
    pub tag: u8,
    /// Whether the payload is compressed.
    pub packed: bool,
    /// The length of the payload before compression.
    pub raw_len: u32,
    pub payload: &'a [u8],
}

/// Why bytes are no column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misframed {
    NameLength,
    EmptyName,
    Name,
    Kind,
    Packing,
    UnpackedLength,
    UnpackedLimit,
    PayloadLength,
    Payload,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a stored column says.
pub ghost struct Column {
    pub name: Seq<u8>,
    pub tag: u8,
    /// The length before compression, where the payload is compressed.
    pub unpacked: Option<u32>,
    pub payload: Seq<u8>,
}

/// The byte that says whether a payload is compressed.
pub open spec fn packing(packed: bool) -> u8 { if packed { 1 } else { 0 } }

/// A column that a block can store.
pub open spec fn proper(column: Column) -> bool {
    &&& 0 < column.name.len() <= u16::MAX
    &&& column.unpacked matches Some(length) ==> length <= MAX_UNPACKED_BYTES
    &&& column.payload.len() <= u32::MAX
}

/// The stored form of `column` in front of `tail`.
pub open spec fn written(column: Column, tail: Seq<u8>) -> Seq<u8> {
    let payload = bytes32(column.payload.len() as u32) + (column.payload + tail);
    let unpacked = match column.unpacked { Some(length) => bytes32(length) + payload, None => payload };
    let kind = seq![column.tag, packing(column.unpacked is Some)] + unpacked;
    bytes16(column.name.len() as u16) + (column.name + kind)
}

pub open spec fn read_unpacked(packed: bool, input: Seq<u8>) -> Option<(Option<u32>, Seq<u8>)> {
    if packed {
        match taken(input, 4) {
            Some((length, rest)) => if number32(length) <= MAX_UNPACKED_BYTES {
                Some((Some(number32(length)), rest))
            } else {
                None
            },
            None => None,
        }
    } else {
        Some((None, input))
    }
}

pub open spec fn read_payload(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match taken(input, 4) {
        Some((length, rest)) => taken(rest, number32(length) as int),
        None => None,
    }
}

pub open spec fn read_name(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match taken(input, 2) {
        Some((length, rest)) => if number16(length) == 0 {
            None
        } else {
            taken(rest, number16(length) as int)
        },
        None => None,
    }
}

/// The column in front of `input` and the bytes after it, or nothing where no column is there.
pub open spec fn read(input: Seq<u8>) -> Option<(Column, Seq<u8>)> {
    match read_name(input) {
        Some((name, at_kind)) => match taken(at_kind, 2) {
            Some((kind, at_length)) => if kind[1] > 1 { None } else {
                match read_unpacked(kind[1] == 1, at_length) {
                    Some((unpacked, at_payload)) => match read_payload(at_payload) {
                        Some((payload, rest)) => Some((Column { name, tag: kind[0], unpacked, payload }, rest)),
                        None => None,
                    },
                    None => None,
                }
            },
            None => None,
        },
        None => None,
    }
}

impl<'a> ColumnFrame<'a> {
    pub open spec fn column(self) -> Column {
        Column {
            name: self.name@,
            tag: self.tag,
            unpacked: if self.packed { Some(self.raw_len) } else { None },
            payload: self.payload@,
        }
    }
}

}

/// Writes `frame` as the next column of a block. Where it has no stored form, the answer is no and nothing is
/// written.
#[must_use]
#[cfg_attr(verus_keep_ghost, verus_spec(stored => ensures
    stored ==> proper(frame.column()) && final(out)@ == old(out)@ + written(frame.column(), Seq::empty()),
    !stored ==> *final(out) == *old(out) && !(proper(frame.column()) && frame.name_len == frame.name@.len()),
))]
pub fn write_column(out: &mut Vec<u8>, frame: &ColumnFrame<'_>) -> bool {
    if frame.name_len == 0 || frame.name.len() != frame.name_len as usize { return false; }
    if frame.payload.len() as u64 > u32::MAX as u64 { return false; }
    if frame.packed && frame.raw_len > MAX_UNPACKED_BYTES { return false; }
    let kind = [frame.tag, if frame.packed { 1u8 } else { 0u8 }];
    field::put_u16(out, frame.name_len);
    field::put(out, frame.name);
    field::put(out, &kind);
    if frame.packed { field::put_u32(out, frame.raw_len); }
    field::put_u32(out, frame.payload.len() as u32);
    field::put(out, frame.payload);
    #[cfg(verus_keep_ghost)]
    proof! {
        let column = frame.column();
        assert(kind@ =~= seq![column.tag, packing(column.unpacked is Some)]);
        assert(out@ =~= old(out)@ + written(column, Seq::empty()));
    }
    true
}

/// Takes the next column of a block. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(frame) ==> read((*old(input))@) == Some((frame.column(), (*final(input))@))
        && frame.name_len == frame.name@.len() && (!frame.packed ==> frame.raw_len == frame.payload@.len()),
    out is Err ==> read((*old(input))@) is None && *final(input) == *old(input),
))]
pub fn read_column<'a>(input: &mut &'a [u8]) -> Result<ColumnFrame<'a>, Misframed> {
    let mut rest: &'a [u8] = *input;
    let name_len = match field::u16_le(&mut rest) {
        Some(length) => length,
        None => return Err(Misframed::NameLength),
    };
    if name_len == 0 { return Err(Misframed::EmptyName); }
    let name = match field::take(&mut rest, name_len as usize) {
        Some(name) => name,
        None => return Err(Misframed::Name),
    };
    let kind = match field::array::<2>(&mut rest) {
        Some(kind) => kind,
        None => return Err(Misframed::Kind),
    };
    let packed = match kind[1] {
        0 => false,
        1 => true,
        _ => return Err(Misframed::Packing),
    };
    let unpacked = if packed {
        match field::u32_le(&mut rest) {
            Some(length) => {
                if length > MAX_UNPACKED_BYTES { return Err(Misframed::UnpackedLimit); }
                Some(length)
            }
            None => return Err(Misframed::UnpackedLength),
        }
    } else {
        None
    };
    let payload_len = match field::u32_le(&mut rest) {
        Some(length) => length,
        None => return Err(Misframed::PayloadLength),
    };
    let payload = match field::take(&mut rest, payload_len as usize) {
        Some(payload) => payload,
        None => return Err(Misframed::Payload),
    };
    *input = rest;
    let raw_len = match unpacked { Some(length) => length, None => payload_len };
    Ok(ColumnFrame { name, name_len, tag: kind[0], packed, raw_len, payload })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// A column named `ab` with a compressed payload of three bytes that declares `unpacked`.
    fn stored(unpacked: u32) -> Vec<u8> {
        let mut bytes = vec![2, 0, b'a', b'b', 7, 1];
        bytes.extend_from_slice(&unpacked.to_le_bytes());
        bytes.extend_from_slice(&[3, 0, 0, 0, 4, 5, 6]);
        bytes
    }

    fn refusal(bytes: &[u8]) -> Misframed {
        let mut input = bytes;
        let why = read_column(&mut input).err().unwrap();
        assert_eq!(input, bytes, "a refusal leaves the cursor");
        why
    }

    #[test]
    fn a_column_is_read_whole_and_leaves_what_follows_it() {
        let mut bytes = stored(MAX_UNPACKED_BYTES);
        bytes.push(9);
        let mut input = bytes.as_slice();
        let frame = read_column(&mut input).unwrap();
        assert_eq!((frame.name, frame.name_len, frame.tag), (&b"ab"[..], 2, 7));
        assert_eq!((frame.packed, frame.raw_len), (true, MAX_UNPACKED_BYTES));
        assert_eq!((frame.payload, input), (&[4, 5, 6][..], &[9][..]));
    }

    #[test]
    fn a_column_is_written_in_the_form_that_is_read() {
        let bytes = stored(8);
        let frame = read_column(&mut bytes.as_slice()).unwrap();
        let mut out = vec![1];
        assert!(write_column(&mut out, &frame));
        assert_eq!((out[0], &out[1..]), (1, bytes.as_slice()));
        for broken in [
            ColumnFrame { name_len: 3, ..read_column(&mut bytes.as_slice()).unwrap() },
            ColumnFrame { raw_len: MAX_UNPACKED_BYTES + 1, ..frame },
        ] {
            assert!(!write_column(&mut out, &broken));
            assert_eq!(out.len(), 1 + bytes.len(), "a refusal writes nothing");
        }
    }

    #[test]
    fn a_part_of_a_column_is_no_column() {
        let bytes = stored(8);
        for cut in 0..bytes.len() { refusal(&bytes[..cut]); }
    }

    #[test]
    fn a_column_that_no_writer_stores_is_refused() {
        assert_eq!(refusal(&stored(MAX_UNPACKED_BYTES + 1)), Misframed::UnpackedLimit);
        let mut unknown = stored(8);
        unknown[5] = 2;
        assert_eq!(refusal(&unknown), Misframed::Packing);
        assert_eq!(refusal(&[0, 0, 7, 0, 0, 0, 0, 0]), Misframed::EmptyName);
    }
}
