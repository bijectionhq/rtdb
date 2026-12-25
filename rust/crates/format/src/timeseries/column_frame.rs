//! One stored column of a time series block: taken from bytes that are not trusted yet, and written.
//!
//! A column is its name behind a two-byte length, the tag of its value type, a flags byte, the validity mask where the
//! flags name one, the length before compression where the payload is compressed, and the payload behind a four-byte length.
//! Numbers are little-endian. A column is read whole or not at all, and each column has one stored form: the bytes that are
//! read are the form of the column that they give, and the bytes after it stay for the next.
//! `verification/verus/ts_column` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::field;
#[cfg(verus_keep_ghost)]
use rtdb_value::field::{bytes16, bytes32, number16, number32, taken};

/// The most bytes that a payload may declare for itself before compression.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_UNPACKED_BYTES: u32 = 0x1000_0000;

/// A column as it is stored, borrowed from the block's bytes.
pub struct ColumnFrame<'a> {
    pub name: &'a [u8],
    pub name_len: u16,
    /// The byte that names the value type.
    pub tag: u8,
    pub validity: Option<&'a [u8]>,
    /// Whether the payload is compressed.
    pub packed: bool,
    /// The length of the payload before compression.
    pub raw_len: u32,
    pub payload: &'a [u8],
}

/// Why bytes are no column.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misframed {
    NameLength,
    EmptyName,
    Name,
    Kind,
    Flags,
    Validity,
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
    pub validity: Option<Seq<u8>>,
    /// The length before compression, where the payload is compressed.
    pub unpacked: Option<u32>,
    pub payload: Seq<u8>,
}

/// The bytes of a mask over `rows`: eight for each 64 rows begun.
pub open spec fn mask_len(rows: u32) -> int { (rows as int + 63) / 64 * 8 }

pub open spec fn flags_of(masked: bool, packed: bool) -> u8 {
    if masked { if packed { 3 } else { 1 } } else if packed { 2 } else { 0 }
}

pub open spec fn masked(flags: u8) -> bool { flags == 1 || flags == 3 }

pub open spec fn packed(flags: u8) -> bool { flags == 2 || flags == 3 }

/// A column that a block of `rows` rows can store.
pub open spec fn proper(column: Column, rows: u32) -> bool {
    &&& 0 < column.name.len() <= u16::MAX
    &&& column.validity matches Some(mask) ==> mask.len() == mask_len(rows)
    &&& column.unpacked matches Some(length) ==> length <= MAX_UNPACKED_BYTES
    &&& column.payload.len() <= u32::MAX
}

/// The stored form of `column` in front of `tail`.
pub open spec fn written(column: Column, tail: Seq<u8>) -> Seq<u8> {
    let payload = bytes32(column.payload.len() as u32) + (column.payload + tail);
    let unpacked = match column.unpacked { Some(length) => bytes32(length) + payload, None => payload };
    let mask = match column.validity { Some(mask) => mask + unpacked, None => unpacked };
    let kind = seq![column.tag, flags_of(column.validity is Some, column.unpacked is Some)] + mask;
    bytes16(column.name.len() as u16) + (column.name + kind)
}

pub open spec fn read_mask(flags: u8, input: Seq<u8>, rows: u32) -> Option<(Option<Seq<u8>>, Seq<u8>)> {
    if masked(flags) {
        match taken(input, mask_len(rows)) { Some((mask, rest)) => Some((Some(mask), rest)), None => None }
    } else {
        Some((None, input))
    }
}

pub open spec fn read_unpacked(flags: u8, input: Seq<u8>) -> Option<(Option<u32>, Seq<u8>)> {
    if packed(flags) {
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

/// The column in front of `input` and the bytes after it, or nothing where no column of `rows` rows is there.
pub open spec fn read(input: Seq<u8>, rows: u32) -> Option<(Column, Seq<u8>)> {
    match read_name(input) {
        Some((name, at_kind)) => match taken(at_kind, 2) {
            Some((kind, at_mask)) => if kind[1] > 3 { None } else {
                match read_mask(kind[1], at_mask, rows) {
                    Some((validity, at_length)) => match read_unpacked(kind[1], at_length) {
                        Some((unpacked, at_payload)) => match read_payload(at_payload) {
                            Some((payload, rest)) => Some((Column { name, tag: kind[0], validity, unpacked, payload }, rest)),
                            None => None,
                        },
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
            validity: match self.validity { Some(mask) => Some(mask@), None => None },
            unpacked: if self.packed { Some(self.raw_len) } else { None },
            payload: self.payload@,
        }
    }
}

}

/// The flags of a column that has a validity mask or a compressed payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == flags_of(masked, packed)))]
pub fn flags(masked: bool, packed: bool) -> u8 {
    match (masked, packed) {
        (false, false) => 0,
        (true, false) => 1,
        (false, true) => 2,
        (true, true) => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mask_len(rows)))]
fn mask_bytes(rows: u32) -> usize {
    let words = if rows % 64 == 0 { rows / 64 } else { rows / 64 + 1 };
    words as usize * 8
}

/// Writes `frame` as the next column of a block of `rows` rows. Where it has no stored form, the answer is no and nothing is
/// written.
#[must_use]
#[cfg_attr(verus_keep_ghost, verus_spec(stored => ensures
    stored ==> proper(frame.column(), rows) && final(out)@ == old(out)@ + written(frame.column(), Seq::empty()),
    !stored ==> *final(out) == *old(out) && !(proper(frame.column(), rows) && frame.name_len == frame.name@.len()),
))]
pub fn write_column(out: &mut Vec<u8>, frame: &ColumnFrame<'_>, rows: u32) -> bool {
    if frame.name_len == 0 || frame.name.len() != frame.name_len as usize { return false; }
    if frame.payload.len() as u64 > u32::MAX as u64 { return false; }
    if frame.packed && frame.raw_len > MAX_UNPACKED_BYTES { return false; }
    let masked = match frame.validity {
        Some(mask) => {
            if mask.len() != mask_bytes(rows) { return false; }
            true
        }
        None => false,
    };
    let kind = [frame.tag, flags(masked, frame.packed)];
    field::put_u16(out, frame.name_len);
    field::put(out, frame.name);
    field::put(out, &kind);
    if let Some(mask) = frame.validity { field::put(out, mask); }
    if frame.packed { field::put_u32(out, frame.raw_len); }
    field::put_u32(out, frame.payload.len() as u32);
    field::put(out, frame.payload);
    #[cfg(verus_keep_ghost)]
    proof! {
        let column = frame.column();
        assert(kind@ =~= seq![column.tag, flags_of(column.validity is Some, column.unpacked is Some)]);
        assert(out@ =~= old(out)@ + written(column, Seq::empty()));
    }
    true
}

/// Takes the next column of a block of `rows` rows. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(frame) ==> read((*old(input))@, rows) == Some((frame.column(), (*final(input))@))
        && frame.name_len == frame.name@.len() && (!frame.packed ==> frame.raw_len == frame.payload@.len()),
    out is Err ==> read((*old(input))@, rows) is None && *final(input) == *old(input),
))]
pub fn read_column<'a>(input: &mut &'a [u8], rows: u32) -> Result<ColumnFrame<'a>, Misframed> {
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
    let (masked, packed) = match kind[1] {
        0 => (false, false),
        1 => (true, false),
        2 => (false, true),
        3 => (true, true),
        _ => return Err(Misframed::Flags),
    };
    let validity = if masked {
        match field::take(&mut rest, mask_bytes(rows)) {
            Some(mask) => Some(mask),
            None => return Err(Misframed::Validity),
        }
    } else {
        None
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
    Ok(ColumnFrame { name, name_len, tag: kind[0], validity, packed, raw_len, payload })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// A column named `ab` over 65 rows with a mask and a compressed payload of three bytes that declares `unpacked`.
    fn stored(unpacked: u32) -> Vec<u8> {
        let mut bytes = vec![2, 0, b'a', b'b', 7, flags(true, true)];
        bytes.extend_from_slice(&[0xff; 16]);
        bytes.extend_from_slice(&unpacked.to_le_bytes());
        bytes.extend_from_slice(&[3, 0, 0, 0, 4, 5, 6]);
        bytes
    }

    fn refusal(bytes: &[u8]) -> Misframed {
        let mut input = bytes;
        let why = read_column(&mut input, 65).err().unwrap();
        assert_eq!(input, bytes, "a refusal leaves the cursor");
        why
    }

    #[test]
    fn a_column_is_read_whole_and_leaves_what_follows_it() {
        let mut bytes = stored(MAX_UNPACKED_BYTES);
        bytes.push(9);
        let mut input = bytes.as_slice();
        let frame = read_column(&mut input, 65).unwrap();
        assert_eq!((frame.name, frame.name_len, frame.tag), (&b"ab"[..], 2, 7));
        assert_eq!((frame.validity, frame.packed, frame.raw_len), (Some(&[0xff; 16][..]), true, MAX_UNPACKED_BYTES));
        assert_eq!((frame.payload, input), (&[4, 5, 6][..], &[9][..]));
    }

    #[test]
    fn a_column_is_written_in_the_form_that_is_read() {
        let bytes = stored(8);
        let frame = read_column(&mut bytes.as_slice(), 65).unwrap();
        let mut out = vec![1];
        assert!(write_column(&mut out, &frame, 65));
        assert_eq!((out[0], &out[1..]), (1, bytes.as_slice()));
        for (broken, rows) in [
            (ColumnFrame { name_len: 3, ..read_column(&mut bytes.as_slice(), 65).unwrap() }, 65),
            (ColumnFrame { raw_len: MAX_UNPACKED_BYTES + 1, ..read_column(&mut bytes.as_slice(), 65).unwrap() }, 65),
            (frame, 64),
        ] {
            assert!(!write_column(&mut out, &broken, rows));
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
        unknown[5] = 4;
        assert_eq!(refusal(&unknown), Misframed::Flags);
        assert_eq!(refusal(&[0, 0, 7, 0, 0, 0, 0, 0]), Misframed::EmptyName);
    }
}
