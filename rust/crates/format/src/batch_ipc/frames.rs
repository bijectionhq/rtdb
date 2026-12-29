//! The frames of a stored batch: how long each is, and the head of a compact one.
//!
//! A frame stands behind its length. A compact frame names its schema by id, and may carry the schema itself, padded so
//! that the Arrow messages behind it begin at a multiple of eight. `verification/verus/batch_frames` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::field::{be_number, bytes32, number32, taken},
    vstd::prelude::*,
};

/// `RTCS`, as a little-endian number.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAGIC: u32 = 0x5343_5452;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const VERSION: u8 = 1;
/// The kind of a frame that only names its schema.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const REFERENCE: u8 = 1;
/// The kind of a frame that carries its schema.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const DEFINITION: u8 = 2;
/// The bytes in front of the messages of a frame that only names its schema.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const HEADER: usize = 24;
/// The bytes in front of a carried schema: its length and four zeros.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PREFIX: usize = 8;

pub(super) struct Compact<'a> {
    pub schema_id: [u8; 16],
    pub schema: Option<&'a [u8]>,
    /// Where the Arrow messages begin.
    pub body: usize,
}

/// Why bytes are no compact frame.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Header,
    Version,
    Reserved,
    Kind,
    Definition,
    DefinitionReserved,
    Padding,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The frame behind its length, which is eight big-endian bytes, and the bytes after it.
pub(super) open spec fn frame_in(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match taken(input, 4) {
        Some((high, rest)) => match taken(rest, 4) {
            Some((low, rest)) => taken(rest, be_number(high) * 0x1_0000_0000 + be_number(low)),
            None => None,
        },
        None => None,
    }
}

pub(super) open spec fn zero(bytes: Seq<u8>) -> bool { forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0 }

/// How many zeros follow `length` bytes up to a multiple of eight.
pub(super) open spec fn gap_of(length: int) -> int { (8 - length % 8) % 8 }

/// A carried schema and the bytes behind its padding.
pub(super) open spec fn definition_in(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match taken(input, 4) {
        Some((length, rest)) => match taken(rest, 4) {
            Some((reserved, rest)) => match taken(rest, be_number(length) as int) {
                Some((schema, rest)) => match taken(rest, gap_of(schema.len() as int)) {
                    Some((padding, rest)) => if zero(reserved) && zero(padding) { Some((schema, rest)) } else { None },
                    None => None,
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

/// The schema's id, the schema where the frame carries it, and the Arrow messages.
pub(super) open spec fn compact_in(frame: Seq<u8>) -> Option<(Seq<u8>, Option<Seq<u8>>, Seq<u8>)> {
    match taken(frame, 4) {
        Some((magic, rest)) => match taken(rest, 4) {
            Some((marks, rest)) => match taken(rest, 16) {
                Some((id, rest)) =>
                    if number32(magic) != MAGIC || marks[0] != VERSION || marks[2] != 0 || marks[3] != 0 {
                        None
                    } else if marks[1] == REFERENCE {
                        Some((id, None, rest))
                    } else if marks[1] == DEFINITION {
                        match definition_in(rest) {
                            Some((schema, body)) => Some((id, Some(schema), body)),
                            None => None,
                        }
                    } else {
                        None
                    },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

pub(super) open spec fn seen(schema: Option<&[u8]>) -> Option<Seq<u8>> {
    match schema { Some(schema) => Some(schema@), None => None }
}

/// The number as four big-endian bytes.
pub(super) open spec fn be_bytes(n: u32) -> Seq<u8> {
    seq![((n >> 24u32) & 255) as u8, ((n >> 16u32) & 255) as u8, ((n >> 8u32) & 255) as u8, (n & 255) as u8]
}

pub(super) proof fn a_big_endian_number_has_one_form(n: u32)
    ensures be_bytes(n).len() == 4, be_number(be_bytes(n)) == n,
{
    assert(n & 255 < 256 && (n >> 8u32) & 255 < 256 && (n >> 16u32) & 255 < 256 && (n >> 24u32) & 255 < 256) by (bit_vector);
    assert(n == (((n >> 24u32) & 255) << 24u32) | (((n >> 16u32) & 255) << 16u32) | (((n >> 8u32) & 255) << 8u32) | (n & 255))
        by (bit_vector);
}

pub(super) open spec fn marks_of(kind: u8) -> Seq<u8> { seq![VERSION, kind, 0u8, 0u8] }

/// What stands in front of a schema of this length, or of the messages where the frame only names its schema.
pub(super) open spec fn head_of(id: Seq<u8>, schema: Option<u32>) -> Seq<u8> {
    match schema {
        Some(length) => bytes32(MAGIC) + marks_of(DEFINITION) + id + be_bytes(length) + seq![0u8, 0u8, 0u8, 0u8],
        None => bytes32(MAGIC) + marks_of(REFERENCE) + id,
    }
}

/// `rest` is the end of `whole`.
pub(super) open spec fn ends(whole: Seq<u8>, rest: Seq<u8>) -> bool {
    rest.len() <= whole.len() && rest == whole.skip(whole.len() - rest.len())
}

/// What is left behind a part of the end is the end again.
proof fn an_end_of_an_end(whole: Seq<u8>)
    ensures
        ends(whole, whole),
        forall|rest: Seq<u8>, width: int| ends(whole, rest) && 0 <= width <= rest.len()
            ==> ends(whole, #[trigger] rest.skip(width)),
{
    assert(whole.skip(0) =~= whole);
    assert forall|rest: Seq<u8>, width: int| ends(whole, rest) && 0 <= width <= rest.len()
        implies ends(whole, #[trigger] rest.skip(width)) by {
        let left = rest.skip(width);
        assert(left =~= whole.skip(whole.len() - left.len()));
    }
}

/// What stands behind a carried schema is the end of the frame.
proof fn a_definition_is_in_front(whole: Seq<u8>, rest: Seq<u8>)
    requires ends(whole, rest),
    ensures definition_in(rest) matches Some((_, body)) ==> ends(whole, body),
{
    an_end_of_an_end(whole);
}
}

/// The next four bytes as a big-endian number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> (taken((*old(input))@, 4) matches Some((field, rest))
        && n == be_number(field) && rest == (*final(input))@),
    out is None ==> taken((*old(input))@, 4) is None,
))]
fn number(input: &mut &[u8]) -> Option<u32> {
    match field::array::<4>(input) {
        Some(b) => Some(((b[0] as u32) << 24u32) | ((b[1] as u32) << 16u32) | ((b[2] as u32) << 8u32) | b[3] as u32),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == zero(bytes@)))]
pub(super) fn is_zero(bytes: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= bytes.len(), zero(bytes@.take(at as int)),
        decreases bytes.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < at + 1 implies #[trigger] bytes@.take(at + 1)[i] == 0 by {
                if i < at { assert(bytes@.take(at as int)[i] == 0); }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(at as int) =~= bytes@); }
    true
}

/// How long the frame is whose length `bytes` begin with, where they hold all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(length) ==> 8 + length <= bytes@.len()
        && frame_in(bytes@) == Some((bytes@.subrange(8, 8 + length), bytes@.skip(8 + length))),
    out is None ==> frame_in(bytes@) is None,
))]
pub(super) fn frame_length(bytes: &[u8]) -> Option<usize> {
    let mut rest = bytes;
    let high = match number(&mut rest) { Some(high) => high, None => return None };
    let low = match number(&mut rest) { Some(low) => low, None => return None };
    let length = high as u64 * 0x1_0000_0000 + low as u64;
    if length > rest.len() as u64 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= bytes@.skip(8));
        assert(rest@.take(length as int) =~= bytes@.subrange(8, 8 + length));
        assert(rest@.skip(length as int) =~= bytes@.skip(8 + length));
    }
    Some(length as usize)
}

/// Whether the bytes of a frame are those of a compact one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (taken(frame@, 4) matches Some((magic, _)) && number32(magic) == MAGIC),
))]
pub(super) fn is_compact(frame: &[u8]) -> bool {
    let mut rest = frame;
    match field::u32_le(&mut rest) { Some(magic) => magic == MAGIC, None => false }
}

/// Whether the first frame of a stored batch has the whole head of a compact frame of this kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bytes@.len() >= 8 + HEADER && number32(bytes@.subrange(8, 12)) == MAGIC && bytes@[12] == VERSION && bytes@[13] == kind),
))]
pub(super) fn begins_with(bytes: &[u8], kind: u8) -> bool {
    if bytes.len() < 8 + HEADER { return false; }
    let mut rest = bytes;
    if field::take(&mut rest, 8).is_none() { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@.take(4) =~= bytes@.subrange(8, 12)); }
    is_compact(rest) && bytes[12] == VERSION && bytes[13] == kind
}

/// How many zeros follow a schema of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == gap_of(length as int), out < 8))]
pub(super) fn gap(length: usize) -> usize { (8 - length % 8) % 8 }

/// How many bytes stand in front of the messages, where the frame carries a schema of this length or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(length) ==> length == (match schema {
        Some(schema) => 32 + schema + gap_of(schema as int),
        None => 24,
    }),
    out is None ==> (schema matches Some(schema) && (schema > u32::MAX || 32 + schema + gap_of(schema as int) > usize::MAX)),
))]
pub(super) fn head_length(schema: Option<usize>) -> Option<usize> {
    match schema {
        Some(schema) => {
            if schema as u64 > u32::MAX as u64 { return None; }
            match schema.checked_add(gap(schema)) { Some(padded) => padded.checked_add(HEADER + PREFIX), None => None }
        }
        None => Some(HEADER),
    }
}

/// Writes what stands in front of a schema of this length, or of the messages where the frame only names its schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == head_of(id@, schema)))]
pub(super) fn write_head(id: &[u8; 16], schema: Option<u32>) -> Vec<u8> {
    let kind = if schema.is_some() { DEFINITION } else { REFERENCE };
    let marks = [VERSION, kind, 0u8, 0u8];
    let mut out = Vec::with_capacity(HEADER + PREFIX);
    field::put_u32(&mut out, MAGIC);
    field::put(&mut out, &marks);
    field::put(&mut out, id);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(marks@ =~= marks_of(kind));
        assert(out@ =~= bytes32(MAGIC) + marks_of(kind) + id@);
    }
    if let Some(n) = schema {
        let length = [((n >> 24u32) & 255) as u8, ((n >> 16u32) & 255) as u8, ((n >> 8u32) & 255) as u8, (n & 255) as u8];
        let reserved = [0u8, 0u8, 0u8, 0u8];
        field::put(&mut out, &length);
        field::put(&mut out, &reserved);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(length@ =~= be_bytes(n));
            assert(reserved@ =~= seq![0u8, 0u8, 0u8, 0u8]);
        }
    }
    out
}

/// Takes a carried schema with its padding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(schema) ==> definition_in((*old(input))@) == Some((schema@, (*final(input))@)),
    out is Err ==> definition_in((*old(input))@) is None,
))]
fn read_definition<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Misread> {
    let length = match number(input) { Some(length) => length, None => return Err(Misread::Definition) };
    let reserved = match field::take(input, 4) { Some(reserved) => reserved, None => return Err(Misread::Definition) };
    if !is_zero(reserved) { return Err(Misread::DefinitionReserved); }
    let schema = match field::take(input, length as usize) { Some(schema) => schema, None => return Err(Misread::Definition) };
    let padding = match field::take(input, gap(schema.len())) { Some(padding) => padding, None => return Err(Misread::Definition) };
    if !is_zero(padding) { return Err(Misread::Padding); }
    Ok(schema)
}

/// Reads the head of a compact frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(read) ==> read.body <= frame@.len()
        && compact_in(frame@) == Some((read.schema_id@, seen(read.schema), frame@.skip(read.body as int))),
    out is Err ==> compact_in(frame@) is None,
))]
pub(super) fn read_compact(frame: &[u8]) -> Result<Compact<'_>, Misread> {
    let mut rest = frame;
    #[cfg(verus_keep_ghost)]
    proof! { an_end_of_an_end(frame@); }
    let magic = match field::u32_le(&mut rest) { Some(magic) => magic, None => return Err(Misread::Header) };
    let marks = match field::array::<4>(&mut rest) { Some(marks) => marks, None => return Err(Misread::Header) };
    let schema_id = match field::array::<16>(&mut rest) { Some(id) => id, None => return Err(Misread::Header) };
    if magic != MAGIC { return Err(Misread::Header); }
    if marks[0] != VERSION { return Err(Misread::Version); }
    if marks[2] != 0 || marks[3] != 0 { return Err(Misread::Reserved); }
    let schema = if marks[1] == REFERENCE {
        None
    } else if marks[1] == DEFINITION {
        #[cfg(verus_keep_ghost)]
        proof! { a_definition_is_in_front(frame@, rest@); }
        match read_definition(&mut rest) { Ok(schema) => Some(schema), Err(why) => return Err(why) }
    } else {
        return Err(Misread::Kind);
    };
    Ok(Compact { schema_id, schema, body: frame.len() - rest.len() })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Header => "A compact fragment frame header is truncated"@,
        Self::Version => "Unsupported compact fragment frame version"@,
        Self::Reserved => "Compact fragment frame has nonzero reserved header bytes"@,
        Self::Kind => "Unknown compact fragment frame kind"@,
        Self::Definition => "A compact fragment schema definition is truncated"@,
        Self::DefinitionReserved => "Compact fragment schema definition has nonzero reserved bytes"@,
        Self::Padding => "Compact fragment schema padding is nonzero"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Header => "A compact fragment frame header is truncated",
            Self::Version => "Unsupported compact fragment frame version",
            Self::Reserved => "Compact fragment frame has nonzero reserved header bytes",
            Self::Kind => "Unknown compact fragment frame kind",
            Self::Definition => "A compact fragment schema definition is truncated",
            Self::DefinitionReserved => "Compact fragment schema definition has nonzero reserved bytes",
            Self::Padding => "Compact fragment schema padding is nonzero",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_frame_stands_behind_its_length() {
        assert_eq!(frame_length(&[0, 0, 0, 0, 0, 0, 0, 2, 5, 6, 7]), Some(2));
        assert_eq!(frame_length(&[0, 0, 0, 0, 0, 0, 0, 2, 5]), None);
        assert_eq!(frame_length(&[0, 0, 0, 1, 0, 0, 0, 0, 5]), None);
        assert_eq!(frame_length(&[0; 7]), None);
    }

    #[test]
    fn a_written_head_reads_back() {
        let named = [write_head(&[7; 16], None), vec![1, 2]].concat();
        assert_eq!(&named[..8], b"RTCS\x01\x01\0\0");
        let read = read_compact(&named).ok().unwrap();
        assert_eq!((read.schema_id, read.schema, read.body), ([7; 16], None, HEADER));
        for length in 0..17usize {
            let schema = vec![3; length];
            let head = [write_head(&[7; 16], Some(length as u32)), schema.clone(), vec![0; gap(length)]].concat();
            assert_eq!((Some(head.len()), head.len() % 8), (head_length(Some(length)), 0));
            let frame = [head.clone(), vec![9]].concat();
            let read = read_compact(&frame).ok().unwrap();
            assert_eq!((read.schema_id, read.schema, read.body), ([7; 16], Some(&schema[..]), head.len()));
            assert_eq!(read_compact(&head[..head.len() - 1]).err(), Some(Misread::Definition));
        }
        assert_eq!(head_length(None), Some(HEADER));
    }

    #[test]
    fn a_head_with_other_bytes_is_refused() {
        let good = [write_head(&[7; 16], Some(1)), vec![3, 0, 0, 0, 0, 0, 0, 0]].concat();
        for (at, why) in [(0, Misread::Header), (4, Misread::Version), (6, Misread::Reserved), (7, Misread::Reserved),
            (5, Misread::Kind), (28, Misread::DefinitionReserved), (39, Misread::Padding)] {
            let mut bytes = good.clone();
            bytes[at] = 9;
            assert_eq!(read_compact(&bytes).err(), Some(why));
        }
        assert_eq!(read_compact(&good[..23]).err(), Some(Misread::Header));
        let stored = [vec![0; 8], good].concat();
        assert!(begins_with(&stored, DEFINITION) && !begins_with(&stored, REFERENCE) && !begins_with(&stored[..31], DEFINITION));
    }
}
