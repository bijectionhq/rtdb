//! The sections of a time series block, taken from bytes that are not trusted yet.
//!
//! A block is a header of 36 bytes, the timestamps, the columns, and what is left for the retractions where the header names
//! them. Without them no byte may be left. The header states the first and last timestamp, in order, and both zero for a block
//! without rows, and the value type of the first column. A block is read whole or not at all, and each has one stored form.
//! `verification/verus/ts_column` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

use super::column_frame::{ColumnFrame, Misframed, read_column};
#[cfg(verus_keep_ghost)]
use super::column_frame::{proper, read, written};
use rtdb_value::field;
#[cfg(verus_keep_ghost)]
use rtdb_value::field::{bytes16, bytes32, number16, number32, taken};

/// `RTDBTS03`, as a little-endian number.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MAGIC: u64 = 0x3330_5354_4244_5452;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Header {
    pub rows: u32,
    pub columns: u16,
    /// The byte that names the value type of the first column.
    pub tag: u8,
    /// Whether retractions follow the columns.
    pub retracted: bool,
    pub first: i64,
    pub last: i64,
    /// The length of the stored timestamps.
    pub ts_len: u32,
}

/// The parts of a block, borrowed from its bytes.
pub struct Sections<'a> {
    pub header: Header,
    pub timestamps: &'a [u8],
    pub columns: Vec<ColumnFrame<'a>>,
    pub retractions: Option<&'a [u8]>,
}

/// Why bytes are no block.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Broken {
    Header,
    NoColumns,
    Flags,
    Bounds,
    Timestamps,
    Column(Misframed),
    FirstColumn,
    Trailing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a stored block says.
pub ghost struct Block {
    pub header: Header,
    pub timestamps: Seq<u8>,
    pub columns: Seq<super::column_frame::Column>,
    pub retractions: Option<Seq<u8>>,
}

pub open spec fn bounded(rows: u32, first: i64, last: i64) -> bool {
    first <= last && (rows > 0 || (first == 0 && last == 0))
}

pub open spec fn proper_header(header: Header) -> bool {
    header.columns > 0 && bounded(header.rows, header.first, header.last)
}

/// The stored form of `header` in front of `tail`.
pub closed spec fn written_header(header: Header, tail: Seq<u8>) -> Seq<u8> {
    let at_length = bytes32(header.ts_len) + tail;
    let at_first = spec_u64_to_le_bytes(header.first as u64) + (spec_u64_to_le_bytes(header.last as u64) + at_length);
    let at_kind = seq![header.tag, if header.retracted { 1u8 } else { 0u8 }] + at_first;
    spec_u64_to_le_bytes(MAGIC) + (bytes32(header.rows) + (bytes16(header.columns) + at_kind))
}

/// The header in front of `input` and the bytes after it.
pub closed spec fn header_in(input: Seq<u8>) -> Option<(Header, Seq<u8>)> {
    match taken(input, 8) {
        Some((magic, at_rows)) => match taken(at_rows, 4) {
            Some((rows, at_columns)) => match taken(at_columns, 2) {
                Some((columns, at_kind)) => match taken(at_kind, 2) {
                    Some((kind, at_first)) => match taken(at_first, 8) {
                        Some((first, at_last)) => match taken(at_last, 8) {
                            Some((last, at_length)) => match taken(at_length, 4) {
                                Some((length, rest)) => {
                                    let header = Header {
                                        rows: number32(rows),
                                        columns: number16(columns),
                                        tag: kind[0],
                                        retracted: kind[1] == 1,
                                        first: spec_u64_from_le_bytes(first) as i64,
                                        last: spec_u64_from_le_bytes(last) as i64,
                                        ts_len: number32(length),
                                    };
                                    if spec_u64_from_le_bytes(magic) == MAGIC && kind[1] <= 1 && proper_header(header) {
                                        Some((header, rest))
                                    } else {
                                        None
                                    }
                                },
                                None => None,
                            },
                            None => None,
                        },
                        None => None,
                    },
                    None => None,
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

/// The next `count` columns of `input` and the bytes after them.
pub open spec fn columns_in(input: Seq<u8>, count: nat, rows: u32) -> Option<(Seq<super::column_frame::Column>, Seq<u8>)>
    decreases count,
{
    if count == 0 {
        Some((Seq::empty(), input))
    } else {
        match read(input, rows) {
            Some((column, rest)) => match columns_in(rest, (count - 1) as nat, rows) {
                Some((more, tail)) => Some((seq![column] + more, tail)),
                None => None,
            },
            None => None,
        }
    }
}

/// The stored form of `columns` in front of `tail`.
pub open spec fn written_columns(columns: Seq<super::column_frame::Column>, tail: Seq<u8>) -> Seq<u8>
    decreases columns.len(),
{
    if columns.len() == 0 { tail } else { written(columns[0], written_columns(columns.skip(1), tail)) }
}

pub open spec fn proper_block(block: Block) -> bool {
    &&& proper_header(block.header)
    &&& block.timestamps.len() == block.header.ts_len
    &&& block.columns.len() == block.header.columns
    &&& forall|i: int| 0 <= i < block.columns.len() ==> proper(#[trigger] block.columns[i], block.header.rows)
    &&& block.columns[0].tag == block.header.tag
    &&& (block.retractions is Some) == block.header.retracted
}

pub open spec fn written_block(block: Block) -> Seq<u8> {
    let tail = match block.retractions { Some(bytes) => bytes, None => Seq::empty() };
    written_header(block.header, block.timestamps + written_columns(block.columns, tail))
}

/// The block that `input` is, or nothing where it is none.
pub open spec fn block_in(input: Seq<u8>) -> Option<Block> {
    match header_in(input) {
        Some((header, at_timestamps)) => match taken(at_timestamps, header.ts_len as int) {
            Some((timestamps, at_columns)) => match columns_in(at_columns, header.columns as nat, header.rows) {
                Some((columns, rest)) => if columns[0].tag != header.tag || (!header.retracted && rest.len() > 0) {
                    None
                } else {
                    Some(Block { header, timestamps, columns, retractions: if header.retracted { Some(rest) } else { None } })
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

pub open spec fn columns_of(frames: Seq<ColumnFrame<'_>>) -> Seq<super::column_frame::Column> {
    Seq::new(frames.len(), |i: int| frames[i].column())
}

impl Sections<'_> {
    pub open spec fn block(self) -> Block {
        Block {
            header: self.header,
            timestamps: self.timestamps@,
            columns: columns_of(self.columns@),
            retractions: match self.retractions { Some(bytes) => Some(bytes@), None => None },
        }
    }
}

/// A header that is stored in front of any bytes is read back.
pub proof fn a_stored_header_reads_back(header: Header, tail: Seq<u8>)
    requires proper_header(header),
    ensures header_in(written_header(header, tail)) == Some((header, tail)),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    field::numbers_have_one_form();
    let (first, last) = (header.first, header.last);
    assert((first as u64) as i64 == first) by (bit_vector);
    assert((last as u64) as i64 == last) by (bit_vector);
    let kind = seq![header.tag, if header.retracted { 1u8 } else { 0u8 }];
    let at_length = bytes32(header.ts_len) + tail;
    let at_last = spec_u64_to_le_bytes(last as u64) + at_length;
    let at_first = spec_u64_to_le_bytes(first as u64) + at_last;
    let at_kind = kind + at_first;
    let at_columns = bytes16(header.columns) + at_kind;
    let at_rows = bytes32(header.rows) + at_columns;
    field::a_part_is_taken(bytes32(header.ts_len), tail);
    field::a_part_is_taken(spec_u64_to_le_bytes(last as u64), at_length);
    field::a_part_is_taken(spec_u64_to_le_bytes(first as u64), at_last);
    field::a_part_is_taken(kind, at_first);
    field::a_part_is_taken(bytes16(header.columns), at_kind);
    field::a_part_is_taken(bytes32(header.rows), at_columns);
    field::a_part_is_taken(spec_u64_to_le_bytes(MAGIC), at_rows);
    assert(kind[0] == header.tag && kind[1] == if header.retracted { 1u8 } else { 0u8 });
}

/// Bytes that are read as a header are its stored form in front of what is left.
pub proof fn a_header_has_one_stored_form(input: Seq<u8>)
    ensures header_in(input) matches Some((header, tail)) ==> proper_header(header) && written_header(header, tail) == input,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    field::numbers_have_one_form();
    if let Some((header, tail)) = header_in(input) {
        field::a_take_splits(input, 8);
        let (magic, at_rows) = taken(input, 8)->0;
        field::a_take_splits(at_rows, 4);
        let (rows, at_columns) = taken(at_rows, 4)->0;
        field::a_take_splits(at_columns, 2);
        let (columns, at_kind) = taken(at_columns, 2)->0;
        field::a_take_splits(at_kind, 2);
        let (kind, at_first) = taken(at_kind, 2)->0;
        field::a_take_splits(at_first, 8);
        let (first, at_last) = taken(at_first, 8)->0;
        field::a_take_splits(at_last, 8);
        let (last, at_length) = taken(at_last, 8)->0;
        field::a_take_splits(at_length, 4);
        let (length, _) = taken(at_length, 4)->0;
        let (a, b) = (spec_u64_from_le_bytes(first), spec_u64_from_le_bytes(last));
        assert((a as i64) as u64 == a) by (bit_vector);
        assert((b as i64) as u64 == b) by (bit_vector);
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(magic)) == magic);
        assert(spec_u64_to_le_bytes(a) == first && spec_u64_to_le_bytes(b) == last);
        assert(bytes32(number32(rows)) == rows && bytes16(number16(columns)) == columns && bytes32(number32(length)) == length);
        assert(seq![header.tag, if header.retracted { 1u8 } else { 0u8 }] =~= kind);
    }
}

}

/// Whether `first` and `last` are the bounds of `rows` timestamps: in order, and both zero where there are none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded(rows, first, last)))]
fn bounds_hold(rows: u32, first: i64, last: i64) -> bool {
    first <= last && (rows > 0 || (first == 0 && last == 0))
}

/// Takes the header of a block. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(header) ==> header_in((*old(input))@) == Some((header, (*final(input))@)) && header.columns > 0,
    out is Err ==> header_in((*old(input))@) is None && *final(input) == *old(input),
))]
pub fn read_header<'a>(input: &mut &'a [u8]) -> Result<Header, Broken> {
    let mut rest: &'a [u8] = *input;
    match field::u64_le(&mut rest) {
        Some(magic) => if magic != MAGIC { return Err(Broken::Header); },
        None => return Err(Broken::Header),
    }
    let rows = match field::u32_le(&mut rest) { Some(rows) => rows, None => return Err(Broken::Header) };
    let columns = match field::u16_le(&mut rest) { Some(columns) => columns, None => return Err(Broken::Header) };
    let kind = match field::array::<2>(&mut rest) { Some(kind) => kind, None => return Err(Broken::Header) };
    let first = match field::u64_le(&mut rest) { Some(first) => first as i64, None => return Err(Broken::Header) };
    let last = match field::u64_le(&mut rest) { Some(last) => last as i64, None => return Err(Broken::Header) };
    let ts_len = match field::u32_le(&mut rest) { Some(length) => length, None => return Err(Broken::Header) };
    if columns == 0 { return Err(Broken::NoColumns); }
    if kind[1] > 1 { return Err(Broken::Flags); }
    if !bounds_hold(rows, first, last) { return Err(Broken::Bounds); }
    *input = rest;
    Ok(Header { rows, columns, tag: kind[0], retracted: kind[1] == 1, first, last, ts_len })
}

/// Writes `header` behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + written_header(*header, Seq::empty())))]
pub fn write_header(out: &mut Vec<u8>, header: &Header) {
    let kind = [header.tag, if header.retracted { 1u8 } else { 0u8 }];
    field::put_u64(out, MAGIC);
    field::put_u32(out, header.rows);
    field::put_u16(out, header.columns);
    field::put(out, &kind);
    field::put_u64(out, header.first as u64);
    field::put_u64(out, header.last as u64);
    field::put_u32(out, header.ts_len);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(kind@ =~= seq![header.tag, if header.retracted { 1u8 } else { 0u8 }]);
        assert(out@ =~= old(out)@ + written_header(*header, Seq::empty()));
    }
}

/// The sections of the block that `bytes` are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(sections) ==> block_in(bytes@) == Some(sections.block()),
    out is Err ==> block_in(bytes@) is None,
))]
pub fn read_block<'a>(bytes: &'a [u8]) -> Result<Sections<'a>, Broken> {
    let mut rest: &'a [u8] = bytes;
    let header = match read_header(&mut rest) {
        Ok(header) => header,
        Err(why) => return Err(why),
    };
    let timestamps = match field::take(&mut rest, header.ts_len as usize) {
        Some(timestamps) => timestamps,
        None => return Err(Broken::Timestamps),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = columns_in(rest@, header.columns as nat, header.rows); }
    let mut columns: Vec<ColumnFrame<'a>> = Vec::with_capacity(header.columns as usize);
    let mut left = header.columns;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(columns_of(columns@) =~= Seq::empty());
        if let Some((all, _)) = whole { assert(columns_of(columns@) + all =~= all); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= header.columns, columns@.len() == header.columns - left,
            whole is None ==> block_in(bytes@) is None,
            whole == match columns_in(rest@, left as nat, header.rows) {
                Some((more, tail)) => Some((columns_of(columns@) + more, tail)),
                None => None,
            },
        decreases left,
    ))]
    while left > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = columns_of(columns@); }
        let column = match read_column(&mut rest, header.rows) {
            Ok(column) => column,
            Err(why) => return Err(Broken::Column(why)),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost next = column.column(); }
        columns.push(column);
        left -= 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(columns_of(columns@) =~= before.push(next));
            if let Some((more, _)) = columns_in(rest@, left as nat, header.rows) {
                assert(before + (seq![next] + more) =~= before.push(next) + more);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(columns_of(columns@) + Seq::empty() =~= columns_of(columns@));
        assert(columns_of(columns@)[0] == columns@[0].column());
    }
    if columns[0].tag != header.tag { return Err(Broken::FirstColumn); }
    let retractions = if header.retracted {
        Some(rest)
    } else if rest.len() == 0 {
        None
    } else {
        return Err(Broken::Trailing);
    };
    Ok(Sections { header, timestamps, columns, retractions })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const HEADER: Header = Header { rows: 2, columns: 1, tag: 3, retracted: false, first: -5, last: 7, ts_len: 2 };

    /// A block of `header`, two bytes of timestamps and one column `a` of the type 3 with an empty payload.
    fn stored(header: &Header) -> Vec<u8> {
        let mut bytes = Vec::new();
        write_header(&mut bytes, header);
        bytes.extend_from_slice(&[8, 9, 1, 0, b'a', 3, 0, 0, 0, 0, 0]);
        bytes
    }

    fn refusal(header: &Header) -> Broken { read_block(&stored(header)).err().unwrap() }

    #[test]
    fn a_header_is_written_in_its_stored_form() {
        assert_eq!(MAGIC.to_le_bytes(), *b"RTDBTS03");
        let bytes = stored(&HEADER);
        let expected = [
            &b"RTDBTS03"[..], &2u32.to_le_bytes(), &1u16.to_le_bytes(), &[3, 0], &(-5i64).to_le_bytes(), &7i64.to_le_bytes(),
            &2u32.to_le_bytes(),
        ].concat();
        assert_eq!(&bytes[..36], expected);
        assert_eq!(read_header(&mut bytes.as_slice()), Ok(HEADER));
    }

    #[test]
    fn a_block_is_read_whole_or_not_at_all() {
        let mut bytes = stored(&HEADER);
        let block = read_block(&bytes).unwrap();
        assert_eq!((block.header, block.timestamps, block.columns.len(), block.retractions), (HEADER, &[8, 9][..], 1, None));
        for cut in 0..bytes.len() { assert!(read_block(&bytes[..cut]).is_err(), "{cut}"); }
        bytes.push(0);
        assert_eq!(read_block(&bytes).err(), Some(Broken::Trailing));
        let mut retracted = stored(&Header { retracted: true, ..HEADER });
        retracted.push(1);
        assert_eq!(read_block(&retracted).unwrap().retractions, Some(&[1][..]));
    }

    #[test]
    fn a_header_that_no_writer_stores_is_refused() {
        assert_eq!(refusal(&Header { columns: 0, ..HEADER }), Broken::NoColumns);
        assert_eq!(refusal(&Header { tag: 2, ..HEADER }), Broken::FirstColumn);
        assert_eq!(refusal(&Header { last: -6, ..HEADER }), Broken::Bounds);
        assert_eq!(refusal(&Header { rows: 0, ..HEADER }), Broken::Bounds);
        let mut unknown = stored(&HEADER);
        unknown[15] = 2;
        assert_eq!(read_block(&unknown).err(), Some(Broken::Flags));
    }
}
