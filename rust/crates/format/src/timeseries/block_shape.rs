//! What a series block must be to have a stored form, and what its header says of it.
//!
//! [`fits`] is asked before a block exists, so the header of every block is one that its reader takes back.

#![allow(unexpected_cfgs)]

use super::block_frame::Header;
#[cfg(verus_keep_ghost)]
use super::block_frame::{a_stored_header_reads_back, header_in, proper_header, written_header};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The fewest bytes that are tried to be compressed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const LEAST_PACKED: usize = 64;

/// Why a block has no stored form.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unfit {
    NoColumns,
    Columns,
    Rows,
    Order,
    Name,
    SameName,
    Values,
    Timestamps,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn ascending(timestamps: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < timestamps.len() ==> #[trigger] timestamps[i] <= #[trigger] timestamps[j]
}

pub(super) open spec fn fitting(columns: usize, timestamps: Seq<i64>) -> bool {
    1 <= columns <= u16::MAX && timestamps.len() <= u32::MAX && ascending(timestamps)
}

/// The header of a block that fits reads back from the bytes that it is written as.
pub(super) proof fn its_header_reads_back(columns: usize, timestamps: Seq<i64>, header: Header, after: Seq<u8>)
    requires
        fitting(columns, timestamps), header.columns == columns, header.rows == timestamps.len(),
        header.first == if timestamps.len() == 0 { 0i64 } else { timestamps.first() },
        header.last == if timestamps.len() == 0 { 0i64 } else { timestamps.last() },
    ensures header_in(written_header(header, after)) == Some((header, after)),
{
    if timestamps.len() > 0 { assert(timestamps[0] <= timestamps[timestamps.len() - 1]); }
    assert(proper_header(header));
    a_stored_header_reads_back(header, after);
}

}

/// Whether no timestamp is before the one in front of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ascending(timestamps@)))]
fn ascends(timestamps: &[i64]) -> bool {
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at, timestamps@.len() > 0 ==> at <= timestamps@.len(),
            forall|i: int, j: int| 0 <= i <= j < at && j < timestamps@.len() ==>
                #[trigger] timestamps@[i] <= #[trigger] timestamps@[j],
        decreases timestamps@.len() - at,
    ))]
    while at < timestamps.len() {
        if timestamps[at] < timestamps[at - 1] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(timestamps@[at - 1] <= timestamps@[at as int])); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i <= j < at + 1 implies
                #[trigger] timestamps@[i] <= #[trigger] timestamps@[j] by {
                if j == at && i < at { assert(timestamps@[i] <= timestamps@[at - 1]); }
            }
        }
        at += 1;
    }
    true
}

/// Whether a block of so many columns over `timestamps` has a stored form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> fitting(columns, timestamps@),
    (out matches Err(Unfit::NoColumns)) <==> columns == 0,
    (out matches Err(Unfit::Columns)) <==> columns > u16::MAX,
    (out matches Err(Unfit::Rows)) <==> 1 <= columns <= u16::MAX && timestamps@.len() > u32::MAX,
    (out matches Err(Unfit::Order)) <==> 1 <= columns <= u16::MAX
        && timestamps@.len() <= u32::MAX && !ascending(timestamps@),
))]
pub(super) fn fits(columns: usize, timestamps: &[i64]) -> Result<(), Unfit> {
    if columns == 0 { return Err(Unfit::NoColumns); }
    if columns > u16::MAX as usize { return Err(Unfit::Columns); }
    if timestamps.len() > u32::MAX as usize { return Err(Unfit::Rows); }
    if !ascends(timestamps) { return Err(Unfit::Order); }
    Ok(())
}

/// Whether a column belongs in a block of `rows` rows: `name` is the length of its name, `taken` says that a column before
/// it has the name, `values` are the rows that it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> 1 <= name <= u16::MAX && !taken && values == rows,
    (out matches Err(Unfit::Name)) <==> name == 0 || name > u16::MAX,
    (out matches Err(Unfit::SameName)) <==> 1 <= name <= u16::MAX && taken,
    (out matches Err(Unfit::Values)) <==> 1 <= name <= u16::MAX && !taken && values != rows,
))]
pub(super) fn column_fits(rows: usize, name: usize, taken: bool, values: usize) -> Result<(), Unfit> {
    if name == 0 || name > u16::MAX as usize { return Err(Unfit::Name); }
    if taken { return Err(Unfit::SameName); }
    if values != rows { return Err(Unfit::Values); }
    Ok(())
}

/// The header of a block of so many columns over `timestamps`, the first of the type `tag`, whose timestamps are stored
/// in `ts_len` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> timestamps@.len() <= u32::MAX && columns <= u16::MAX && ts_len <= u32::MAX,
    (out matches Err(Unfit::Rows)) <==> timestamps@.len() > u32::MAX,
    (out matches Err(Unfit::Columns)) <==> timestamps@.len() <= u32::MAX && columns > u16::MAX,
    (out matches Err(Unfit::Timestamps)) <==> timestamps@.len() <= u32::MAX && columns <= u16::MAX && ts_len > u32::MAX,
    out matches Ok(header) ==> header.rows == timestamps@.len() && header.columns == columns && header.tag == tag
        && header.ts_len == ts_len
        && header.first == (if timestamps@.len() == 0 { 0i64 } else { timestamps@.first() })
        && header.last == (if timestamps@.len() == 0 { 0i64 } else { timestamps@.last() }),
))]
pub(super) fn header_of(columns: usize, timestamps: &[i64], tag: u8, ts_len: usize) -> Result<Header, Unfit> {
    let rows = timestamps.len();
    if rows > u32::MAX as usize { return Err(Unfit::Rows); }
    if columns > u16::MAX as usize { return Err(Unfit::Columns); }
    if ts_len > u32::MAX as usize { return Err(Unfit::Timestamps); }
    let (first, last) = if rows == 0 { (0i64, 0i64) } else { (timestamps[0], timestamps[rows - 1]) };
    Ok(Header { rows: rows as u32, columns: columns as u16, tag, first, last, ts_len: ts_len as u32 })
}

/// Whether a payload of `raw` bytes may be compressed: a reader opens at most `limit` bytes again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (64 <= raw <= limit)))]
pub(super) fn may_pack(raw: usize, limit: usize) -> bool { LEAST_PACKED <= raw && raw <= limit }

/// Whether `packed` bytes and the four that give the length before are fewer than `raw`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (packed + 4 < raw)))]
pub(super) fn packing_pays(packed: usize, raw: usize) -> bool { raw >= 4 && packed < raw - 4 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unfit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::NoColumns => "TimeSeriesBlock must contain at least one value column"@,
        Self::Columns => "TimeSeriesBlock column count exceeds u16"@,
        Self::Rows => "TimeSeriesBlock row count exceeds u32"@,
        Self::Order => "TimeSeriesBlock timestamps must be sorted non-decreasing"@,
        Self::Name => "TimeSeriesBlock column name must be 1..=65535 UTF-8 bytes"@,
        Self::SameName => "Duplicate column name in TimeSeriesBlock"@,
        Self::Values => "TimeSeriesBlock timestamp and value column lengths differ"@,
        Self::Timestamps => "Encoded timestamp buffer exceeds u32"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::NoColumns => "TimeSeriesBlock must contain at least one value column",
            Self::Columns => "TimeSeriesBlock column count exceeds u16",
            Self::Rows => "TimeSeriesBlock row count exceeds u32",
            Self::Order => "TimeSeriesBlock timestamps must be sorted non-decreasing",
            Self::Name => "TimeSeriesBlock column name must be 1..=65535 UTF-8 bytes",
            Self::SameName => "Duplicate column name in TimeSeriesBlock",
            Self::Values => "TimeSeriesBlock timestamp and value column lengths differ",
            Self::Timestamps => "Encoded timestamp buffer exceeds u32",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_block_without_a_stored_form_is_refused_for_its_first_fault() {
        assert_eq!(fits(0, &[2, 1]), Err(Unfit::NoColumns));
        assert_eq!(fits(1 << 16, &[2, 1]), Err(Unfit::Columns));
        assert_eq!(fits(1, &[1, 3, 2]), Err(Unfit::Order));
        for timestamps in [&[][..], &[4], &[1, 1, 2]] { assert_eq!(fits(1, timestamps), Ok(())); }
        assert_eq!(column_fits(2, 0, true, 1), Err(Unfit::Name));
        assert_eq!(column_fits(2, 1, true, 1), Err(Unfit::SameName));
        assert_eq!(column_fits(2, 1, false, 1), Err(Unfit::Values));
        assert_eq!(column_fits(2, 1, false, 2), Ok(()));
    }

    #[test]
    fn header_fields_keep_their_extremes_and_first_fault() {
        let last = u16::MAX as usize;
        assert_eq!(header_of(last, &[i64::MIN, i64::MAX], 255, u32::MAX as usize), Ok(Header {
            rows: 2, columns: u16::MAX, tag: 255, first: i64::MIN, last: i64::MAX, ts_len: u32::MAX,
        }));
        assert_eq!(header_of(last + 1, &[], 0, usize::MAX), Err(Unfit::Columns));
        #[cfg(target_pointer_width = "64")]
        assert_eq!(header_of(last, &[], 0, usize::MAX), Err(Unfit::Timestamps));
    }
}
