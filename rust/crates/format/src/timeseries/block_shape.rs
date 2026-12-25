//! What a series block must be to have a stored form, and what its header says of it.
//!
//! [`fits`] is asked before a block exists, so the header of every block is one that its reader takes back.

#![allow(unexpected_cfgs)]

use super::block_frame::Header;
#[cfg(verus_keep_ghost)]
use super::block_frame::{a_stored_header_reads_back, header_in, proper_header, written_header};
use crate::packed_bits::PackedBits;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The fewest bytes that are tried to be compressed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const LEAST_PACKED: usize = 64;

/// Why a block has no stored form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unfit {
    NoColumns,
    Columns,
    Rows,
    Order,
    Name,
    SameName,
    Values,
    Validity,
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

/// Whether the row `at` has a value under this mask.
pub(super) open spec fn has_value(validity: Option<PackedBits>, at: int) -> bool {
    match validity { None => true, Some(valid) => 0 <= at < valid.size() && valid.bits()[at] }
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok <==> fitting(columns, timestamps@)))]
pub(super) fn fits(columns: usize, timestamps: &[i64]) -> Result<(), Unfit> {
    if columns == 0 { return Err(Unfit::NoColumns); }
    if columns > u16::MAX as usize { return Err(Unfit::Columns); }
    if timestamps.len() > u32::MAX as usize { return Err(Unfit::Rows); }
    if !ascends(timestamps) { return Err(Unfit::Order); }
    Ok(())
}

/// Whether a column belongs in a block of `rows` rows: `name` is the length of its name, `taken` says that a column before
/// it has the name, `values` and `validity` are the rows that it has and that its mask speaks of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> 1 <= name <= u16::MAX && !taken && values == rows && (validity matches Some(masked) ==> masked == rows),
))]
pub(super) fn column_fits(rows: usize, name: usize, taken: bool, values: usize, validity: Option<usize>) -> Result<(), Unfit> {
    if name == 0 || name > u16::MAX as usize { return Err(Unfit::Name); }
    if taken { return Err(Unfit::SameName); }
    if values != rows { return Err(Unfit::Values); }
    match validity {
        Some(masked) => if masked == rows { Ok(()) } else { Err(Unfit::Validity) },
        None => Ok(()),
    }
}

/// The mask that a column keeps. One that hides no row is dropped, and no row answers otherwise for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires validity matches Some(valid) ==> valid.well(),
    ensures
        validity is None ==> out is None,
        validity matches Some(valid) ==>
            forall|at: int| 0 <= at < valid.size() ==> #[trigger] has_value(out, at) == has_value(validity, at),
        out matches Some(kept) ==> validity == Some(kept)
            && !(forall|at: int| 0 <= at < kept.size() ==> #[trigger] kept.bits()[at]),
))]
pub(super) fn kept_mask(validity: Option<PackedBits>) -> Option<PackedBits> {
    match validity {
        Some(valid) => if valid.all() { None } else { Some(valid) },
        None => None,
    }
}

/// Whether the row `at` of `rows` has a value.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match *validity { Some(valid) => valid.well(), None => true },
    ensures out == (at < rows && has_value(*validity, at as int)),
))]
pub(super) fn is_valid(validity: &Option<PackedBits>, rows: usize, at: usize) -> bool {
    if at >= rows { return false; }
    match validity {
        None => true,
        Some(valid) => valid.holds(at),
    }
}

/// The header of a block of so many columns over `timestamps`, the first of the type `tag`, whose timestamps are stored
/// in `ts_len` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> timestamps@.len() <= u32::MAX && columns <= u16::MAX && ts_len <= u32::MAX,
    out matches Ok(header) ==> header.rows == timestamps@.len() && header.columns == columns && header.tag == tag
        && header.retracted == retracted && header.ts_len == ts_len
        && header.first == (if timestamps@.len() == 0 { 0i64 } else { timestamps@.first() })
        && header.last == (if timestamps@.len() == 0 { 0i64 } else { timestamps@.last() }),
))]
pub(super) fn header_of(
    columns: usize, timestamps: &[i64], tag: u8, retracted: bool, ts_len: usize,
) -> Result<Header, Unfit> {
    let rows = timestamps.len();
    if rows > u32::MAX as usize { return Err(Unfit::Rows); }
    if columns > u16::MAX as usize { return Err(Unfit::Columns); }
    if ts_len > u32::MAX as usize { return Err(Unfit::Timestamps); }
    let (first, last) = if rows == 0 { (0i64, 0i64) } else { (timestamps[0], timestamps[rows - 1]) };
    Ok(Header { rows: rows as u32, columns: columns as u16, tag, retracted, first, last, ts_len: ts_len as u32 })
}

/// Whether a payload of `raw` bytes may be compressed: a reader opens at most `limit` bytes again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (64 <= raw <= limit)))]
pub(super) fn may_pack(raw: usize, limit: usize) -> bool { LEAST_PACKED <= raw && raw <= limit }

/// Whether `packed` bytes and the four that give the length before are fewer than `raw`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (packed + 4 < raw)))]
pub(super) fn packing_pays(packed: usize, raw: usize) -> bool { raw >= 4 && packed < raw - 4 }

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl Unfit {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::NoColumns => "TimeSeriesBlock must contain at least one value column",
            Self::Columns => "TimeSeriesBlock column count exceeds u16",
            Self::Rows => "TimeSeriesBlock row count exceeds u32",
            Self::Order => "TimeSeriesBlock timestamps must be sorted non-decreasing",
            Self::Name => "TimeSeriesBlock column name must be 1..=65535 UTF-8 bytes",
            Self::SameName => "Duplicate column name in TimeSeriesBlock",
            Self::Values => "TimeSeriesBlock timestamp and value column lengths differ",
            Self::Validity => "TimeSeriesBlock validity bitmap length differs from its rows",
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
        assert_eq!(column_fits(2, 0, true, 1, None), Err(Unfit::Name));
        assert_eq!(column_fits(2, 1, true, 1, None), Err(Unfit::SameName));
        assert_eq!(column_fits(2, 1, false, 1, None), Err(Unfit::Values));
        assert_eq!(column_fits(2, 1, false, 2, Some(3)), Err(Unfit::Validity));
        assert_eq!(column_fits(2, 1, false, 2, Some(2)), Ok(()));
    }
}
