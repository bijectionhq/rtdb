//! Where a Parquet file keeps its footer, read from the file's last eight bytes.
//!
//! Those are the footer's length in four little-endian bytes, then `PAR1`. The length is not trusted yet: it becomes a
//! place only where the footer ends right before those eight bytes and starts after the magic that opens the file.
//! `verification/verus/parquet_tail` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::bytes::spec_u32_from_le_bytes;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const TAIL_BYTES: usize = 8;

/// Why the last bytes of a file name no footer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TailFault {
    Magic,
    /// The footer would start before the file does.
    Exceeds,
    /// The footer would cover the magic that opens the file.
    Overlaps,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn closes(tail: Seq<u8>) -> bool {
    tail[4] == 80u8 && tail[5] == 65u8 && tail[6] == 82u8 && tail[7] == 49u8
}

pub open spec fn declared(tail: Seq<u8>) -> int { spec_u32_from_le_bytes(tail.take(4)) as int }

}

/// The footer of a file of `length` bytes that ends in `tail`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> closes(tail@) && declared(tail@) + 12 <= length,
    out matches Ok(footer) ==> footer.end == length - 8 && footer.end - footer.start == declared(tail@)
        && footer.start >= 4,
))]
pub fn footer_place(length: u64, tail: [u8; TAIL_BYTES]) -> Result<Range<u64>, TailFault> {
    if tail[4] != 0x50 || tail[5] != 0x41 || tail[6] != 0x52 || tail[7] != 0x31 { return Err(TailFault::Magic); }
    let field = [tail[0], tail[1], tail[2], tail[3]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(field@ =~= tail@.take(4)); }
    let size = u32::from_le_bytes(field) as u64;
    if length < 8 + size { return Err(TailFault::Exceeds); }
    let end = length - 8;
    let start = end - size;
    if start < 4 { return Err(TailFault::Overlaps); }
    Ok(start..end)
}

#[cfg(test)]
mod tests {
    use super::{TailFault, footer_place};

    #[test]
    fn a_footer_lies_between_the_two_magics() {
        assert_eq!(footer_place(20, *b"\x08\0\0\0PAR1"), Ok(4..12));
        assert_eq!(footer_place(12, *b"\0\0\0\0PAR1"), Ok(4..4));
        assert_eq!(footer_place(20, *b"\x09\0\0\0PAR1"), Err(TailFault::Overlaps));
        assert_eq!(footer_place(20, *b"\x0d\0\0\0PAR1"), Err(TailFault::Exceeds));
        assert_eq!(footer_place(u64::MAX, *b"\xff\xff\xff\xffPAR1"), Ok(u64::MAX - 8 - u64::from(u32::MAX)..u64::MAX - 8));
        assert_eq!(footer_place(20, *b"\x08\0\0\0PARE"), Err(TailFault::Magic));
    }
}
