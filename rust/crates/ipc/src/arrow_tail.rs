//! Where an Arrow file keeps its footer, read from the file's last ten bytes.
//!
//! Those are the footer's length in four little-endian bytes, then `ARROW1`. The length is not trusted yet: it becomes a
//! place only where it is no negative number and the footer ends right before those ten bytes inside the file.
//! `verification/verus/arrow_tail` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::bytes::spec_u32_from_le_bytes;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const TAIL_BYTES: usize = 10;

/// Why the last bytes of a file name no footer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TailFault {
    /// The file is shorter than its last ten bytes.
    Short,
    Magic,
    /// The length is negative.
    Length,
    /// The footer would start before the file does.
    Exceeds,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn closes(tail: Seq<u8>) -> bool {
    tail[4] == 65u8 && tail[5] == 82u8 && tail[6] == 82u8 && tail[7] == 79u8 && tail[8] == 87u8 && tail[9] == 49u8
}

pub open spec fn declared(tail: Seq<u8>) -> int { spec_u32_from_le_bytes(tail.take(4)) as int }

/// The place of the footer in a file of `length` bytes that ends in `tail`.
pub open spec fn place(length: int, tail: Seq<u8>) -> Option<(int, int)> {
    if closes(tail) && declared(tail) < 0x8000_0000 && declared(tail) + 10 <= length {
        Some((length - 10 - declared(tail), length - 10))
    } else {
        None
    }
}

}

/// Where the last `tail` bytes of a file begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(at) => at + tail == length,
    None => length < tail,
}))]
pub fn tail_start(length: u64, tail: u64) -> Option<u64> {
    if length < tail { None } else { Some(length - tail) }
}

/// The footer of a file of `length` bytes that ends in `tail`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> place(length as int, tail@) is Some,
    !(out matches Err(TailFault::Short)),
    out matches Ok(footer) ==> place(length as int, tail@) == Some((footer.start as int, footer.end as int)),
))]
pub fn footer_place(length: u64, tail: [u8; TAIL_BYTES]) -> Result<Range<u64>, TailFault> {
    if tail[4] != 0x41 || tail[5] != 0x52 || tail[6] != 0x52 || tail[7] != 0x4f || tail[8] != 0x57 || tail[9] != 0x31 {
        return Err(TailFault::Magic);
    }
    let field = [tail[0], tail[1], tail[2], tail[3]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(field@ =~= tail@.take(4)); }
    let size = u32::from_le_bytes(field);
    if size >= 0x8000_0000 { return Err(TailFault::Length); }
    if length < 10 + size as u64 { return Err(TailFault::Exceeds); }
    let end = length - 10;
    Ok(end - size as u64..end)
}

/// The footer of the whole file `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> bytes@.len() >= 10 && place(bytes@.len() as int, bytes@.skip(bytes@.len() - 10)) is Some,
    (out matches Err(TailFault::Short)) <==> bytes@.len() < 10,
    out matches Ok(footer) ==> footer.start <= footer.end && footer.end + 10 == bytes@.len()
        && place(bytes@.len() as int, bytes@.skip(bytes@.len() - 10)) == Some((footer.start as int, footer.end as int)),
))]
pub fn footer_in(bytes: &[u8]) -> Result<Range<usize>, TailFault> {
    if bytes.len() < TAIL_BYTES { return Err(TailFault::Short); }
    let end = bytes.len() - TAIL_BYTES;
    let mut tail = [0u8; TAIL_BYTES];
    tail.copy_from_slice(&bytes[end..bytes.len()]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(tail@ =~= bytes@.skip(bytes@.len() - 10)); }
    match footer_place(bytes.len() as u64, tail) {
        Ok(footer) => Ok(footer.start as usize..end),
        Err(fault) => Err(fault),
    }
}

#[cfg(test)]
mod tests {
    use super::{TailFault, footer_in, footer_place};

    #[test]
    fn a_complete_but_invalid_tail_is_never_short() {
        for (tail, expected) in [
            (b"\0\0\0\0ARROW2", TailFault::Magic),
            (b"\0\0\0\x80ARROW1", TailFault::Length),
            (b"\x01\0\0\0ARROW1", TailFault::Exceeds),
        ] {
            let result = footer_in(tail);
            let fault = *result.as_ref().unwrap_err();
            assert_eq!(fault, expected);
            assert_eq!(footer_in(&tail[..9]), Err(TailFault::Short));
        }
    }

    #[test]
    fn a_footer_ends_before_the_tail_and_starts_inside_the_file() {
        assert_eq!(footer_place(30, *b"\x14\0\0\0ARROW1"), Ok(0..20));
        assert_eq!(footer_place(10, *b"\0\0\0\0ARROW1"), Ok(0..0));
        assert_eq!(footer_place(30, *b"\x15\0\0\0ARROW1"), Err(TailFault::Exceeds));
        assert_eq!(footer_place(u64::MAX, *b"\0\0\0\x80ARROW1"), Err(TailFault::Length));
        assert_eq!(footer_place(30, *b"\x14\0\0\0ARROW2"), Err(TailFault::Magic));
        assert_eq!(footer_in(b"abc\x02\0\0\0ARROW1"), Ok(1..3));
        assert_eq!(footer_in(b"\0\0\0ARROW1"), Err(TailFault::Short));
    }
}
