//! How long the prefix of a run index is, and where each block behind it ends.
//!
//! The writer pads the prefix, and a reader takes only a prefix of that form, so every prefix that a writer makes is read.
//! `verification/verus/page_leaves` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of the header, which every prefix begins with.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const HEADER: u32 = 20;

/// The blocks after the prefix begin at a multiple of this.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ALIGNMENT: u32 = 8;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn formed(prefix: int) -> bool { prefix >= 20 && prefix % 8 == 0 }

}

/// Whether a stored prefix can have this length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == formed(prefix as int)))]
pub fn is_formed(prefix: u32) -> bool { prefix >= HEADER && prefix % ALIGNMENT == 0 }

/// Whether a file of `length` bytes can begin with this prefix. The statistics follow it, so some bytes are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (formed(prefix as int) && prefix < length)))]
pub fn fits(prefix: u32, length: u64) -> bool { is_formed(prefix) && (prefix as u64) < length }

/// The length to pad `length` bytes to. `None` where the header has no room for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(padded) => length <= padded < length + 8 && padded % 8 == 0,
        None => length + 7 > u32::MAX,
    },
))]
pub fn padded(length: usize) -> Option<u32> {
    if length > (u32::MAX - 7) as usize { return None; }
    let length = length as u32;
    let over = length % ALIGNMENT;
    Some(if over == 0 { length } else { length + (ALIGNMENT - over) })
}

/// Where the block of a leaf with `rows` rows ends, if it begins at `start`: each row has an id of sixteen bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => end == start + 16 * rows,
        None => start + 16 * rows > u64::MAX,
    },
))]
pub fn block_end(start: u64, rows: u32) -> Option<u64> {
    let bytes = rows as u64 * 16;
    if start > u64::MAX - bytes { return None; }
    Some(start + bytes)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reader_takes_every_prefix_that_a_writer_pads() {
        assert_eq!([20, 24, 25].map(padded), [Some(24), Some(24), Some(32)]);
        assert_eq!(padded(u32::MAX as usize - 7), Some(u32::MAX - 7));
        assert_eq!(padded(u32::MAX as usize - 6), None);
        assert!((20..200).all(|length| padded(length).is_some_and(|prefix| fits(prefix, u64::from(prefix) + 1))));
        assert!(![0, 16, 20, 28].into_iter().any(is_formed));
        assert!(!fits(24, 24), "no statistics follow");
    }

    #[test]
    fn a_block_past_the_last_offset_has_no_end() {
        assert_eq!(block_end(24, 3), Some(72));
        assert_eq!(block_end(u64::MAX - 16, 1), Some(u64::MAX));
        assert_eq!(block_end(u64::MAX - 15, 1), None);
    }
}
