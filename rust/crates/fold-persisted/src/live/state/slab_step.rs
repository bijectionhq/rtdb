//! Where the next column of a patched batch begins in the bytes that its columns share, and the offsets of its cells.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The zero bytes after `len` bytes up to the next place where a column of eight-byte words may begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out < 8,
    (len + out) % 8 == 0,
    out == 0 <==> len % 8 == 0,
    len % 8 != 0 ==> out + len % 8 == 8,
))]
pub(super) fn padding(len: usize) -> usize {
    let over = len % 8;
    if over == 0 { 0 } else { 8 - over }
}

/// The end of a cell of `len` bytes that begins at `start`, or `None` where an offset of a binary column cannot say it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start >= 0,
    ensures
        out matches Some(end) ==> end == start + len && end >= 0,
        out is None <==> start + len > i32::MAX,
))]
pub(super) fn cell_end(start: i32, len: usize) -> Option<i32> {
    if len > i32::MAX as usize { return None; }
    start.checked_add(len as i32)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_column_begins_at_a_word_and_a_cell_ends_within_its_offsets() {
        assert_eq!([0, 1, 7, 8, 9].map(padding), [0, 7, 1, 0, 7]);
        assert_eq!((cell_end(3, 4), cell_end(i32::MAX - 4, 4)), (Some(7), Some(i32::MAX)));
        assert_eq!(cell_end(i32::MAX, 0), Some(i32::MAX));
        assert_eq!(cell_end(i32::MAX - 4, 3).and_then(|offset| cell_end(offset, 2)), None);
        assert_eq!((cell_end(1, i32::MAX as usize), cell_end(0, i32::MAX as usize + 1), cell_end(0, usize::MAX)), (None, None, None));
    }
}
