//! RTDB: what the counts that an Arrow message states may be.
//!
//! A message states its rows, its nulls and its further view buffers as signed numbers, and none of them is trusted yet. A
//! count that nothing can have is refused here, before it is used as a size. `verification/verus/decoder_counts` mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of a batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= stated <= usize::MAX,
    out matches Some(rows) ==> rows == stated,
))]
pub(super) fn rows(stated: i64) -> Option<usize> {
    match usize::try_from(stated) {
        Ok(rows) => Some(rows),
        Err(_) => None,
    }
}

/// Whether a column can have `nulls` nulls among `length` rows. A negative number of nulls says that the writer did not count
/// them, and a decoder that went on would show their cells as values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 <= nulls <= length && length <= usize::MAX)))]
pub(super) fn node(length: i64, nulls: i64) -> bool {
    rows(length).is_some() && 0 <= nulls && nulls <= length
}

/// The buffers of a column of views that states `further` ones: these, its validity and its views.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= further && further + 2 <= usize::MAX,
    out matches Some(buffers) ==> buffers == further + 2,
))]
pub(super) fn view_buffers(further: i64) -> Option<usize> {
    match rows(further) {
        Some(further) => further.checked_add(2),
        None => None,
    }
}

/// Whether the columns of the schema took everything that the message states. What is left over belongs to a column that the
/// reader does not know of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nodes == 0 && buffers == 0 && views == 0)))]
pub(super) fn all_read(nodes: usize, buffers: usize, views: usize) -> bool {
    nodes == 0 && buffers == 0 && views == 0
}

/// The bytes of a body that its buffers take after one of `stated` bytes, where the ones before it took `taken`. `None` where
/// the buffers would take more than the body has: two of them would share bytes, and each reader of one would hold its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= stated && already + stated <= body,
    out matches Some(all) ==> all == already + stated,
))]
pub(super) fn taken(already: usize, stated: i64, body: usize) -> Option<usize> {
    match rows(stated) {
        Some(stated) => if already <= body && stated <= body - already { Some(already + stated) } else { None },
        None => None,
    }
}

/// The bytes to make room for next, where `held` of the `stated` ones have been read. The length is the word of whoever sent
/// the message: no more than as much again is allocated before the bytes arrive, so a header alone takes no memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held < stated,
    ensures 0 < out, held + out <= stated, out <= held || out <= 65_536,
))]
pub(super) fn next_room(held: usize, stated: usize) -> usize {
    let room = if held < 65_536 { 65_536 } else { held };
    if stated - held < room { stated - held } else { room }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_count_that_nothing_can_have_is_refused() {
        assert_eq!((rows(0), rows(7), rows(-1)), (Some(0), Some(7), None));
        assert!(node(3, 0) && node(3, 3) && node(0, 0));
        assert!(!node(3, 4) && !node(3, -1) && !node(-1, 0) && !node(-1, -1));
        assert_eq!((view_buffers(0), view_buffers(1), view_buffers(-2)), (Some(2), Some(3), None));
        assert_eq!((next_room(0, 9), next_room(0, usize::MAX), next_room(1 << 20, usize::MAX)), (9, 65_536, 1 << 20));
        assert_eq!([taken(3, 5, 8), taken(3, 6, 8), taken(0, -1, 8), taken(9, 0, 8), taken(1, i64::MAX, 8)], [Some(8), None, None, None, None]);
        assert!(all_read(0, 0, 0) && !all_read(1, 0, 0) && !all_read(0, 1, 0) && !all_read(0, 0, 1));
    }
}
