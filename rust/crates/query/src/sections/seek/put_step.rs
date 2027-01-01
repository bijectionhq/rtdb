//! What a put writes beside its row and its change: the places that its entries show, and whether it posts anything.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The place that the `places` entry of a row at `place` carries: the place itself in a placed table, and none elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    placed ==> out@ == place@,
    !placed ==> out@.len() == 0,
))]
pub(crate) fn listed_place(placed: bool, place: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    if placed {
        out.extend_from_slice(place);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if placed { assert(out@ =~= place@); } }
    out
}

/// The place that the `units` and `expires` entries of a row at `place` carry. An `expires` entry leads with its place, so
/// a row that expires shows its place even in a table without placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    placed || expires ==> out@ == place@,
    !placed && !expires ==> out@.len() == 0,
))]
pub(crate) fn posted_place(placed: bool, expires: bool, place: &[u8]) -> &[u8] {
    if placed || expires { place } else { &[] }
}

/// Whether a put of a row with `units` units posts an entry to the `units` or the `expires` index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (units > 0 || expires)))]
pub(crate) fn posts_entries(units: usize, expires: bool) -> bool {
    units > 0 || expires
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_placed_table_lists_the_place() {
        assert_eq!(listed_place(true, b"a\0b"), b"a\0b");
        assert!(listed_place(false, b"a\0b").is_empty());
    }

    #[test]
    fn a_placed_table_or_an_expiry_posts_the_place() {
        assert_eq!(posted_place(true, false, b"a\0b"), b"a\0b");
        assert_eq!(posted_place(false, true, b"a\0b"), b"a\0b");
        assert!(posted_place(false, false, b"a\0b").is_empty());
    }

    #[test]
    fn a_unit_or_an_expiry_posts_entries() {
        assert!(posts_entries(1, false) && posts_entries(0, true) && posts_entries(2, true));
        assert!(!posts_entries(0, false));
    }
}
