//! Bounds of a canonical census continuation and the identity of a retained feed hold.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (limit <= maximum)))]
// lean-link: place_census = RTDB.Read.PlaceCensus.pageFits
pub(super) fn page_fits(limit: usize, maximum: usize) -> bool { limit <= maximum }

/// The cut is followed by the signed system time and a selection digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cut <= usize::MAX - 40,
    ensures out == cut + 40,
))]
pub(super) const fn header_width(cut: usize) -> usize { cut + 8 + 32 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header + maximum <= usize::MAX,
    ensures out == header + maximum,
))]
pub(super) const fn most_cursor_bytes(header: usize, maximum: usize) -> usize { header + maximum }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < length <= maximum)))]
// lean-link: place_census = RTDB.Read.PlaceCensus.namesPlace
pub(super) fn names_place(length: usize, maximum: usize) -> bool {
    length != 0 && length <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == header@ + after@,
))]
pub(super) fn cursor_bytes(header: Vec<u8>, after: &[u8]) -> Vec<u8> {
    let mut bytes = header;
    bytes.extend_from_slice(after);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == bytes as int))]
pub(super) fn name_length(bytes: usize) -> u64 { bytes as u64 }

/// A cursor pin cannot stand for a feed enrollment, even when both coordinates are present.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !cursor && at is Some && after is Some,
    out matches Some((opened, from)) ==> at == Some(opened) && after == Some(from),
))]
fn enrollment(cursor: bool, at: Option<u64>, after: Option<u64>) -> Option<(u64, u64)> {
    match (at, after) {
        (Some(opened), Some(from)) if !cursor => Some((opened, from)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor <= from)))]
// lean-link: place_census = RTDB.Read.PlaceCensus.kept
fn is_kept(from: u64, floor: u64) -> bool { from >= floor }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !cursor && at is Some && (after matches Some(start) && floor <= start),
    out matches Some((opened, from)) ==> at == Some(opened) && after == Some(from),
))]
pub(super) fn live_hold(cursor: bool, at: Option<u64>, after: Option<u64>, floor: u64) -> Option<(u64, u64)> {
    match enrollment(cursor, at, after) {
        Some(pair) if is_kept(pair.1, floor) => Some(pair),
        _ => None,
    }
}

/// A range probe observes existence, which is all the conflict judgment consumes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if found { 1u64 } else { 0u64 })))]
pub(super) fn new_places(found: bool) -> u64 { if found { 1 } else { 0 } }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_feed_hold_at_or_above_the_floor_survives() {
        assert_eq!(live_hold(false, Some(9), Some(4), 4), Some((9, 4)));
        assert_eq!(live_hold(false, Some(9), Some(4), 5), None);
        assert_eq!(live_hold(true, Some(9), Some(4), 4), None);
        assert_eq!(live_hold(false, None, Some(4), 4), None);
        assert_eq!(live_hold(false, Some(9), None, 4), None);
        assert_eq!(live_hold(false, Some(0), Some(0), 0), Some((0, 0)));
    }

    #[test]
    fn limits_include_the_last_place_but_exclude_an_empty_suffix() {
        assert!(page_fits(256, 256));
        assert!(!page_fits(257, 256));
        assert!(!names_place(0, 1024));
        assert!(names_place(1024, 1024));
        assert!(!names_place(1025, 1024));
        assert_eq!(most_cursor_bytes(header_width(24), 1024), 1088);
        assert_eq!(new_places(false), 0);
        assert_eq!(new_places(true), 1);
    }
}
