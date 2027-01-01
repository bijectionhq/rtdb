//! Admission, replay validation and cursor continuation for instant series.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: series_walk
pub open spec fn depends_on(first: i64, last: i64, masked: bool) -> bool {
    first != last || !masked
}

// lean-link: series_walk
pub open spec fn relevant_span(span: bool, agrees: bool) -> bool {
    !(span && agrees)
}
}

/// An explicit prefix owns the answer even when no id matches it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (place && !has_prefix),
))]
// lean-link: series_walk = RTDB.Read.SeriesInstant.consultIds
pub(crate) fn asks_ids(place: bool, has_prefix: bool) -> bool {
    place && !has_prefix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (place && match prefix_match { Some(hit) => hit, None => listed }),
))]
// lean-link: series_walk = RTDB.Read.SeriesInstant.addressMatches
pub(crate) fn selected_id(place: bool, prefix_match: Option<bool>, listed: bool) -> bool {
    place && match prefix_match { Some(matches) => matches, None => listed }
}

#[allow(dead_code)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if by_place { place } else { sample },
))]
pub(crate) fn label<'a>(by_place: bool, place: &'a [u8], sample: &'a [u8]) -> &'a [u8] {
    if by_place { place } else { sample }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erased == Some(true)),
))]
pub(crate) fn withheld_units(erased: Option<bool>) -> bool {
    matches!(erased, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!before_present && boundaries_hold),
))]
pub(crate) fn holds(before_present: bool, boundaries_hold: bool) -> bool {
    !before_present && boundaries_hold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_table && selected),
))]
// lean-link: series_walk = RTDB.Read.SeriesInstant.sameAddress
pub(crate) fn edit_address(same_table: bool, selected: bool) -> bool {
    same_table && selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == relevant_span(span, agrees),
))]
// lean-link: series_walk = RTDB.Read.SeriesInstant.checkExtent
pub(crate) fn check_extent(span: bool, agrees: bool) -> bool {
    !span || !agrees
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first == last,
))]
pub(crate) fn probe_mask(first: i64, last: i64) -> bool {
    first == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (relevant && depends_on(first, last, masked)),
))]
// lean-link: series_walk = RTDB.Read.SeriesInstant.editDisturbs
pub(crate) fn disturbs(relevant: bool, first: i64, last: i64, masked: bool) -> bool {
    relevant && (first != last || !masked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (binding != Some(false)),
))]
pub(crate) fn cursor_matches(binding: Option<bool>) -> bool {
    match binding { None => true, Some(equal) => equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if more { last } else { None },
))]
pub(crate) fn resume_row<T>(last: Option<T>, more: bool) -> Option<T> {
    if more { last } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if address && relevant_span(span, agrees) { extent } else { None },
))]
pub(crate) fn affected_extent(address: bool, span: bool, agrees: bool, extent: Option<(i64, i64)>) -> Option<(i64, i64)> {
    if address && check_extent(span, agrees) { extent } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (relevant && first == last),
))]
pub(crate) fn needs_mask(relevant: bool, first: i64, last: i64) -> bool {
    relevant && probe_mask(first, last)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_supersedes_the_id_set_and_one_mask_only_covers_a_point() {
        assert!(asks_ids(true, false));
        assert!(!asks_ids(true, true));
        assert!(!asks_ids(false, false));
        assert!(!selected_id(false, Some(true), true));
        assert!(!selected_id(true, Some(false), true));
        assert!(selected_id(true, Some(true), false));
        assert!(selected_id(true, None, true));
        assert!(!edit_address(false, true));
        assert!(!check_extent(true, true));
        assert!(check_extent(true, false));
        assert!(!disturbs(true, 7, 7, true));
        assert!(disturbs(true, 7, 8, true));
        assert!(!disturbs(false, 7, 8, false));
    }
}
