//! Admission, replay validation and cursor continuation for instant series.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn depends_on(first: i64, last: i64, masked: bool) -> bool {
    first != last || !masked
}

pub open spec fn relevant_span(span: bool, agrees: bool) -> bool {
    !(span && agrees)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (place && match prefix_match { Some(hit) => hit, None => listed }),
))]
pub(crate) fn selected_id(place: bool, prefix_match: Option<bool>, listed: bool) -> bool {
    place && match prefix_match { Some(matches) => matches, None => listed }
}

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
    ensures out <==> (same_table && selected),
))]
pub(crate) fn edit_address(same_table: bool, selected: bool) -> bool {
    same_table && selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == relevant_span(span, agrees),
))]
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
