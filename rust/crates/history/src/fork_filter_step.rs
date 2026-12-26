//! Half-open id ranges, row selection and all-or-nothing summary admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn permitted(test: Option<bool>) -> bool {
    test != Some(false)
}

pub open spec fn selected(place: bool, test: Option<bool>) -> bool {
    place && permitted(test)
}

pub open spec fn summary(any: bool, whole: bool) -> Option<bool> {
    if any { if whole { Some(true) } else { None } } else { Some(false) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !below,
))]
pub(crate) fn at_or_above_start(below: bool) -> bool {
    !below
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == permitted(comparison),
))]
pub(crate) fn below_end(comparison: Option<bool>) -> bool {
    match comparison { Some(less) => less, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (from_start && before_end),
))]
pub(crate) fn in_range(from_start: bool, before_end: bool) -> bool {
    from_start && before_end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && !separated),
))]
pub(crate) fn conflicts(same_table: bool, separated: bool) -> bool {
    same_table && !separated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && place),
))]
pub(crate) fn selects_place(table: bool, place: bool) -> bool {
    table && place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == permitted(test),
))]
pub(crate) fn admits_id(test: Option<bool>) -> bool {
    match test { Some(holds) => holds, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(place, test),
))]
pub(crate) fn selects_row(place: bool, test: Option<bool>) -> bool {
    place && admits_id(test)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == summary(any, whole),
))]
pub(crate) fn summary_answer(any: bool, whole: bool) -> Option<bool> {
    if !any { Some(false) } else if whole { Some(true) } else { None }
}
