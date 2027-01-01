//! Arrow layout admission, list nullability and single-array compaction.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn compatible(declared: bool, actual: bool) -> bool { actual ==> declared }

pub open spec fn captured(direct: bool, numeric: bool, nested: bool) -> bool {
    direct || numeric || nested
}

pub open spec fn nested_child(metadata: usize, lendable: bool) -> bool {
    lendable && metadata == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> compatible(declared, actual),
))]
pub(crate) fn list_nullability(declared: bool, actual: bool) -> bool {
    declared || !actual
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scalar || dense_legs == Some(true)),
))]
pub(crate) fn flat_layout(scalar: bool, dense_legs: Option<bool>) -> bool {
    scalar || matches!(dense_legs, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (classification == Some(true)),
))]
pub(crate) fn known_layout(classification: Option<bool>) -> bool {
    matches!(classification, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == 0 && out.1 == row,
))]
pub(crate) fn compact_pick(row: usize) -> (usize, usize) {
    (0, row)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (signed || floating),
))]
pub(crate) fn numeric_scalar(signed: bool, floating: bool) -> bool {
    signed || floating
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires numeric == (canonical is Some),
    ensures out <==> (numeric && canonical == Some(true)),
))]
pub(crate) fn readable_leg(numeric: bool, canonical: Option<bool>) -> bool {
    numeric && matches!(canonical, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nested_child(metadata, lendable),
))]
pub(crate) fn nested_list(metadata: usize, lendable: bool) -> bool {
    metadata == 0 && lendable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> captured(direct, numeric, nested),
))]
pub(crate) fn capture_child(direct: bool, numeric: bool, nested: bool) -> bool {
    direct || nested || numeric
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!direct && !numeric),
))]
pub(crate) fn inspect_nested(direct: bool, numeric: bool) -> bool {
    !direct && !numeric
}

/// Null slots have validated offsets but contribute no copied payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(n) => n as int == if null { prior as int } else { prior + payload },
        None => !null && prior + payload > usize::MAX,
    },
))]
pub(crate) fn compact_bytes_after(prior: usize, null: bool, payload: usize) -> Option<usize> {
    if null { Some(prior) } else { prior.checked_add(payload) }
}

#[test]
fn compact_payload_overflows_only_for_visible_bytes() {
    assert_eq!(compact_bytes_after(usize::MAX, true, 1), Some(usize::MAX));
    assert_eq!(compact_bytes_after(usize::MAX, false, 1), None);
    assert_eq!(compact_bytes_after(7, false, 3), Some(10));
}
