//! Admission, presence and logical read-plan decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bottom(null_type: bool, nullable: bool) -> bool {
    null_type && !nullable
}

pub open spec fn visible(null_type: bool, valid: bool) -> bool {
    !null_type && valid
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!planned && !checked && !special),
))]
pub(crate) fn parent_validity(planned: bool, checked: bool, special: bool) -> bool {
    !planned && !checked && !special
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row < length && same_type),
))]
pub(crate) fn cell_admitted(row: usize, length: usize, same_type: bool) -> bool {
    row < length && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && !same_metadata),
))]
pub(crate) fn stored_alias(same_type: bool, same_metadata: bool) -> bool {
    same_type && !same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bottom(null_type, nullable),
))]
pub(crate) fn bottom_storage(null_type: bool, nullable: bool) -> bool {
    null_type && !nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> visible(null_type, valid),
))]
pub(crate) fn cell_present(null_type: bool, valid: bool) -> bool {
    !null_type && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (key && value),
))]
pub(crate) fn map_entry(key: bool, value: bool) -> bool {
    key && value
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordinary && infallible),
))]
pub(crate) fn plain_sequence(ordinary: bool, infallible: bool) -> bool {
    ordinary && infallible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width == 32 || width == 64 || width == 128 || width == 256),
))]
pub(crate) fn decimal_width(width: u16) -> bool {
    width == 32 || width == 64 || width == 128 || width == 256
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (timestamps && timestamp) && out.1 == (entries && entry),
))]
pub(crate) fn sequence_progress(timestamps: bool, entries: bool, timestamp: bool, entry: bool) -> (bool, bool) {
    (timestamps && timestamp, entries && entry)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(n) => n as int == size * 8, None => size * 8 > usize::MAX },
))]
pub(crate) fn plan_bytes(size: usize) -> Option<usize> {
    size.checked_mul(8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if masked || logical_null {
        Some(if null_type { nullable } else { masked })
    } else { None },
))]
pub(crate) fn absent_layout(null_type: bool, nullable: bool, masked: bool, logical_null: bool) -> Option<bool> {
    if null_type && (masked || logical_null) {
        Some(nullable)
    } else if masked {
        Some(true)
    } else if logical_null {
        Some(false)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordinary && numeric && same_type),
))]
pub(crate) fn numeric_sequence(ordinary: bool, numeric: bool, same_type: bool) -> bool {
    ordinary && numeric && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bottom && funded),
))]
pub(crate) fn reject_stored_null(bottom: bool, funded: bool) -> bool {
    bottom && funded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null && !undefined),
))]
pub(crate) fn decoded_present(null: bool, undefined: bool) -> bool {
    !null && !undefined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && !same),
))]
pub(crate) fn named_type_differs(named: bool, same: bool) -> bool {
    named && !same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (extension || bottom),
))]
pub(crate) fn requires_read(extension: bool, bottom: bool) -> bool {
    extension || bottom
}

#[test]
fn numeric_sequences_need_the_same_physical_element() {
    assert!(numeric_sequence(true, true, true));
    assert!(!numeric_sequence(true, true, false));
    assert!(!numeric_sequence(false, true, true));
}

#[test]
fn missing_and_undefined_values_are_not_present() {
    assert!(decoded_present(false, false));
    assert!(!decoded_present(true, false));
    assert!(!decoded_present(false, true));
}
