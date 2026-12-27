//! Filter operand shape, key visibility and refusal precedence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub enum Refusal { Null, HeldUnit, Key }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn prefix_fits(bytes: usize, limit: usize) -> bool {
    limit >= bytes
}

pub open spec fn visible(valid: bool, held: bool, shown: bool) -> bool {
    valid && (shown || !held)
}

pub open spec fn reason(null_test: bool, units: bool, held: bool) -> Refusal {
    if null_test { Refusal::Null } else if units && held { Refusal::HeldUnit } else { Refusal::Key }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> prefix_fits(bytes, limit),
))]
pub(crate) fn id_prefix(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> visible(valid, held, shown),
))]
pub(crate) fn unit_visible(valid: bool, held: bool, shown: bool) -> bool {
    valid && (!held || shown)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable != Some(false)),
))]
pub(crate) fn field_holds_null(nullable: Option<bool>) -> bool {
    match nullable { Some(flag) => flag, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid_to || expires),
))]
pub(crate) fn system_holds_null(valid_to: bool, expires: bool) -> bool {
    valid_to || expires
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reason(null_test, units, held),
))]
pub(crate) fn refusal(null_test: bool, units: bool, held: bool) -> Refusal {
    if null_test { Refusal::Null } else if held && units { Refusal::HeldUnit } else { Refusal::Key }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!present && !nullable),
))]
pub(crate) fn missing_required(present: bool, nullable: bool) -> bool {
    !present && !nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !canonical,
))]
pub(crate) fn geometry_fault(canonical: bool) -> bool {
    !canonical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !conjunction,
))]
pub(crate) fn null_is_decisive(conjunction: bool) -> bool {
    !conjunction
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= supplied,
        out as int == if supplied <= order { supplied as int } else { order + 1 },
))]
pub(crate) fn keyset_width(order: usize, supplied: usize) -> usize {
    if supplied <= order { supplied } else { order + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!kind_fault && !null),
))]
pub(crate) fn needs_shape(kind_fault: bool, null: bool) -> bool {
    !kind_fault && !null
}
