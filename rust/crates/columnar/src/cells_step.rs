//! Physical and logical admission for timestamp and period cells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn compatible(declared: Option<bool>) -> bool { declared != Some(false) }

pub open spec fn timestamp(zoned: bool, logical: Option<bool>) -> bool {
    zoned && compatible(logical)
}

pub open spec fn period(width: i32, extension: bool, logical: Option<bool>) -> bool {
    width == 2 && extension && compatible(logical)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (micros && zoned),
))]
pub(crate) fn zoned_micros(micros: bool, zoned: bool) -> bool {
    micros && zoned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && bare),
))]
pub(crate) fn timestamp_field(same_type: bool, bare: bool) -> bool {
    same_type && bare
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && row < length),
))]
pub(crate) fn period_row(same_type: bool, row: usize, length: usize) -> bool {
    same_type && row < length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> compatible(matches_type),
))]
pub(crate) fn logical_allows(matches_type: Option<bool>) -> bool {
    match matches_type {
        None => true,
        Some(agrees) => agrees,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_type && nullable && compatible(logical)),
))]
pub(crate) fn null_cell(null_type: bool, nullable: bool, logical: Option<bool>) -> bool {
    null_type && nullable && logical_allows(logical)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> timestamp(zoned, logical),
))]
pub(crate) fn timestamp_cell(zoned: bool, logical: Option<bool>) -> bool {
    zoned && logical_allows(logical)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> period(width, extension, logical),
))]
pub(crate) fn period_field(width: i32, extension: bool, logical: Option<bool>) -> bool {
    width == 2 && extension && logical_allows(logical)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bare && zoned),
))]
pub(crate) fn endpoint_field(bare: bool, zoned: bool) -> bool {
    bare && zoned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> end > 0,
        out matches Some(last) ==> last + 1 == end,
))]
pub(crate) fn last_endpoint(end: usize) -> Option<usize> {
    end.checked_sub(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (period && endpoints),
))]
pub(crate) fn period_layout(period: bool, endpoints: bool) -> bool {
    period && endpoints
}
