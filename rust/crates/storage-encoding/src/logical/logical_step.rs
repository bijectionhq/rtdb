//! Pure logical leg and layout decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum RunEndWidth { I16, I32, I64 }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn can_encode(bottom: bool, null: bool) -> bool {
    !(bottom || null)
}

pub(crate) open spec fn multiple(values: usize) -> bool {
    values > 1
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (prior as int + 256 + capacity as int + header as int > usize::MAX as int),
        out matches Some(n) ==> n as int == prior as int + 256 + capacity as int + header as int,
))]
pub(crate) fn field_bytes(prior: usize, capacity: usize, header: usize) -> Option<usize> {
    let base = match prior.checked_add(256) {
        Some(n) => n,
        None => return None,
    };
    let named = match base.checked_add(capacity) {
        Some(n) => n,
        None => return None,
    };
    named.checked_add(header)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (prior as int + child as int > usize::MAX as int),
        out matches Some(n) ==> n as int == prior as int + child as int,
))]
pub(crate) fn leg_bytes(prior: usize, child: usize) -> Option<usize> {
    prior.checked_add(child)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!single && !flat && !nullable && null),
))]
pub(crate) fn starts_with_null(single: bool, flat: bool, nullable: bool, null: bool) -> bool {
    !single && !flat && !nullable && null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!flat && leading_null && contributes),
))]
pub(crate) fn materialize_prefix(flat: bool, leading_null: bool, contributes: bool) -> bool {
    !flat && leading_null && contributes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nullable ==> len > 0,
    ensures out as int == if nullable { len as int - 1 } else { len as int },
))]
pub(crate) fn non_null_count(len: usize, nullable: bool) -> usize {
    if nullable { len - 1 } else { len }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> can_encode(bottom, null),
))]
pub(crate) fn run_end_allowed(bottom: bool, null: bool) -> bool {
    !bottom && !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (can_encode(bottom, null) && !encoded),
))]
pub(crate) fn valid_run_child(bottom: bool, null: bool, encoded: bool) -> bool {
    run_end_allowed(bottom, null) && !encoded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (multiple(values)),
))]
pub(crate) fn valid_union(values: usize) -> bool {
    values >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (monomorphic && unencoded),
))]
pub(crate) fn valid_union_leg(monomorphic: bool, unencoded: bool) -> bool {
    monomorphic && unencoded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width >= 0),
))]
pub(crate) fn valid_width(width: i32) -> bool {
    width >= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == 32 || bits == 64 || bits == 128 || bits == 256),
))]
pub(crate) fn decimal_width(bits: u16) -> bool {
    bits == 32 || bits == 64 || bits == 128 || bits == 256
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fine { 64u8 } else { 32u8 },
))]
pub(crate) fn time_width(fine: bool) -> u8 {
    if fine { 64 } else { 32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null || scalar),
))]
pub(crate) fn plain_leg(null: bool, scalar: bool) -> bool {
    null || scalar
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (microseconds && utc),
))]
pub(crate) fn period_unit(microseconds: bool, utc: bool) -> bool {
    microseconds && utc
}
