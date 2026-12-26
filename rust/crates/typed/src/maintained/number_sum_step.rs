//! Admission and storage growth for maintained numeric measures.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn permitted(scale: u8, limit: u8) -> bool { scale <= limit }

pub open spec fn starts(delta: i64) -> bool { delta >= 0 }

pub open spec fn double_admitted(held: u64, delta: i64) -> bool {
    held != 0 || starts(delta)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> permitted(scale, limit),
))]
pub(crate) fn scale_allowed(scale: u8, limit: u8) -> bool {
    scale <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> starts(delta),
))]
pub(crate) fn can_start(delta: i64) -> bool {
    delta >= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (delta > 0),
))]
pub(crate) fn adding(delta: i64) -> bool {
    delta > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held != 0),
))]
pub(crate) fn has_fraction(held: u64) -> bool {
    held > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> double_admitted(held, delta),
))]
pub(crate) fn double_allowed(held: u64, delta: i64) -> bool {
    has_fraction(held) || can_start(delta)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= full,
    ensures out + held == full,
))]
pub(crate) fn double_growth(held: u64, full: u64) -> u64 {
    full - held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if permitted(scale, limit) { Ok::<bool, E>(delta > 0) }
        else { Err::<bool, E>(invalid) },
))]
pub(crate) fn decimal_request<E>(scale: u8, limit: u8, delta: i64, invalid: E) -> Result<bool, E> {
    if scale_allowed(scale, limit) { Ok(adding(delta)) } else { Err(invalid) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !permitted(scale, limit) { Err::<u64, E>(invalid) }
        else if starts(delta) { Ok::<u64, E>(0) } else { Err::<u64, E>(negative) },
))]
pub(crate) fn first_decimal<E>(scale: u8, limit: u8, delta: i64, invalid: E, negative: E) -> Result<u64, E> {
    if !scale_allowed(scale, limit) { return Err(invalid); }
    if can_start(delta) { Ok(0) } else { Err(negative) }
}
