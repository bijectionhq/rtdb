//! Single-row binding and the stack budget for one nested expression walk.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn kib(count: int) -> int { count * 1024 }
pub open spec fn mib(count: int) -> int { kib(count * 1024) }

pub open spec fn budget(red_zone: int, segment: int) -> (int, int) {
    (kib(red_zone), mib(segment))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match bound {
        Ok(program) => Ok((program, row)),
        Err(error) => Err(error),
    },
))]
#[inline]
pub(super) fn bound_row<'a, P, V, E>(bound: Result<P, E>, row: &'a [V]) -> Result<(P, &'a [V]), E> {
    match bound {
        Ok(program) => Ok((program, row)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= usize::MAX / 1024,
    ensures out == kib(count as int),
))]
#[inline]
pub(super) fn kibibytes(count: usize) -> usize {
    count * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= usize::MAX / 1048576,
    ensures out == mib(count as int),
))]
#[inline]
pub(super) fn mebibytes(count: usize) -> usize {
    kibibytes(count * 1024)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 256,
))]
#[inline]
pub(super) fn red_zone_kib() -> usize {
    256
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 2,
))]
#[inline]
pub(super) fn segment_mib() -> usize {
    2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kib(256),
))]
#[inline]
pub(super) fn red_zone_bytes() -> usize {
    kibibytes(red_zone_kib())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mib(2),
))]
#[inline]
pub(super) fn segment_bytes() -> usize {
    mebibytes(segment_mib())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0 as int, out.1 as int) == budget(256, 2),
))]
#[inline]
pub(super) fn walk_stack() -> (usize, usize) {
    (red_zone_bytes(), segment_bytes())
}
