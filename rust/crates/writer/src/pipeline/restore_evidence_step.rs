//! Bounds and receipt identity for restores on the writer's own log.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(version < birth)),
))]
pub(super) fn own_marker(version: u64, birth: u64) -> bool { version >= birth }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == None <==> marker == 0,
    out matches Some(last) ==> last + 1 == marker,
))]
pub(super) fn source_end(marker: u64) -> Option<u64> { if marker == 0 { None } else { Some(marker - 1) } }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held matches Some(at) && marker <= at),
))]
pub(super) fn already_recorded(held: Option<u64>, marker: u64) -> bool { match held { Some(at) => at >= marker, None => false } }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(position != asked || !scoped_time_agrees)),
))]
pub(super) fn answers_cut(position: u64, asked: u64, scoped_time_agrees: bool) -> bool { position == asked && scoped_time_agrees }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((marker, cap) == (expected_marker, expected_cap)),
))]
pub(super) fn marker_coordinates(marker: u64, cap: u64, expected_marker: u64, expected_cap: u64) -> bool { marker == expected_marker && cap == expected_cap }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(head > 0 || !forked)),
))]
pub(super) fn unwoken_fork(forked: bool, head: u64) -> bool { forked && head == 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(target <= applied || target <= restore)),
))]
pub(super) fn beyond_heads(target: u64, applied: u64, restore: u64) -> bool { target > applied && target > restore }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (inherited matches Some(birth) && birth >= target),
))]
pub(super) fn through_birth(target: u64, inherited: Option<u64>) -> bool { match inherited { Some(birth) => target <= birth, None => false } }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if birth == Some(floor) { birth } else { None }),
))]
pub(super) fn inherited_floor(birth: Option<u64>, floor: u64) -> Option<u64> { match birth { Some(at) if at == floor => Some(at), _ => None } }
