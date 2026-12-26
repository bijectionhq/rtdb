//! Outstanding receipt lines derived from durable evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn needs_rewrite(issuer: bool, discharged: bool) -> bool {
    !issuer && !discharged
}

pub open spec fn needs_disposal(disposed: bool) -> bool {
    disposed == false
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(same_bucket && settled),
))]
pub(crate) fn recovery(same_bucket: bool, settled: bool) -> bool {
    !same_bucket || !settled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !covered,
))]
pub(crate) fn files(covered: bool) -> bool {
    !covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!audited, !retired),
))]
pub(crate) fn subject_lines(audited: bool, retired: bool) -> (bool, bool) {
    (!audited, !retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_disposal(disposed),
))]
pub(crate) fn disposal(disposed: bool) -> bool {
    !disposed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_rewrite(issuer, discharged),
))]
pub(crate) fn rewrite(issuer: bool, discharged: bool) -> bool {
    !discharged && !issuer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held, !images_retired),
))]
pub(crate) fn log_lines(held: bool, images_retired: bool) -> (bool, bool) {
    (held, !images_retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lines == 0,
))]
pub(crate) fn undated(lines: usize) -> bool {
    lines == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn read_late_roots(count: usize) -> bool {
    count != 0
}
