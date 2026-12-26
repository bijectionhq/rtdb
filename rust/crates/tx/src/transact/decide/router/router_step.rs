//! Admission, activation, calibration and version-exact router erasure.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn measured(staged: u64, active: u64, written: u64) -> bool {
    staged < active && active < written
}

pub open spec fn retained(ordered: bool, active: u64, basis: u64) -> bool {
    ordered && active <= basis
}

pub open spec fn bounded(now: i64, legal: i64, waiting: Option<i64>) -> i64 {
    let first = match waiting { Some(at) if at < legal => at, _ => legal };
    if first < now { now } else { first }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key && fingerprint && !framed && admitted_at <= written && !metadata && then_arm),
))]
pub(crate) fn admitted(key: bool, fingerprint: bool, framed: bool, admitted_at: i64, written: i64, metadata: bool, then_arm: bool) -> bool {
    key && fingerprint && !framed && admitted_at <= written && !metadata && then_arm
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == measured(staged, active, written),
))]
pub(crate) fn calibration_order(staged: u64, active: u64, written: u64) -> bool {
    staged < active && active < written
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (staged == written && model && whole && same && binary),
))]
pub(crate) fn stage_pair(staged: u64, written: u64, model: bool, whole: bool, same: bool, binary: bool) -> bool {
    staged == written && model && whole && same && binary
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (generation && whole),
))]
pub(crate) fn lifecycle_row(generation: bool, whole: bool) -> bool {
    generation && whole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tainted <= written && (!exact || tainted == written)),
))]
pub(crate) fn taint_time(tainted: u64, written: u64, exact: bool) -> bool {
    if exact { tainted == written } else { tainted <= written }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (versions > 0 && ends && !kept),
))]
pub(crate) fn erase_shape(versions: usize, ends: bool, kept: bool) -> bool {
    versions != 0 && ends && !kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version < written),
))]
pub(crate) fn older(version: u64, written: u64) -> bool {
    version < written
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taint || same_basis),
))]
pub(crate) fn plan_current(taint: bool, same_basis: bool) -> bool {
    taint || same_basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resident && complete),
))]
pub(crate) fn backfilled(resident: bool, complete: bool) -> bool {
    resident && complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(ordered, active, basis),
))]
pub(crate) fn measurement_retained(ordered: bool, active: u64, basis: u64) -> bool {
    ordered && active <= basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_owner != Some(false)),
))]
pub(crate) fn already_local(same_owner: Option<bool>) -> bool {
    match same_owner { Some(same) => same, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(now, legal, waiting),
))]
pub(crate) fn erase_deadline(now: i64, legal: i64, waiting: Option<i64>) -> i64 {
    let first = match waiting {
        Some(at) if at < legal => at,
        Some(_) | None => legal,
    };
    if first < now { now } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (already || !found || lacks),
))]
pub(crate) fn unknown_place(already: bool, found: bool, lacks: bool) -> bool {
    already || !found || lacks
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!dropped && same_generation),
))]
pub(crate) fn standing_table(dropped: bool, same_generation: bool) -> bool {
    !dropped && same_generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (unknown || named),
))]
pub(crate) fn includes_place(unknown: bool, named: bool) -> bool {
    unknown || named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (named && tainted),
))]
pub(crate) fn skip_taint(named: bool, tainted: bool) -> bool {
    named && tainted
}
