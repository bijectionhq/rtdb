//! Admission, activation, calibration and version-exact router erasure.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: router_erase = RTDB.Erase.Router.unknown
pub closed spec fn unknown_place_spec(prior: bool, found: bool, lacks: bool) -> bool {
    prior || lacks || !found
}

// lean-link: router_erase = RTDB.Erase.Router.includes
pub closed spec fn includes_place_spec(uncertain: bool, named: bool) -> bool {
    named || uncertain
}

// lean-link: router_erase = RTDB.Erase.Router.maySkip
pub closed spec fn skip_taint_spec(named: bool, tainted: bool) -> bool {
    tainted && named
}

// lean-link: router_erase = RTDB.Erase.Router.taintValid
pub closed spec fn taint_time_spec(taint: u64, commit: u64, strict: bool) -> bool {
    taint == commit || (!strict && taint < commit)
}

// lean-link: router_erase = RTDB.Erase.Router.eraseValid
pub closed spec fn erase_shape_spec(count: usize, ends: bool, kept: bool) -> bool {
    ends && !kept && count > 0
}

// lean-link: router_erase = RTDB.Erase.Router.earlier
pub closed spec fn older_spec(position: u64, commit: u64) -> bool {
    position < commit
}

// lean-link: router_erase = RTDB.Erase.Router.batch
pub open spec fn taint_batch_spec(count: usize, tail: usize) -> bool {
    tail == 0 && count > 0
}

// lean-link: router_erase = RTDB.Erase.Router.follows
pub open spec fn taint_follows_spec(order: Option<bool>) -> bool {
    match order { None => true, Some(increasing) => increasing }
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.stage
pub closed spec fn stage_pair_spec(staged: u64, commit: u64, model: bool, whole: bool, same: bool, binary: bool) -> bool {
    model && same && binary && whole && staged == commit
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.ready
pub closed spec fn backfilled_spec(resident: bool, complete: bool) -> bool {
    complete && resident
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.current
pub closed spec fn plan_current_spec(taint: bool, same: bool) -> bool {
    same || taint
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.measured
pub open spec fn measured(staged: u64, active: u64, written: u64) -> bool {
    staged < active && active < written
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.retained
pub open spec fn retained(ordered: bool, active: u64, basis: u64) -> bool {
    ordered && active <= basis
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.admission
pub closed spec fn admitted_spec(key: bool, fingerprint: bool, framed: bool, start: i64, commit: i64, metadata: bool, applied: bool) -> bool {
    applied && !metadata && !framed && key && fingerprint && start <= commit
}

// lean-link: router_commit = RTDB.Writer.RouterCommit.protectedCalibration
pub closed spec fn already_local_spec(owner: Option<bool>) -> bool {
    match owner { Some(local) => local, None => true }
}

// lean-link: router_erase = RTDB.Erase.Router.lifecycle
pub closed spec fn lifecycle_row_spec(generation: bool, whole: bool) -> bool {
    whole && generation
}

// lean-link: router_erase = RTDB.Erase.Router.standing
pub closed spec fn standing_table_spec(dropped: bool, same: bool) -> bool {
    same && !dropped
}

// lean-link: router_erase = RTDB.Erase.Router.deadline
pub open spec fn bounded(now: i64, legal: i64, waiting: Option<i64>) -> i64 {
    let first: i64 = match waiting {
        Some(parent) => if parent < legal { parent } else { legal },
        None => legal,
    };
    if first < now { now } else { first }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted_spec(key, fingerprint, framed, admitted_at, written, metadata, then_arm),
        out == (key && fingerprint && !framed && admitted_at <= written && !metadata && then_arm),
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
    ensures out == stage_pair_spec(staged, written, model, whole, same, binary),
        out == (staged == written && model && whole && same && binary),
))]
pub(crate) fn stage_pair(staged: u64, written: u64, model: bool, whole: bool, same: bool, binary: bool) -> bool {
    staged == written && model && whole && same && binary
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lifecycle_row_spec(generation, whole), out == (generation && whole),
))]
pub(crate) fn lifecycle_row(generation: bool, whole: bool) -> bool {
    generation && whole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taint_time_spec(tainted, written, exact),
        out == (tainted <= written && (!exact || tainted == written)),
))]
pub(crate) fn taint_time(tainted: u64, written: u64, exact: bool) -> bool {
    if exact { tainted == written } else { tainted <= written }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erase_shape_spec(versions, ends, kept),
        out == (versions > 0 && ends && !kept),
))]
pub(crate) fn erase_shape(versions: usize, ends: bool, kept: bool) -> bool {
    versions != 0 && ends && !kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == older_spec(version, written), out == (version < written),
))]
pub(crate) fn older(version: u64, written: u64) -> bool {
    version < written
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taint_batch_spec(pairs, remainder),
))]
pub(crate) fn taint_batch(pairs: usize, remainder: usize) -> bool {
    pairs != 0 && remainder == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taint_follows_spec(previous),
))]
pub(crate) fn taint_follows(previous: Option<bool>) -> bool {
    !matches!(previous, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan_current_spec(taint, same_basis), out == (taint || same_basis),
))]
pub(crate) fn plan_current(taint: bool, same_basis: bool) -> bool {
    taint || same_basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == backfilled_spec(resident, complete), out == (resident && complete),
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
    ensures out == already_local_spec(same_owner), out == (same_owner != Some(false)),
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
    ensures out == unknown_place_spec(already, found, lacks),
        out == (already || !found || lacks),
))]
pub(crate) fn unknown_place(already: bool, found: bool, lacks: bool) -> bool {
    already || !found || lacks
}

/// A taint is followed by the erase of its own model. A replay that resolves rows also checks the row of the model.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (models && same_id && own_row != Some(false)),
))]
pub(crate) fn names_own_model(models: bool, same_id: bool, own_row: Option<bool>) -> bool {
    if !models || !same_id { return false; }
    match own_row { Some(own) => own, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == standing_table_spec(dropped, same_generation), out == (!dropped && same_generation),
))]
pub(crate) fn standing_table(dropped: bool, same_generation: bool) -> bool {
    !dropped && same_generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == includes_place_spec(unknown, named), out == (unknown || named),
))]
pub(crate) fn includes_place(unknown: bool, named: bool) -> bool {
    unknown || named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == skip_taint_spec(named, tainted), out == (named && tainted),
))]
pub(crate) fn skip_taint(named: bool, tainted: bool) -> bool {
    named && tainted
}
