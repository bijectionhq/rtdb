//! Pure Verus-verified audit-obligation, disposal, retirement, and evidence-folding decisions
//! for `erasure/src/progress.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Source of the `images_retired_at` timestamp for a database.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetiredTimeSource {
    DisposedAudit,
    Recorded,
    None,
}

/// Whether a database still owes an audit over its owed roots (not disposed and not all judged).
#[cfg_attr(verus_keep_ghost, verus_spec(owes =>
    ensures
        owes == (!is_disposed && !all_judged),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.RootOwed
pub fn database_owes_root_flag(is_disposed: bool, all_judged: bool) -> bool {
    !is_disposed && !all_judged
}

/// Whether receipt publication must wait for another audit (audit owed or a relative owes a root).
#[cfg_attr(verus_keep_ghost, verus_spec(waits =>
    ensures
        waits == (audit_owed || owes_root),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.AuditPending
pub fn waits_for_audit_flag(audit_owed: bool, owes_root: bool) -> bool {
    audit_owed || owes_root
}

/// Whether an audit passed under the family mask after every rewrite and failed audit.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (passed_under && !audit_owed),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.MaskAudited
pub fn audited_under_flag(passed_under: bool, audit_owed: bool) -> bool {
    passed_under && !audit_owed
}

/// Whether a database's frames at or before the erase are destroyed (recorded or disposed).
#[cfg_attr(verus_keep_ghost, verus_spec(destroyed =>
    ensures
        destroyed == (has_destroyed || is_disposed),
))]
pub fn frames_destroyed_flag(has_destroyed: bool, is_disposed: bool) -> bool {
    has_destroyed || is_disposed
}

/// Resolves the timestamp when a database's frames were proved destroyed (recorded time wins over disposal audit time).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded is Some ==> (out == recorded),
        (recorded is None && is_disposed) ==> (out == audit_passed_at),
        (recorded is None && !is_disposed) ==> (out is None),
))]
pub fn frames_destroyed_time(
    recorded: Option<i64>,
    audit_passed_at: Option<i64>,
    is_disposed: bool,
) -> Option<i64> {
    match recorded {
        Some(at) => Some(at),
        None => if is_disposed { audit_passed_at } else { None },
    }
}

/// Whether a held-frames finding remains visible (present and no destruction timestamp recorded yet).
#[cfg_attr(verus_keep_ghost, verus_spec(visible =>
    ensures
        visible == (has_held && !has_destroyed_at),
))]
pub fn frames_held_visible(has_held: bool, has_destroyed_at: bool) -> bool {
    has_held && !has_destroyed_at
}

/// Whether a database's pre-erase images are retired (disposed, or recorded with expired reader leases).
#[cfg_attr(verus_keep_ghost, verus_spec(retired =>
    ensures
        retired == (is_disposed || (has_retired && lease_expired)),
))]
pub fn images_retired_flag(is_disposed: bool, has_retired: bool, lease_expired: bool) -> bool {
    is_disposed || (has_retired && lease_expired)
}

/// Selects the timestamp source for `images_retired_at` (`DisposedAudit`, `Recorded`, or `None`).
#[cfg_attr(verus_keep_ghost, verus_spec(src =>
    ensures
        is_disposed ==> (src is DisposedAudit),
        (!is_disposed && retired_for) ==> (src is Recorded),
        (!is_disposed && !retired_for) ==> (src is None),
))]
pub fn images_retired_time_source(is_disposed: bool, retired_for: bool) -> RetiredTimeSource {
    if is_disposed {
        RetiredTimeSource::DisposedAudit
    } else if retired_for {
        RetiredTimeSource::Recorded
    } else {
        RetiredTimeSource::None
    }
}

/// Computes `max(a, b)` for `u64` progress bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= a && out >= b,
        out == a || out == b,
))]
pub fn max_u64(a: u64, b: u64) -> u64 {
    if a >= b { a } else { b }
}

/// Computes `min(a, b)` for `u64` progress bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= a && out <= b,
        out == a || out == b,
))]
pub fn min_u64(a: u64, b: u64) -> u64 {
    if a <= b { a } else { b }
}

/// Computes `max(a, b)` for `i64` timestamps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= a && out >= b,
        out == a || out == b,
))]
pub fn max_i64(a: i64, b: i64) -> i64 {
    if a >= b { a } else { b }
}

/// Computes saturating `a + b` for `u64` swept work counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (a <= u64::MAX - b) ==> (out == a + b),
        (a > u64::MAX - b) ==> (out == u64::MAX),
))]
pub fn saturating_add_u64(a: u64, b: u64) -> u64 {
    if a <= u64::MAX - b { a + b } else { u64::MAX }
}

/// Whether a swept work record performed any punctures and therefore contributes to `keyrings_digest`.
#[cfg_attr(verus_keep_ghost, verus_spec(contributes =>
    ensures
        contributes == (punctured > 0),
))]
pub fn swept_has_punctures(punctured: u64) -> bool {
    punctured > 0
}

/// Whether a `SwapIntent` record is malformed (empty ring set or duplicate attempt id).
#[cfg_attr(verus_keep_ghost, verus_spec(rejected =>
    ensures
        rejected == (rings_empty || duplicate_attempt),
))]
pub fn swap_intent_rejected(rings_empty: bool, duplicate_attempt: bool) -> bool {
    rings_empty || duplicate_attempt
}

/// Whether a `Disposed` record conflicts with an earlier disposal end recorded for the same member.
#[cfg_attr(verus_keep_ghost, verus_spec(conflicts =>
    ensures
        conflicts == (had_prior && prior_end != new_end),
))]
pub fn disposal_end_conflicts(had_prior: bool, prior_end: u64, new_end: u64) -> bool {
    had_prior && prior_end != new_end
}

/// Only attempts through the review cut contribute to the closure floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> generation <= through,
))]
pub fn included_generation(generation: u64, through: u64) -> bool {
    generation <= through
}

/// A repeated search cannot withdraw coverage of an earlier pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match prior {
        None => through,
        Some(end) => if end > through { end } else { through },
    }),
))]
pub fn search_end(prior: Option<u64>, through: u64) -> u64 {
    match prior {
        Some(end) => max_u64(end, through),
        None => through,
    }
}
