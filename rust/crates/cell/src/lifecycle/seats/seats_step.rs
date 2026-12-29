//! Pure verified decision steps and state machines for `rtdb-cell::lifecycle::seats`.
//!
//! Covers seat-kind selection, standing writer-epoch floors, cut-time zero guards,
//! due-derivation disposition routing, definite seat-refusal classification and
//! rate-aware retry waits, serving and hot-quarantine checks, hygiene release
//! verdicts, parked-seal admissibility, fence-backed checkpoint preservation,
//! erase-only refusal gating, and unopened seal matching.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `SeatKind`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SeatKindTag {
    Serving,
    Erasure,
}

/// Pure tag mirroring `due::Disposition`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeriveDispositionTag {
    Moved,
    Dropped,
    ServingOrParked,
}

/// Action taken by `Seats::derive` before consulting the writer or reader.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeriveAction {
    Empty,
    DisposeAtZero,
    ReadState,
}

/// Selects the seat kind admitted by a `Standing` (suspended admits only transient erasure).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_suspended ==> (out is Erasure),
        !is_suspended ==> (out is Serving),
))]
pub fn seat_kind_for_standing(is_suspended: bool) -> SeatKindTag {
    if is_suspended {
        SeatKindTag::Erasure
    } else {
        SeatKindTag::Serving
    }
}

/// Lowest writer epoch a seat over `standing` may land at: one past every retired epoch, or `u64::MAX` when ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_ended ==> out == u64::MAX,
        (!is_ended && retired_through == u64::MAX) ==> out == u64::MAX,
        (!is_ended && retired_through < u64::MAX) ==> out == retired_through + 1u64,
))]
pub fn standing_floor_epoch(is_ended: bool, retired_through: u64) -> u64 {
    if is_ended || retired_through == u64::MAX {
        u64::MAX
    } else {
        retired_through + 1
    }
}

/// Whether a cut version is positive and thus has a witnessable commit time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> version != 0u64,
))]
pub fn cut_time_version_nonzero(version: u64) -> bool {
    version != 0
}

/// Routes `Seats::derive` by disposition before reading writer or persisted state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is Moved) ==> (out is Empty),
        (kind is Dropped) ==> (out is DisposeAtZero),
        (kind is ServingOrParked) ==> (out is ReadState),
))]
pub fn derive_disposition_action(kind: DeriveDispositionTag) -> DeriveAction {
    match kind {
        DeriveDispositionTag::Moved => DeriveAction::Empty,
        DeriveDispositionTag::Dropped => DeriveAction::DisposeAtZero,
        DeriveDispositionTag::ServingOrParked => DeriveAction::ReadState,
    }
}

/// Whether a held writer may continue serving an observed head (active tenure and unquarantined).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_serving && !is_quarantined),
))]
pub fn serves_admitted(has_serving: bool, is_quarantined: bool) -> bool {
    has_serving && !is_quarantined
}

/// Whether `Seats::hygiene` must release a held seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (occupancy_releases || !head_observed || !names_tenure || is_quarantined),
))]
pub fn hygiene_releases_seat(
    occupancy_releases: bool,
    head_observed: bool,
    names_tenure: bool,
    is_quarantined: bool,
) -> bool {
    occupancy_releases || !head_observed || !names_tenure || is_quarantined
}

/// Whether an erase-only grant carries a suspension scope and thus refuses non-erase callers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_erasure_only && has_scope),
))]
pub fn erase_only_grant_has_scope(is_erasure_only: bool, has_scope: bool) -> bool {
    is_erasure_only && has_scope
}

/// Whether a writer edit result proves that nothing was applied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_err && not_applied),
))]
pub fn writer_wrote_nothing_status(is_err: bool, not_applied: bool) -> bool {
    is_err && not_applied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if prior == u64::MAX { prior as int } else { prior as int + 1 },
))]
pub(super) fn applied_revision(prior: u64) -> u64 {
    prior.saturating_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (seen == expected && same_standing),
))]
pub(super) fn unopened_matches(seen: u64, expected: u64, same_standing: bool) -> bool {
    seen == expected && same_standing
}
