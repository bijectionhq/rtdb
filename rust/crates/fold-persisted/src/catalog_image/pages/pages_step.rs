//! Pure verified state-decision, floor-folding, and validation steps for `catalog/pages.rs`.
//!
//! Covers sparse frontier recording, history-window microsecond clamping and saturating subtraction,
//! file taint classification, erase-version monotonicity and bounds, pruning-horizon advancement,
//! absorbed-sketch read skipping, cold-publication target validation, horizon-input checks,
//! schema change short-circuiting, and directory canonical ordering checks.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.sparseFrontier
pub closed spec fn sparse_frontier(frontier: u64, through: u64) -> Option<u64> {
    if frontier == through { None } else { Some(frontier) }
}

// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.readFrontier
pub open spec fn read_frontier(stored: Option<u64>, through: u64) -> u64 {
    match stored { Some(version) => version, None => through }
}

}

/// Charge both the encoded sketch and its decoded registers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 2 * encoded > usize::MAX { usize::MAX as int } else { 2 * encoded },
))]
pub(super) fn sketch_charge(encoded: usize) -> usize {
    encoded.saturating_mul(2)
}

/// Records a catalog frontier only when it differs from the log position `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sparse_frontier(frontier, through),
        out matches Some(v) ==> v == frontier && frontier != through,
        out is None ==> frontier == through,
))]
pub fn distinct_frontier(frontier: u64, through: u64) -> Option<u64> {
    if frontier != through {
        Some(frontier)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read_frontier(stored, through)))]
pub fn frontier_at(stored: Option<u64>, through: u64) -> u64 {
    match stored { Some(value) => value, None => through }
}

/// Clamps a `Duration::as_micros()` value into `i64` for history-floor folding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        micros <= i64::MAX as u128 ==> out as int == micros as int,
        micros > i64::MAX as u128 ==> out == i64::MAX,
))]
pub fn window_micros_i64(micros: u128) -> i64 {
    if micros <= i64::MAX as u128 {
        micros as i64
    } else {
        i64::MAX
    }
}

/// Saturating subtraction `t_through - window` for non-negative `window` microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires window >= 0i64,
    ensures
        (t_through as int - window as int) >= (i64::MIN as int)
            ==> out as int == t_through as int - window as int,
        (t_through as int - window as int) < (i64::MIN as int)
            ==> out == i64::MIN,
))]
pub fn saturating_sub_nonneg_i64(t_through: i64, window: i64) -> i64 {
    if t_through >= i64::MIN + window {
        t_through - window
    } else {
        i64::MIN
    }
}

/// Whether a live file admitted at `admitted` predates the table's latest erase version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match last_erase {
            Some(e) => admitted < e,
            None => false,
        },
))]
pub fn file_is_tainted(admitted: u64, last_erase: Option<u64>) -> bool {
    match last_erase {
        Some(e) => admitted < e,
        None => false,
    }
}

/// Whether a source table's latest erase version lies strictly above the rebuilt catalog's position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erase > at),
))]
pub fn erase_exceeds_catalog(erase: u64, at: u64) -> bool {
    erase > at
}

/// Monotonically advances a table's `pruned_through` timestamp watermark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        previous matches Some(p) ==> (out >= p && out >= horizon && (out == p || out == horizon)),
        previous is None ==> out == horizon,
))]
pub fn max_pruning_horizon(previous: Option<i64>, horizon: i64) -> i64 {
    match previous {
        Some(p) => {
            if p > horizon {
                p
            } else {
                horizon
            }
        }
        None => horizon,
    }
}

/// Monotonically advances a table's `last_erase` version watermark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        previous matches Some(p) ==> (out >= p && out >= erase && (out == p || out == erase)),
        previous is None ==> out == erase,
))]
pub fn max_optional_erase(previous: Option<u64>, erase: u64) -> u64 {
    match previous {
        Some(p) => {
            if p > erase {
                p
            } else {
                erase
            }
        }
        None => erase,
    }
}

/// Whether `with_absorbed_sketches` can skip reading output sketches immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!absorbs_erase || already_held),
))]
pub fn should_skip_absorbed_read(absorbs_erase: bool, already_held: bool) -> bool {
    !absorbs_erase || already_held
}

/// Whether a cold replacement or successor publication targets the registered table and catalog database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table_eq && db_eq),
))]
pub fn cold_target_matches(table_eq: bool, db_eq: bool) -> bool {
    table_eq && db_eq
}

/// Whether `BoundedCatalog::decide` must verify that every file live at the base is named as a horizon input.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_applied && has_horizon),
))]
pub fn horizon_check_needed(is_applied: bool, has_horizon: bool) -> bool {
    is_applied && has_horizon
}

/// Whether an adopted/pruned schema catalog is unchanged and requires no page renaming.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ptr_eq || val_eq),
))]
pub fn schema_unchanged(ptr_eq: bool, val_eq: bool) -> bool {
    ptr_eq || val_eq
}

/// Whether a catalog directory's children are strictly sorted and all properly nested below the parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sorted && all_nested),
))]
pub fn directory_is_valid(sorted: bool, all_nested: bool) -> bool {
    sorted && all_nested
}

/// The positional tail of a top page. Both retired slots must stay absent.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TopTail {
    pub frontier: Option<u64>,
    pub retired_places: Option<()>,
    pub retired_roots: Option<()>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for TopTail {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.frontier is None, out.retired_places is None, out.retired_roots is None,
    ))]
    fn default() -> Self {
        Self::with_frontier(None)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TopTail {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.frontier == frontier, out.retired_places is None, out.retired_roots is None,
    ))]
    pub(super) fn with_frontier(frontier: Option<u64>) -> Self {
        Self { frontier, retired_places: None, retired_roots: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.frontier is None)))]
    pub(super) fn is_empty(&self) -> bool { self.frontier.is_none() }
}

/// Check each retired slot before reading another field, so its refusal survives a torn suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (slot is None)))]
pub(super) fn absent_slot(slot: Option<()>) -> bool { slot.is_none() }

/// A pruning frontier follows a positional tail, even when the tail has no frontier of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> !(empty_tail && empty_frontiers),
        out.1 <==> !empty_frontiers,
        out.1 ==> out.0,
))]
pub fn catalog_tail(empty_tail: bool, empty_frontiers: bool) -> (bool, bool) {
    (!empty_tail || !empty_frontiers, !empty_frontiers)
}

/// A drop marker alone keeps the statistics entry alive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> rows == 0 && !dropped && !sketched,
))]
pub fn statistics_present(rows: i64, dropped: bool, sketched: bool) -> bool {
    rows != 0 || dropped || sketched
}
