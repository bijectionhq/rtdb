//! Pure verified state-decision steps for `history.rs`.
//!
//! Covers changed-table and accelerator predicates, reflection window bounds,
//! instant-series floor compaction and lineage-mask guards, erasure head bounds,
//! checkpoint family claim checks, register claim disjointness, fold cut/time/edep
//! validation, and `HeadReader::wait_for_cut` verdicts.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a reflected ancestor erase at `at` lies in the half-open window `(after, through]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (after < at && at <= through),
))]
pub fn reflection_in_window(at: u64, after: u64, through: u64) -> bool {
    after < at && at <= through
}

/// Whether the catalog changed strictly after `after`, so changed tables must be scanned.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        catalog_changed_ver matches Some(v) ==> (out <==> v > after),
        catalog_changed_ver is None ==> !out,
))]
pub fn changed_tables_eligible(catalog_changed_ver: Option<u64>, after: u64) -> bool {
    match catalog_changed_ver {
        Some(v) => v > after,
        None => false,
    }
}

/// Whether a live table definition declares at least one ordered or side accelerator index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!indexes_empty || !side_indexes_empty),
))]
pub fn declares_any_accelerator(indexes_empty: bool, side_indexes_empty: bool) -> bool {
    !indexes_empty || !side_indexes_empty
}

/// Whether a raised history floor advances past the instant-series manifest's retained floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (floor_pos > retained_floor),
))]
pub fn series_floor_needs_compact(floor_pos: u64, retained_floor: u64) -> bool {
    floor_pos > retained_floor
}

/// Whether an index-only lineage mask must be refused because instant-series state is non-empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!series_empty || !events_empty),
))]
pub fn series_lineage_mask_blocked(series_empty: bool, events_empty: bool) -> bool {
    !series_empty || !events_empty
}

/// Whether a restored erasure snapshot stays at or below the recorded head position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last_erase <= head_pos),
))]
pub fn erasure_within_head(last_erase: u64, head_pos: u64) -> bool {
    last_erase <= head_pos
}

/// Whether two `HostRegisters` pairs agree on both their census and reservation components.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (census_eq && reservations_eq),
))]
pub fn host_registers_equal(census_eq: bool, reservations_eq: bool) -> bool {
    census_eq && reservations_eq
}

/// Whether a checkpoint snapshot section family is claimed by the index, host registers, or an extension.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (in_index || in_rest || in_extension),
))]
pub fn snapshot_family_claimed(in_index: bool, in_rest: bool, in_extension: bool) -> bool {
    in_index || in_rest || in_extension
}

/// Whether host register family and snapshot claims are disjoint from the index's built-in claims.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!dup_families && !dup_snapshots),
))]
pub fn claims_disjoint(dup_families: bool, dup_snapshots: bool) -> bool {
    !dup_families && !dup_snapshots
}

/// Whether a folded or published cut belongs to the same database and strictly advances version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && next_ver > current_ver),
))]
pub fn fold_cut_advances(same_db: bool, current_ver: u64, next_ver: u64) -> bool {
    same_db && next_ver > current_ver
}

/// Whether an entry carrying `CustodyEdep` satisfies the requirement of riding with a restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_edep || has_restored),
))]
pub fn fold_edep_valid(has_edep: bool, has_restored: bool) -> bool {
    !has_edep || has_restored
}

/// Whether a folded entry's system time does not regress behind the current head's time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (next_time >= current_time),
))]
pub fn fold_time_nondecreasing(current_time: i64, next_time: i64) -> bool {
    next_time >= current_time
}

/// Decision for one iteration of `HeadReader::wait_for_cut`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WaitCutVerdict {
    ForeignDatabase,
    Ready,
    Closed,
    Wait,
}

/// Classifies the observed head against the requested target cut and publisher liveness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ForeignDatabase <==> !same_db,
        out is Ready <==> (same_db && head_ver >= target_ver),
        out is Closed <==> (same_db && head_ver < target_ver && closed),
        out is Wait <==> (same_db && head_ver < target_ver && !closed),
))]
pub fn wait_cut_verdict(
    same_db: bool,
    head_ver: u64,
    target_ver: u64,
    closed: bool,
) -> WaitCutVerdict {
    if !same_db {
        WaitCutVerdict::ForeignDatabase
    } else if head_ver >= target_ver {
        WaitCutVerdict::Ready
    } else if closed {
        WaitCutVerdict::Closed
    } else {
        WaitCutVerdict::Wait
    }
}

/// Maximum of four version watermarks used to bound checkpoint custody-edep history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= a && out >= b && out >= c && out >= d,
        out == a || out == b || out == c || out == d,
))]
pub fn checkpoint_edep_ceiling(a: u64, b: u64, c: u64, d: u64) -> u64 {
    let ab = if a >= b { a } else { b };
    let cd = if c >= d { c } else { d };
    if ab >= cd { ab } else { cd }
}
