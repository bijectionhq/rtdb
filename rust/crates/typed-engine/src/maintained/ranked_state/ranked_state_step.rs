//! Pure ranked-state seeding, maintenance, eviction, budget and join transitions.
//!
//! Verified in the `typed_engine_steps` Verus area.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Decision on entering `MaintainedRankedState::step_page`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageGate {
    Poisoned,
    Restored,
    Proceed,
}

/// Decision after stepping all commit groups and measuring retained bytes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FingerprintVerdict {
    Quiet,
    Changed,
}

/// Decision when tightening `RankedSeedSession::max_bytes`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TightenVerdict {
    Keep(u64),
    ClearAndRefuse(u64),
}

/// Clearness verdict for a row entering a maintained ranked operator.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ClearRowVerdict {
    Clear,
    ErasureInvalidated,
    IndexVersionChanged,
}

/// Action for the next row in a ranked seed page once `items_len` hits `target`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SeedItemAction {
    SetCutoffAndDone,
    Admit,
}

/// Continuation action at the end of a ranked seed page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SeedContinuation {
    AlreadyDone,
    FetchNext,
    Exhausted,
}

/// Partner row capacity decision during partner seeding.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PartnerCapacity {
    Admit,
    Degrade,
}

/// Partner page continuation decision after ingesting a partner page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PartnerResume {
    Complete,
    Continue,
    Degrade,
}

/// Snapshot materialization mode for a joined ranked watch.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinedSnapshotMode {
    Full,
    GuardLeftOnly,
}

/// Coarse join-key column category for compatibility checking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyColumnKind {
    Id,
    Utf8Id,
    Place,
    Field,
}

/// Version check result for a single-index spatial operator.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VersionGate {
    Ok,
    Poisoned,
    Changed,
}

/// Gates `step_page` before touching any commit group: poisoned beats restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        poisoned ==> out is Poisoned,
        !poisoned && restored ==> out is Restored,
        !poisoned && !restored ==> out is Proceed,
))]
pub fn decide_page_gate(poisoned: bool, restored: bool) -> PageGate {
    if poisoned {
        PageGate::Poisoned
    } else if restored {
        PageGate::Restored
    } else {
        PageGate::Proceed
    }
}

/// Whether the observable ranked answer changed after applying commit groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (!any_changed || same_fingerprint) ==> out is Quiet,
        (any_changed && !same_fingerprint) ==> out is Changed,
))]
pub fn decide_fingerprint_verdict(any_changed: bool, same_fingerprint: bool) -> FingerprintVerdict {
    if !any_changed || same_fingerprint {
        FingerprintVerdict::Quiet
    } else {
        FingerprintVerdict::Changed
    }
}

/// Tightens a seed session's byte ceiling to `min(current_max, next_max)` and clears if retained exceeds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let bound = if current_max <= next_max { current_max } else { next_max };
            (retained > bound ==> out == TightenVerdict::ClearAndRefuse(bound))
            && (retained <= bound ==> out == TightenVerdict::Keep(bound))
        }),
))]
pub fn decide_tighten_ceiling(current_max: u64, next_max: u64, retained: u64) -> TightenVerdict {
    let bound = if current_max <= next_max { current_max } else { next_max };
    if retained > bound {
        TightenVerdict::ClearAndRefuse(bound)
    } else {
        TightenVerdict::Keep(bound)
    }
}

/// Checks whether a row is clear for exact ranked maintenance: no erasure units, always-valid, no expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_units ==> out is ErasureInvalidated,
        !has_units && (!is_always_valid || has_expiry) ==> out is IndexVersionChanged,
        !has_units && is_always_valid && !has_expiry ==> out is Clear,
))]
pub fn check_clear_row_verdict(
    has_units: bool,
    is_always_valid: bool,
    has_expiry: bool,
) -> ClearRowVerdict {
    if has_units {
        ClearRowVerdict::ErasureInvalidated
    } else if !is_always_valid || has_expiry {
        ClearRowVerdict::IndexVersionChanged
    } else {
        ClearRowVerdict::Clear
    }
}

/// Whether another seed page may be fetched under `max_pages`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pages_fetched < max_pages),
))]
pub fn admits_seed_page(pages_fetched: usize, max_pages: usize) -> bool {
    pages_fetched < max_pages
}

/// Whether the next item on a ranked seed page becomes the unseen cutoff or is admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        current_len == target ==> out is SetCutoffAndDone,
        current_len != target ==> out is Admit,
))]
pub fn seed_item_action(current_len: usize, target: usize) -> SeedItemAction {
    if current_len == target {
        SeedItemAction::SetCutoffAndDone
    } else {
        SeedItemAction::Admit
    }
}

/// Continuation decision after scanning a ranked seed page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        done ==> out is AlreadyDone,
        !done && has_resume ==> out is FetchNext,
        !done && !has_resume ==> out is Exhausted,
))]
pub fn seed_continuation(done: bool, has_resume: bool) -> SeedContinuation {
    if done {
        SeedContinuation::AlreadyDone
    } else if has_resume {
        SeedContinuation::FetchNext
    } else {
        SeedContinuation::Exhausted
    }
}

/// Whether adding another partner row stays within total and per-key fanout bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (total_rows >= max_total || fanout >= max_fanout) ==> out is Degrade,
        (total_rows < max_total && fanout < max_fanout) ==> out is Admit,
))]
pub fn partner_row_capacity(
    total_rows: usize,
    max_total: usize,
    fanout: usize,
    max_fanout: usize,
) -> PartnerCapacity {
    if total_rows >= max_total || fanout >= max_fanout {
        PartnerCapacity::Degrade
    } else {
        PartnerCapacity::Admit
    }
}

/// Decision at the end of a partner seed page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_resume ==> out is Complete,
        has_resume && total_rows >= max_total ==> out is Degrade,
        has_resume && total_rows < max_total ==> out is Continue,
))]
pub fn partner_resume_action(has_resume: bool, total_rows: usize, max_total: usize) -> PartnerResume {
    if !has_resume {
        PartnerResume::Complete
    } else if total_rows >= max_total {
        PartnerResume::Degrade
    } else {
        PartnerResume::Continue
    }
}

/// Whether a partner spec carries the ordering and bounds required for bounded partner repair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (order_len > 0 && all_ascending && !is_place_key
        && pair_limit > 0 && max_fanout > 0 && max_total > 0),
))]
pub fn partner_repair_supported(
    order_len: usize,
    all_ascending: bool,
    is_place_key: bool,
    pair_limit: usize,
    max_fanout: usize,
    max_total: usize,
) -> bool {
    order_len > 0
        && all_ascending
        && !is_place_key
        && pair_limit > 0
        && max_fanout > 0
        && max_total > 0
}

/// Whether a fused spec's leg count and top-k limit are admissible.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (legs_len >= 2 && legs_len <= max_components && limit > 0 && limit <= max_limit),
))]
pub fn fused_bounds_valid(
    legs_len: usize,
    max_components: usize,
    limit: usize,
    max_limit: usize,
) -> bool {
    legs_len >= 2 && legs_len <= max_components && limit > 0 && limit <= max_limit
}

/// Whether a left/right join key column pair is structurally compatible.
/// `Utf8Id` may only join against `Utf8Id` or a declared `Field`, never raw `Id` or `Place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(
        (left is Utf8Id && (right is Id || right is Place))
        || ((left is Id || left is Place) && right is Utf8Id)
    ),
))]
pub fn join_key_kinds_compatible(left: KeyColumnKind, right: KeyColumnKind) -> bool {
    !matches!(
        (left, right),
        (KeyColumnKind::Utf8Id, KeyColumnKind::Id | KeyColumnKind::Place)
            | (KeyColumnKind::Id | KeyColumnKind::Place, KeyColumnKind::Utf8Id)
    )
}

/// Whether a single left ranked leg is eligible for complete local partner seeding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exhausted && items_len <= limit),
))]
pub fn single_leg_join_eligible(exhausted: bool, items_len: usize, limit: usize) -> bool {
    exhausted && items_len <= limit
}

/// Chooses between full joined snapshot materialization and guard-only left snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (partner_complete && left_complete && !left_truncated && has_output) ==> out is Full,
        !(partner_complete && left_complete && !left_truncated && has_output) ==> out is GuardLeftOnly,
))]
pub fn joined_snapshot_mode(
    partner_complete: bool,
    left_complete: bool,
    left_truncated: bool,
    has_output: bool,
) -> JoinedSnapshotMode {
    if partner_complete && left_complete && !left_truncated && has_output {
        JoinedSnapshotMode::Full
    } else {
        JoinedSnapshotMode::GuardLeftOnly
    }
}

/// Checks whether a single-index spatial operator passes version verification.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        poisoned ==> out is Poisoned,
        !poisoned && versions_len == 1 && matches_first ==> out is Ok,
        !poisoned && !(versions_len == 1 && matches_first) ==> out is Changed,
))]
pub fn check_spatial_version(poisoned: bool, versions_len: usize, matches_first: bool) -> VersionGate {
    if poisoned {
        VersionGate::Poisoned
    } else if versions_len == 1 && matches_first {
        VersionGate::Ok
    } else {
        VersionGate::Changed
    }
}

/// Bounded row limit for the next partner seed page: `min((max_total - current) + 1, max_answer_rows)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= max_answer_rows,
        max_answer_rows > 0 ==> out >= 1,
        current < max_total && (max_total - current) < max_answer_rows ==> out as int == max_total as int - current as int + 1,
))]
pub fn remaining_partner_page_limit(
    max_total: usize,
    current: usize,
    max_answer_rows: usize,
) -> usize {
    let diff = if max_total > current { max_total - current } else { 0 };
    let want = if diff < usize::MAX { diff + 1 } else { usize::MAX };
    if want <= max_answer_rows { want } else { max_answer_rows }
}

/// Remaining rows needed to fill a ranked seed window, at least 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        read_target > held_items ==> out as int == read_target as int - held_items as int,
        read_target <= held_items ==> out == 1,
))]
pub fn remaining_window_rows(read_target: usize, held_items: usize) -> usize {
    if read_target > held_items { read_target - held_items } else { 1 }
}

/// Whether a target `Decimal(target_prec, target_scale)` holds every value of `Decimal(held_prec, held_scale)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (target_scale == held_scale && held_prec <= target_prec),
))]
pub fn decimal_holds_all(
    target_prec: u8,
    target_scale: u8,
    held_prec: u8,
    held_scale: u8,
) -> bool {
    target_scale == held_scale && held_prec <= target_prec
}

/// Whether a partner table description is eligible for exact joined maintenance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_table && !valid_time && !expires && all_fields_present),
))]
pub fn partner_describe_eligible(
    same_table: bool,
    valid_time: bool,
    expires: bool,
    all_fields_present: bool,
) -> bool {
    same_table && !valid_time && !expires && all_fields_present
}

/// Whether a vector page response certifies exact unrouted scoring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_router && exact && requires_exact),
))]
pub fn vector_served_exact(has_router: bool, exact: bool, requires_exact: bool) -> bool {
    !has_router && exact && requires_exact
}
