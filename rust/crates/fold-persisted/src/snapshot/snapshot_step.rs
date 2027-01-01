//! Pure verified state-decision and accounting steps for `snapshot.rs`.
//!
//! Covers layered index-overlay filtering, table presence, lineage-mask and
//! erase-history installation transitions, overlay root-visibility and drops
//! gates, committed-group admission, staged-write coalescing dispatch,
//! saturating ledger-read memory charges, canonical IID eligibility, and
//! open-transaction time visibility.
//!
//! `verification/verus/w8_ffc_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if predates_erase == Some(true) { None } else { Some(sketches) },
))]
pub(super) fn usable_sketches<T>(predates_erase: Option<bool>, sketches: T) -> Option<T> {
    match predates_erase { Some(true) => None, _ => Some(sketches) }
}

/// Row scans and private index overlays skip the same empty layers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count != 0,
))]
pub fn overlay_has_rows(count: u32) -> bool {
    count > 0
}

/// Whether a private overlay layer emits an unindexed `None` marker for side-index overlays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_private && row_count > 0u32),
))]
pub fn private_overlay_emits_none(is_private: bool, row_count: u32) -> bool {
    is_private && overlay_has_rows(row_count)
}

/// A write without a log position cannot be known to predate the section.
/// Keep its rows in the coverage check even when the write has no index projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (rows matches Some(count) && count > 0)
            && !(position matches Some(at) && at < generation),
))]
pub fn staged_write_applies_to_section(rows: Option<usize>, position: Option<u64>, generation: u64) -> bool {
    match rows {
        None | Some(0) => false,
        Some(_) => match position {
            Some(at) => at >= generation,
            None => true,
        },
    }
}

/// Whether a snapshot contains a table across its catalog, applied live segments, or overlays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (in_catalog || has_applied || has_layered),
))]
pub fn snapshot_contains_table(in_catalog: bool, has_applied: bool, has_layered: bool) -> bool {
    in_catalog || has_applied || has_layered
}

/// Transition for `Snapshot::with_lineage_erasures`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaskInstallAction {
    KeepUnchanged,
    RecordAdmittedOnly,
    ProjectAndInstall,
}

/// Selects how `with_lineage_erasures` updates the snapshot's active and admitted masks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeepUnchanged <==> (same_erased_ptr && has_admitted),
        out is RecordAdmittedOnly <==> (same_erased_ptr && !has_admitted),
        out is ProjectAndInstall <==> !same_erased_ptr,
))]
pub fn mask_install_action(same_erased_ptr: bool, has_admitted: bool) -> MaskInstallAction {
    if !same_erased_ptr {
        MaskInstallAction::ProjectAndInstall
    } else if has_admitted {
        MaskInstallAction::KeepUnchanged
    } else {
        MaskInstallAction::RecordAdmittedOnly
    }
}

/// Whether `Snapshot::with_masks` is a no-op because the active mask pointer and unset admission match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_erased_ptr && incoming_admitted_none && existing_admitted_none),
))]
pub fn with_masks_noop(
    same_erased_ptr: bool,
    incoming_admitted_none: bool,
    existing_admitted_none: bool,
) -> bool {
    same_erased_ptr && incoming_admitted_none && existing_admitted_none
}

/// Transition for `Snapshot::with_erase_history`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseHistoryAction {
    SamePtrNoop,
    KeepMasksUpdateHistory,
    ProjectMasksUpdateHistory,
}

/// Selects whether `with_erase_history` returns unchanged, keeps masks, or re-projects masks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SamePtrNoop <==> same_ptr,
        out is KeepMasksUpdateHistory <==> (!same_ptr && same_history),
        out is ProjectMasksUpdateHistory <==> (!same_ptr && !same_history),
))]
pub fn erase_history_action(same_ptr: bool, same_history: bool) -> EraseHistoryAction {
    if same_ptr {
        EraseHistoryAction::SamePtrNoop
    } else if same_history {
        EraseHistoryAction::KeepMasksUpdateHistory
    } else {
        EraseHistoryAction::ProjectMasksUpdateHistory
    }
}

/// Whether layered overlays may read past the root cut (uncapped position with active overlays).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_overlays && !has_position_cap),
))]
pub fn reads_past_root_state(has_overlays: bool, has_position_cap: bool) -> bool {
    has_overlays && !has_position_cap
}

/// Whether updating table drops must clone and replace `VisibleState`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (existing_some || incoming_some),
))]
pub fn drops_update_needed(existing_some: bool, incoming_some: bool) -> bool {
    existing_some || incoming_some
}

/// Admission verdict for applying a committed group of writes onto a snapshot.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppliedGroupGate {
    Admit,
    HasStagedOverlay,
    BasisMismatch,
}

/// Validates that no staged overlays exist and every write follows the expected basis chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is HasStagedOverlay <==> !layered_empty,
        out is BasisMismatch <==> (layered_empty && !predecessors_match),
        out is Admit <==> (layered_empty && predecessors_match),
))]
pub fn applied_group_gate(layered_empty: bool, predecessors_match: bool) -> AppliedGroupGate {
    if !layered_empty {
        AppliedGroupGate::HasStagedOverlay
    } else if !predecessors_match {
        AppliedGroupGate::BasisMismatch
    } else {
        AppliedGroupGate::Admit
    }
}

/// Dispatch shape for `Snapshot::with_staged`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StagedShape {
    Empty,
    Single,
    Coalesced,
}

/// Selects empty no-op, single-write fast path, or multi-write coalescing for `with_staged`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> (len == 0usize),
        out is Single <==> (len == 1usize),
        out is Coalesced <==> (len > 1usize),
))]
pub fn staged_shape(len: usize) -> StagedShape {
    if len == 0 {
        StagedShape::Empty
    } else if len == 1 {
        StagedShape::Single
    } else {
        StagedShape::Coalesced
    }
}

/// Saturating addition of two `usize` counts for ledger-read memory charging.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (a as int + b as int <= usize::MAX as int) ==> out as int == a as int + b as int,
        (a as int + b as int > usize::MAX as int) ==> out == usize::MAX,
))]
pub fn saturating_add_usize(a: usize, b: usize) -> usize {
    if b <= usize::MAX - a {
        a + b
    } else {
        usize::MAX
    }
}

/// Saturating multiplication of two `usize` counts for ledger-read memory charging.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (a as int * b as int <= usize::MAX as int) ==> out as int == a as int * b as int,
        (a as int * b as int > usize::MAX as int) ==> out == usize::MAX,
))]
pub fn saturating_mul_usize(a: usize, b: usize) -> usize {
    match a.checked_mul(b) {
        Some(v) => v,
        None => usize::MAX,
    }
}

/// Whether a table's scan inputs guarantee canonical entity IIDs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_current_tries && all_segments_canonical),
))]
pub fn canonical_iids_eligible(has_current_tries: bool, all_segments_canonical: bool) -> bool {
    !has_current_tries && all_segments_canonical
}

/// Whether an open transaction's own decision time is visible under the current system-time cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tx_time is Some && tx_time == cap_time),
))]
pub fn transaction_time_visible(tx_time: Option<i64>, cap_time: Option<i64>) -> bool {
    match (tx_time, cap_time) {
        (Some(t), Some(c)) => t == c,
        _ => false,
    }
}

/// Whether a cap on system time hides no committed version: there is none, or it does not lie before the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cap is None || (basis is Some && cap->0 >= basis->0),
))]
pub fn cap_hides_nothing(cap: Option<i64>, basis: Option<i64>) -> bool {
    match (cap, basis) {
        (None, _) => true,
        (Some(cap), Some(basis)) => cap >= basis,
        (Some(_), None) => false,
    }
}

/// Whether a snapshot shows the committed rows and nothing else: no overlay, no cap, no floor and no drops.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !overlays && !position_cap && time_open && floor == i64::MIN && !drops,
))]
pub fn shows_committed(overlays: bool, position_cap: bool, time_open: bool, floor: i64, drops: bool) -> bool {
    !overlays && !position_cap && time_open && floor == i64::MIN && !drops
}

/// Whether a weak handle still names the object at the same address. A freed address may hold another object.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> holders > 0 && same_address,
))]
pub fn same_object(holders: usize, same_address: bool) -> bool {
    holders > 0 && same_address
}

/// Whether the erasures are those that an identity was taken under. `held` is none where there were none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (if held is Some { held == Some(true) } else { none_now }),
))]
pub fn same_erasures(held: Option<bool>, none_now: bool) -> bool {
    match held {
        Some(same) => same,
        None => none_now,
    }
}

/// The cut must cover every put without a staged exception or a per-row mask check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!table_mask && !unit_columns && !(cap matches Some(limit) && limit < through)),
))]
pub(super) fn unmasked_puts(cap: Option<u64>, through: u64, table_mask: bool, unit_columns: bool) -> bool {
    let covered = match cap {
        None => true,
        Some(limit) => through <= limit,
    };
    covered && !table_mask && !unit_columns
}
