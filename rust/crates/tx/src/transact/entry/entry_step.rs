//! Pure Verus-verified transaction metadata, owner-section admission, custody-edep,
//! and entry-framing decisions for `tx/src/transact/entry.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of disallowed top-level sections on an entry before decoding `TxBatch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EntrySectionGate {
    Ok,
    InvalidRecord,
    ExtensionUnsupported,
}

/// Whether `Metadata` has neither stored edits nor transient generation-floor raises.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (!has_stored_edits && !has_generation_floors),
))]
pub fn metadata_is_empty(has_stored_edits: bool, has_generation_floors: bool) -> bool {
    !has_stored_edits && !has_generation_floors
}

/// Whether `Metadata` carries any stored owner-section edit.
#[cfg_attr(verus_keep_ghost, verus_spec(has =>
    ensures
        has == (has_non_staging || has_staging || has_custody_edep),
))]
pub fn metadata_has_stored_edits(
    has_non_staging: bool,
    has_staging: bool,
    has_custody_edep: bool,
) -> bool {
    has_non_staging || has_staging || has_custody_edep
}

/// Whether `Metadata` carries any stored non-staging edit.
#[cfg_attr(verus_keep_ghost, verus_spec(has =>
    ensures
        has == (!defines_empty || has_hold || has_fence || has_globals || has_series || has_counter),
))]
pub fn metadata_has_non_staging(
    defines_empty: bool,
    has_hold: bool,
    has_fence: bool,
    has_globals: bool,
    has_series: bool,
    has_counter: bool,
) -> bool {
    !defines_empty || has_hold || has_fence || has_globals || has_series || has_counter
}

/// Whether a transaction's effects or instant-series edits carry custody-edep coverage.
#[cfg_attr(verus_keep_ghost, verus_spec(applicable =>
    ensures
        applicable == (writes_edep || !instant_edits_empty),
))]
pub fn custody_edep_applicable(writes_edep: bool, instant_edits_empty: bool) -> bool {
    writes_edep || !instant_edits_empty
}

/// Whether `InstantSeriesDelta` is non-empty (has registrations or sample edits).
#[cfg_attr(verus_keep_ghost, verus_spec(non_empty =>
    ensures
        non_empty == (!registrations_empty || !edits_empty),
))]
pub fn instant_series_delta_non_empty(registrations_empty: bool, edits_empty: bool) -> bool {
    !registrations_empty || !edits_empty
}

/// Whether local erased-unit marker puts are admitted (only inside an adapter-framed erase).
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (has_adapter_frame || !has_marker_put),
))]
pub fn marker_put_admitted(has_adapter_frame: bool, has_marker_put: bool) -> bool {
    has_adapter_frame || !has_marker_put
}

/// Whether `Effect::FamilyErase` is admitted (only in a family-erase resolution record).
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (!has_family_erase || is_family_erase_resolution),
))]
pub fn family_erase_admitted(has_family_erase: bool, is_family_erase_resolution: bool) -> bool {
    !has_family_erase || is_family_erase_resolution
}

/// Whether the `Effect::HeldCopies` step sequence is admitted for this record kind.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        (step_count == 0) ==> admitted,
        (step_count > 0 && is_single_finished) ==> (admitted == (has_adapter_frame && !closed_empty)),
        (step_count > 0 && !is_single_finished) ==> (admitted == is_held_copies_record),
))]
pub fn held_copies_steps_admitted(
    step_count: usize,
    is_single_finished: bool,
    has_adapter_frame: bool,
    closed_empty: bool,
    is_held_copies_record: bool,
) -> bool {
    if step_count == 0 {
        true
    } else if is_single_finished {
        has_adapter_frame && !closed_empty
    } else {
        is_held_copies_record
    }
}

/// Whether `Effect::RowsOwed` count is admitted (`0`, or `1` on an adapter frame that closes a unit).
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        (owed_count == 0) ==> admitted,
        (owed_count == 1) ==> (admitted == (has_adapter_frame && !closed_empty)),
        (owed_count > 1) ==> !admitted,
))]
pub fn rows_owed_admitted(
    owed_count: usize,
    has_adapter_frame: bool,
    closed_empty: bool,
) -> bool {
    if owed_count == 0 {
        true
    } else if owed_count == 1 {
        has_adapter_frame && !closed_empty
    } else {
        false
    }
}

/// Whether a `CustodyEdep` section is valid on this transaction record.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        !has_edep ==> valid,
        has_edep ==> (valid == ((writes_edep || !instant_edits_empty) && !is_refused && (has_adapter_frame || own_order))),
))]
pub fn custody_edep_valid(
    has_edep: bool,
    writes_edep: bool,
    instant_edits_empty: bool,
    is_refused: bool,
    has_adapter_frame: bool,
    own_order: bool,
) -> bool {
    if !has_edep {
        true
    } else {
        (writes_edep || !instant_edits_empty) && !is_refused && (has_adapter_frame || own_order)
    }
}

/// Gates forbidden top-level entry sections (`GenerationFloorSection`, `AnchorAttempts`) in priority order.
#[cfg_attr(verus_keep_ghost, verus_spec(gate =>
    ensures
        has_gen_floor ==> (gate is InvalidRecord),
        (!has_gen_floor && has_anchor_attempts) ==> (gate is ExtensionUnsupported),
        (!has_gen_floor && !has_anchor_attempts) ==> (gate is Ok),
))]
pub fn entry_section_gate(has_gen_floor: bool, has_anchor_attempts: bool) -> EntrySectionGate {
    if has_gen_floor {
        EntrySectionGate::InvalidRecord
    } else if has_anchor_attempts {
        EntrySectionGate::ExtensionUnsupported
    } else {
        EntrySectionGate::Ok
    }
}

/// Whether an entry lacking `TxBatch` illegally carries an orphaned transaction qualifier section.
#[cfg_attr(verus_keep_ghost, verus_spec(orphan =>
    ensures
        orphan == ((has_edep && !has_restored && !has_edep_restore)
            || has_series || has_counter || has_admission || has_binding),
))]
pub fn orphan_qualifier_without_batch(
    has_edep: bool,
    has_restored: bool,
    has_edep_restore: bool,
    has_series: bool,
    has_counter: bool,
    has_admission: bool,
    has_binding: bool,
) -> bool {
    (has_edep && !has_restored && !has_edep_restore)
        || has_series
        || has_counter
        || has_admission
        || has_binding
}

/// Only the home owner may apply its counter edit through transaction metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        edit is None ==> out == Ok::<Option<T>, ()>(None),
        edit matches Some((owner, value)) ==> out == if owner == home { Ok(Some(value)) } else { Err(()) },
))]
pub(super) fn home_counter<T>(edit: Option<(u32, T)>, home: u32) -> Result<Option<T>, ()> {
    match edit {
        None => Ok(None),
        Some((owner, value)) if owner == home => Ok(Some(value)),
        Some(_) => Err(()),
    }
}

/// An application fingerprint excludes a trust-only batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (authority && !fingerprint),
))]
pub fn trust_carrier(authority: bool, fingerprint: bool) -> bool {
    authority && !fingerprint
}
