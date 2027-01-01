//! Pure Verus-verified transaction metadata, owner-section admission,
//! and entry-framing decisions for `tx/src/transact/entry.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of disallowed top-level sections on an entry before decoding `TxBatch`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntrySectionGate {
    Ok,
    ExtensionUnsupported,
}

/// Whether `Metadata` carries any stored owner-section edit.
#[cfg_attr(verus_keep_ghost, verus_spec(has =>
    ensures
        has == (has_non_staging || has_staging),
))]
pub fn metadata_has_stored_edits(
    has_non_staging: bool,
    has_staging: bool,
) -> bool {
    has_non_staging || has_staging
}

/// Whether `Metadata` carries any stored non-staging edit.
#[cfg_attr(verus_keep_ghost, verus_spec(has =>
    ensures
        has == (!defines_empty || has_hold || has_globals || has_series || has_counter),
))]
pub fn metadata_has_non_staging(
    defines_empty: bool,
    has_hold: bool,
    has_globals: bool,
    has_series: bool,
    has_counter: bool,
) -> bool {
    !defines_empty || has_hold || has_globals || has_series || has_counter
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

#[cfg_attr(verus_keep_ghost, verus_spec(gate =>
    ensures
        (has_anchor_attempts) ==> (gate is ExtensionUnsupported),
        (!has_anchor_attempts) ==> (gate is Ok),
))]
pub fn entry_section_gate(has_anchor_attempts: bool) -> EntrySectionGate {
    if has_anchor_attempts {
        EntrySectionGate::ExtensionUnsupported
    } else {
        EntrySectionGate::Ok
    }
}

/// Whether an entry lacking `TxBatch` illegally carries an orphaned transaction qualifier section.
#[cfg_attr(verus_keep_ghost, verus_spec(orphan =>
    ensures
        orphan == (has_series || has_counter || has_binding),
))]
pub fn orphan_qualifier_without_batch(
    has_series: bool,
    has_counter: bool,
    has_binding: bool,
) -> bool {
    has_series || has_counter || has_binding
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

/// A write without global edits leaves the previously collected section intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { previous } else { Some(changes) },
))]
pub(super) fn globals_after<T>(previous: Option<T>, count: usize, changes: T) -> Option<T> {
    if count > 0 { Some(changes) } else { previous }
}

/// Only a nonempty definition list carries a floor, and it keeps its original order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if defines@.len() == 0 { None } else { Some((floor, defines)) },
))]
pub(super) fn definitions_at<F, T>(floor: F, defines: Vec<T>) -> Option<(F, Vec<T>)> {
    if defines.is_empty() { None } else { Some((floor, defines)) }
}

/// A carried payload cannot supply a history floor of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if floor == minimum { Ok(defines) } else { Err(()) },
))]
pub(super) fn carried_definitions<T>(floor: i64, minimum: i64, defines: T) -> Result<T, ()> {
    if floor != minimum { Err(()) } else { Ok(defines) }
}

/// The caller checks the series cut before asking whether the receipt can carry its qualifiers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((series ==> (framed && !refused)) && (bound ==> recorded)),
))]
pub(super) fn qualifiers_admitted(series: bool, framed: bool, refused: bool, bound: bool, recorded: bool) -> bool {
    (!series || (framed && !refused)) && (!bound || recorded)
}

/// Refusals carry no application events. Instant edits suffice without inspecting the rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (!refused && !instant) ==> call_requires(rows, ()),
    ensures
        refused ==> !out,
        !refused && instant ==> out,
        !refused && !instant ==> call_ensures(rows, (), out),
))]
pub(super) fn application_events<F: FnOnce() -> bool>(refused: bool, instant: bool, rows: F) -> bool {
    if refused { return false; }
    if instant { return true; }
    rows()
}

/// Closing units must reduce the charge and install a new release ledger without a decision time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (!timed && after < before && ledger && changed) ==> call_requires(closes, ()),
    ensures
        timed || after >= before || !ledger || !changed ==> !out,
        !timed && after < before && ledger && changed ==> call_ensures(closes, (), out),
))]
pub(super) fn erasure_release<F: FnOnce() -> bool>(
    timed: bool, before: u64, after: u64, ledger: bool, changed: bool, closes: F,
) -> bool {
    if timed || after >= before || !ledger || !changed { return false; }
    closes()
}

/// A restore is its own entry and cannot be combined with either batch kind.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BatchRoute {
    InvalidRestore,
    Trust,
    Application,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is InvalidRestore) <==> restored,
        (out is Trust) <==> (!restored && trust),
        (out is Application) <==> (!restored && !trust),
))]
pub(super) fn batch_route(restored: bool, trust: bool) -> BatchRoute {
    if restored { BatchRoute::InvalidRestore }
    else if trust { BatchRoute::Trust }
    else { BatchRoute::Application }
}

/// Only an unsupported extension keeps its specific decoding error across the payload boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if unsupported { Some(error) } else { None },
))]
pub(super) fn carried_error<E>(unsupported: bool, error: E) -> Option<E> {
    if unsupported { Some(error) } else { None }
}

/// A decoded trust edit stands only when its singleton encoding accounts for the complete entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if singleton_matches { Ok(edit) } else { Err(()) },
))]
pub(super) fn canonical_trust<T>(singleton_matches: bool, edit: T) -> Result<T, ()> {
    if singleton_matches { Ok(edit) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!stored && !erase && !writes && !routed),
))]
pub(super) fn only_addresses(stored: bool, erase: bool, writes: bool, routed: bool) -> bool {
    !(stored || erase || writes || routed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (addresses || !plain),
))]
pub(super) fn share_sections(addresses: bool, plain: bool) -> bool {
    addresses || !plain
}

/// Signed row addresses stand where replay left no copy among the staged sections and the head folded the same ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!staged && folded),
))]
pub(super) fn addresses_folded(staged: bool, folded: bool) -> bool {
    !staged && folded
}

/// A logged hold step is the staged edit: decided at one time, over one history floor, by one command.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (observed.0 == observed.1 && floor.0 == floor.1 && command),
))]
pub(super) fn same_hold_step(observed: (i64, i64), floor: (i64, i64), command: bool) -> bool {
    observed.0 == observed.1 && floor.0 == floor.1 && command
}

/// A hold in the log or in the staged sections alone disagrees, whatever was compared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        logged != staged ==> !out,
        !logged && !staged ==> out,
        logged && staged ==> out == same,
))]
pub(super) fn hold_agrees(logged: bool, staged: bool, same: bool) -> bool {
    if logged && staged { same } else { logged == staged }
}

/// Staged sections agree with the logged metadata only where every owner section does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (defines && hold && staging && globals && series && counter),
))]
pub(super) fn metadata_agrees(
    defines: bool, hold: bool, staging: bool, globals: bool, series: bool, counter: bool,
) -> bool {
    defines && hold && staging && globals && series && counter
}

#[cfg(test)]
mod agreement_tests {
    use super::*;

    #[test]
    fn signed_addresses_need_the_folded_copy_and_no_staged_one() {
        assert!(addresses_folded(false, true));
        assert!(!addresses_folded(true, true));
        assert!(!addresses_folded(false, false));
    }

    #[test]
    fn a_hold_on_one_side_never_agrees() {
        assert!(hold_agrees(false, false, false));
        assert!(hold_agrees(true, true, true));
        assert!(!hold_agrees(true, true, false));
        assert!(!hold_agrees(true, false, true));
        assert!(!hold_agrees(false, true, true));
    }

    #[test]
    fn a_hold_step_binds_its_time_floor_and_command() {
        assert!(same_hold_step((4, 4), (2, 2), true));
        assert!(!same_hold_step((4, 5), (2, 2), true));
        assert!(!same_hold_step((4, 4), (2, 3), true));
        assert!(!same_hold_step((4, 4), (2, 2), false));
    }

    #[test]
    fn one_differing_section_breaks_the_agreement() {
        for differs in 0..6 {
            let same = |section| section != differs;
            assert!(!metadata_agrees(same(0), same(1), same(2), same(3), same(4), same(5)));
        }
        assert!(metadata_agrees(true, true, true, true, true, true));
    }
}
