//! Pure verified framing, genesis, erasure-boundary, and WAL codec decision steps
//! carved from `tx/src/log_entry.rs`.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An extension carries the sealed flag until its own decoder checks it.
/// For a local record the flag must agree with the decoded sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (observed is None || observed == Some(sealed)),
        out matches Some(masking) ==> masking == sealed,
))]
pub(crate) fn checked_masking(sealed: bool, observed: Option<bool>) -> Option<bool> {
    match observed {
        Some(flag) if flag != sealed => None,
        _ => Some(sealed),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!batch && !record && !structural),
))]
pub(crate) fn beyond_erasure(batch: bool, record: bool, structural: bool) -> bool {
    batch || record || structural
}

/// A bound-table change can be a deletion. Every other derived write must be a put.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!bound && (!put || !derived_table)),
))]
pub(crate) fn erasure_write(bound: bool, put: bool, derived_table: bool) -> bool {
    bound || (put && derived_table)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!tainted || !erased_model),
))]
pub(crate) fn removed_model_taint(tainted: bool, erased_model: bool) -> bool {
    tainted && erased_model
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!commits || derived),
))]
pub(crate) fn independent_commit(commits: bool, derived: bool) -> bool {
    commits && !derived
}

/// An empty loss starts a fresh line with no inherited fork point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_birth && no_point && at == 1),
))]
pub(crate) fn empty_loss_origin(same_birth: bool, no_point: bool, at: u64) -> bool {
    same_birth && no_point && at == 1
}

/// Neither a valid carrier nor a matching commitment is sufficient alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!carrier || !commitment),
))]
pub(crate) fn header_agreement(carrier: bool, commitment: bool) -> bool {
    carrier && commitment
}

/// Encoding route for `WalBatchCodec::encode_table_batch_default`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WalCompactRoute {
    RegisteredRef,
    RegisteredDefStream,
    UnregisteredStream,
}

/// Which fences the masks of a transaction can meet.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HoldMask<T> {
    Clean,
    Unbound,
    Removal(T),
    Family,
}

/// A family names every masked unit.
/// Otherwise the first removed preparation narrows an unbound erase to its own unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Family) <==> (prior is Family || next is Family),
        (out is Clean) <==> (prior is Clean && next is Clean),
        (out is Unbound) <==> ((prior is Unbound || next is Unbound)
            && !(prior is Family || next is Family || prior is Removal || next is Removal)),
        prior matches HoldMask::Removal(unit) ==> (next is Family || out == HoldMask::Removal(unit)),
        next matches HoldMask::Removal(unit) ==> (prior is Family || prior is Removal || out == HoldMask::Removal(unit)),
))]
pub(crate) fn hold_mask<T>(prior: HoldMask<T>, next: HoldMask<T>) -> HoldMask<T> {
    match (prior, next) {
        (HoldMask::Family, _) | (_, HoldMask::Family) => HoldMask::Family,
        (HoldMask::Removal(unit), _) => HoldMask::Removal(unit),
        (_, HoldMask::Removal(unit)) => HoldMask::Removal(unit),
        (HoldMask::Unbound, _) | (_, HoldMask::Unbound) => HoldMask::Unbound,
        (HoldMask::Clean, HoldMask::Clean) => HoldMask::Clean,
    }
}

/// Checks created and empty-loss genesis constraints (database match, LSN 1, non-nil DB, nonzero epoch).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            db_matches
            && (!is_created || (lsn == 1 && !db_is_nil && epoch > 0))
            && (!is_empty_loss || lsn == 1)
        ),
))]
pub fn genesis_birth_fields_valid(
    db_matches: bool,
    is_created: bool,
    lsn: u64,
    db_is_nil: bool,
    epoch: u64,
    is_empty_loss: bool,
) -> bool {
    db_matches
        && (!is_created || (lsn == 1 && !db_is_nil && epoch > 0))
        && (!is_empty_loss || lsn == 1)
}

/// A control stream frame must carry a placement-control extension operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!is_control_stream || is_extension_body),
))]
pub fn control_stream_body_admitted(is_control_stream: bool, is_extension_body: bool) -> bool {
    !is_control_stream || is_extension_body
}

/// Precomputed continuing hints apply only to a beacon without masking sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_hints && is_beacon && !masks_older_cuts),
))]
pub fn can_use_continuing_hints(
    has_hints: bool,
    is_beacon: bool,
    masks_older_cuts: bool,
) -> bool {
    has_hints && is_beacon && !masks_older_cuts
}

/// An idle beacon may only encode a `Beacon` with empty sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_beacon && sections_empty),
))]
pub fn idle_beacon_encode_valid(is_beacon: bool, sections_empty: bool) -> bool {
    is_beacon && sections_empty
}

/// Checks an idle witness header against its decoded beacon, sections, and folded witness samples.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_beacon && sections_empty && last_through_matches && max_lower_matches),
))]
pub fn idle_witness_valid(
    is_beacon: bool,
    sections_empty: bool,
    last_through_matches: bool,
    max_lower_matches: bool,
) -> bool {
    is_beacon && sections_empty && last_through_matches && max_lower_matches
}

/// Checks a `Birth::Created` genesis header against the database, LSN, epoch, and aligned version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (db_matches && !db_is_nil && epoch_matches && epoch > 0 && lsn == 1 && version == 1),
))]
pub fn created_birth_matches(
    db_matches: bool,
    db_is_nil: bool,
    epoch_matches: bool,
    epoch: u64,
    lsn: u64,
    version: u64,
) -> bool {
    db_matches && !db_is_nil && epoch_matches && epoch > 0 && lsn == 1 && version == 1
}

/// A Beacon continuing record may carry neither an extension operation nor a reservation section.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_operation && !has_reservation),
))]
pub fn beacon_sections_allowed(has_operation: bool, has_reservation: bool) -> bool {
    !has_operation && !has_reservation
}

/// A critical extension operation must be the sole section in its continuing frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (section_count == 1),
))]
pub fn extension_singleton_valid(section_count: usize) -> bool {
    section_count == 1
}

/// Generation floor metadata commits beyond erasure when no decoded submission accompanies it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_generation_floors && !has_submission),
))]
pub fn tx_generation_floors_commit_beyond(
    has_generation_floors: bool,
    has_submission: bool,
) -> bool {
    has_generation_floors && !has_submission
}

/// Whether a transaction's effects require inspecting erasure-derived tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (any_effect_commits_beyond && !is_router_retirement),
))]
pub fn tx_effects_need_erasure_check(
    any_effect_commits_beyond: bool,
    is_router_retirement: bool,
) -> bool {
    any_effect_commits_beyond && !is_router_retirement
}

/// Older servers count every reservation record and every non-application staging edit as beyond erasure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_reservation || has_non_app_staging),
))]
pub fn older_server_commits_beyond_erasure(
    is_reservation: bool,
    has_non_app_staging: bool,
) -> bool {
    is_reservation || has_non_app_staging
}

/// An `EraseVersions` effect erases stored versions iff its version list is nonempty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_erase_versions && !versions_empty),
))]
pub fn erase_versions_nonempty(is_erase_versions: bool, versions_empty: bool) -> bool {
    is_erase_versions && !versions_empty
}

/// Selects the compact WAL encoding path from schema registration and per-segment emission state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RegisteredRef <==> (has_registered && already_emitted),
        out is RegisteredDefStream <==> (has_registered && !already_emitted),
        out is UnregisteredStream <==> !has_registered,
))]
pub fn wal_compact_route(has_registered: bool, already_emitted: bool) -> WalCompactRoute {
    if has_registered {
        if already_emitted {
            WalCompactRoute::RegisteredRef
        } else {
            WalCompactRoute::RegisteredDefStream
        }
    } else {
        WalCompactRoute::UnregisteredStream
    }
}
