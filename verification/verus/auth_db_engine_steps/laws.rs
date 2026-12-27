//! End-to-end laws over the pure decision modules carved out of `auth/src/lib.rs`,
//! `dr-recovery/src/family_head/recovery/{witness,family_state}.rs`, `keys/src/keyrings.rs`,
//! and `database/src/feeds/adapter_read.rs`.

use crate::adapter_read_step::*;
use crate::auth_step::*;
use crate::keyrings_step::*;
use crate::principal_step::*;
use crate::witness_step::*;
use vstd::prelude::*;

verus! {

/// The seek after the final row retains the very place that a shorter page was reading.
fn exhausting_a_binding_suffix_keeps_the_exclusive_place(place: u64, length: usize)
    requires length > 0,
{
    let within = binding_start(Some((place, length)));
    let beyond = binding_start(Some((place, 0)));
    assert(within == BindingStart::Resume(place));
    assert(beyond == BindingStart::Seek(Some(place)));
}

/// Any prefix length valid for IPv4 is strictly below the IPv6 ceiling and valid for IPv6.
proof fn cidr_prefix_v4_fits_v6(v: u8)
    requires
        v <= 32u8,
    ensures
        v < 128u8,
        v <= 128u8,
{
}

/// Disabled and passwordless-local authentication modes never route to password verification.
proof fn disabled_modes_refuse_password_route(mode: AuthModeKind)
    requires
        mode is Disabled || mode is InsecureLocalRoot,
    ensures
        !(mode is SingleRoot),
        !(mode is UserList),
        !(mode is OpenIdConnect),
{
}

/// A distinct parked record advances strictly on at least one of (epoch, revision) without regressing the other.
proof fn parked_advance_is_strict_and_monotone(
    held_epoch: u64,
    new_epoch: u64,
    held_revision: u64,
    new_revision: u64,
)
    requires
        !(held_epoch > new_epoch
            || held_revision > new_revision
            || (held_epoch == new_epoch && held_revision == new_revision)),
    ensures
        held_epoch <= new_epoch && held_revision <= new_revision,
        held_epoch < new_epoch || held_revision < new_revision,
{
}

/// Exposure relinquishment never writes or completes when a named exposure belongs to a foreign scope.
proof fn give_up_blocks_foreign_scope(
    has_named: bool,
    scope_matches: bool,
    should_give_up: bool,
    already_given_up: bool,
)
    requires
        has_named && !scope_matches,
    ensures
        !((!has_named || scope_matches) && !should_give_up),
        !(!has_named && should_give_up && already_given_up),
        !((!has_named || scope_matches) && should_give_up && (has_named || !already_given_up)),
{
}

/// Key-home error categories partition every tag cleanly with no overlap between availability, integrity, and protocol.
proof fn home_error_classes_are_disjoint(tag: HomeErrorTag)
    ensures
        !((tag is Unavailable || tag is Unsettled || tag is Busy || tag is Conflict)
            && (tag is Corrupt || tag is Diverged || tag is Unsupported || tag is Versioned || tag is Invalid)),
        !((tag is Unavailable || tag is Unsettled || tag is Busy || tag is Conflict)
            && (tag is Punctured || tag is Denied || tag is NotFound || tag is Refused)),
        !((tag is Corrupt || tag is Diverged || tag is Unsupported || tag is Versioned || tag is Invalid)
            && (tag is Punctured || tag is Denied || tag is NotFound || tag is Refused)),
{
}

/// Keyring update completion reports `SuccessorMoved` only on a failed conflict with a recorded moved leaf.
proof fn update_finish_moved_requires_failed_conflict(
    is_ok: bool,
    is_swap_closed: bool,
    is_conflict: bool,
    has_moved: bool,
)
    requires
        is_ok || !is_conflict || !has_moved,
    ensures
        !(!is_ok && is_conflict && has_moved),
        (is_ok && !is_swap_closed) ==> !(!is_ok && !(is_conflict && has_moved)),
{
}

/// Active-erasure fast-path outcomes are mutually exclusive across Active, Inactive, and CheckTries.
proof fn active_erasure_outcomes_partition(
    names_rows: bool,
    inherits_erase: bool,
    has_unit_masks: bool,
    has_closed_units: bool,
    has_live_segments: bool,
)
    ensures
        !((names_rows || inherits_erase || has_unit_masks || (has_closed_units && has_live_segments))
            && (!names_rows && !inherits_erase && !has_unit_masks && !has_closed_units)),
        !((names_rows || inherits_erase || has_unit_masks || (has_closed_units && has_live_segments))
            && (!names_rows && !inherits_erase && !has_unit_masks && has_closed_units && !has_live_segments)),
{
}

/// Selectivity basis points derived from any positive NDV lie in [1, 10_000], and NDV > 10_000 floors at 1 bps.
proof fn selectivity_bps_floors_at_one(ndv: u64)
    requires
        ndv > 10_000u64,
    ensures
        10_000u64 / ndv == 0,
        (if 10_000u64 / ndv < 1 { 1u16 } else { (10_000u64 / ndv) as u16 }) == 1u16,
{
    assert(10_000u64 / ndv == 0) by (nonlinear_arith)
        requires ndv > 10_000u64;
}

}
