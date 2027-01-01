//! Pure control-plane dispatch, maintenance-channel admission, pool-retirement key bounds,
//! receipt-birth reclamation bounds, founder-id, and route-claim decisions carved from `cell::control`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `none_answered` returns the last node's failure rather than `dispatch_unavailable` (when budget remains).
#[cfg_attr(verus_keep_ghost, verus_spec(use_failure =>
    ensures
        use_failure == (has_failure && !budget_expired),
))]
pub fn none_answered_use_failure(has_failure: bool, budget_expired: bool) -> bool {
    has_failure && !budget_expired
}

/// Whether `ControlDispatcher::request_target` may retry a failed dial against a republished address.
#[cfg_attr(verus_keep_ghost, verus_spec(retry =>
    ensures
        retry == (is_dial_failed && !prior_use_unknown),
))]
pub fn dial_retry_changed_address(is_dial_failed: bool, prior_use_unknown: bool) -> bool {
    is_dial_failed && !prior_use_unknown
}

/// Whether a grant-root update advanced the version and should notify data-pool nodes.
#[cfg_attr(verus_keep_ghost, verus_spec(changed =>
    ensures
        changed == (after != before),
))]
pub fn grant_roots_version_changed(before: u64, after: u64) -> bool {
    after != before
}

/// Whether a registered pool member is a live data node at `now_millis`.
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    ensures
        live == (is_node && expires_at_millis > now_millis),
))]
pub fn maintenance_member_live(is_node: bool, expires_at_millis: i64, now_millis: i64) -> bool {
    is_node && expires_at_millis > now_millis
}

/// Whether a dialed maintenance channel peer matches the target node and the permit authorizes writes.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (node_matches && permit_writes),
))]
pub fn maintenance_peer_admitted(node_matches: bool, permit_writes: bool) -> bool {
    node_matches && permit_writes
}

/// Whether a re-read member registration still identifies the same node instance and address.
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == (same_instance && same_addr),
))]
pub fn maintenance_member_unchanged(same_instance: bool, same_addr: bool) -> bool {
    same_instance && same_addr
}

/// Whether a pool-retirement retry key carries a positive issuance timestamp and valid 16..=64 byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (issued_at_millis > 0 && 16 <= key_len && key_len <= 64),
))]
pub fn retire_retry_key_valid(issued_at_millis: i64, key_len: usize) -> bool {
    issued_at_millis > 0 && key_len >= 16 && key_len <= 64
}

/// Whether an operator permit authorizes pool retirement for the target pool.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (target_matches && permit_writes),
))]
pub fn retire_permit_admitted(target_matches: bool, permit_writes: bool) -> bool {
    target_matches && permit_writes
}

/// Clamps a requested receipt-birth sweep page size to `max_page`.
#[cfg_attr(verus_keep_ghost, verus_spec(bound =>
    ensures
        (limit as usize) <= max_page ==> bound == (limit as usize),
        (limit as usize) > max_page ==> bound == max_page,
))]
pub fn reclaim_births_bound(limit: u32, max_page: usize) -> usize {
    let asked = limit as usize;
    if asked <= max_page { asked } else { max_page }
}

/// Whether `reclaim_receipt_births` has a positive page bound and holds matching reclamation leadership.
#[cfg_attr(verus_keep_ghost, verus_spec(can_run =>
    ensures
        can_run == (bound > 0 && leader_matches_authority),
))]
pub fn reclaim_births_can_run(bound: usize, leader_matches_authority: bool) -> bool {
    bound > 0 && leader_matches_authority
}

/// Whether a founder stale-work-bound retry key carries a nonnegative issuance timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (issued_at_millis >= 0),
))]
pub fn founder_retry_stamp_valid(issued_at_millis: i64) -> bool {
    issued_at_millis >= 0
}

/// Whether a 128-bit database UUID is nonzero (not `Uuid::nil()`).
#[cfg_attr(verus_keep_ghost, verus_spec(nonzero =>
    ensures
        nonzero == (hi != 0 || lo != 0),
))]
pub fn database_id_nonzero(hi: u64, lo: u64) -> bool {
    hi != 0 || lo != 0
}

/// Whether `ControlHandler::claim_route` treats the pool name as vacant.
#[cfg_attr(verus_keep_ghost, verus_spec(vacant =>
    ensures
        vacant == (requested_vacant || binding_absent),
))]
pub fn claim_route_vacant(requested_vacant: bool, binding_absent: bool) -> bool {
    requested_vacant || binding_absent
}

/// Whether `ControlHandler::append_routes` admits the peer as a live control member.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (is_control_scope && member_admitted),
))]
pub fn append_routes_peer_admitted(is_control_scope: bool, member_admitted: bool) -> bool {
    is_control_scope && member_admitted
}

/// What Control checks before handing a signed rotation to the desk.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RotationAsk {
    /// It has no statement for this cell.
    Unstated,
    /// Its signatures are too many or too long.
    Oversigned,
    Sends,
}

/// The first fault of a rotation is told, and only one without a fault is sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unstated <==> !stated,
        out is Oversigned <==> stated && !bounded,
        out is Sends <==> stated && bounded,
))]
pub(super) fn rotation_ask(stated: bool, bounded: bool) -> RotationAsk {
    if !stated {
        RotationAsk::Unstated
    } else if !bounded {
        RotationAsk::Oversigned
    } else {
        RotationAsk::Sends
    }
}

/// What a reserved database id says to the create that wants to go on with it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PlacedReservation {
    Held,
    /// This caller reserved the id for another request.
    OtherTerms,
    ByAnother,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ByAnother <==> !owned,
    out is Held <==> owned && same_request && same_bound,
    out is OtherTerms <==> owned && !(same_request && same_bound),
))]
pub(super) fn placed_reservation(owned: bool, same_request: bool, same_bound: bool) -> PlacedReservation {
    if !owned {
        PlacedReservation::ByAnother
    } else if same_request && same_bound {
        PlacedReservation::Held
    } else {
        PlacedReservation::OtherTerms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_reservation_of_another_caller_leaves_the_order_unrecorded() {
        assert!(matches!(placed_reservation(true, true, true), PlacedReservation::Held));
        assert!(matches!(placed_reservation(true, false, true), PlacedReservation::OtherTerms));
        assert!(matches!(placed_reservation(true, true, false), PlacedReservation::OtherTerms));
        assert!(matches!(placed_reservation(false, true, true), PlacedReservation::ByAnother));
    }
}
