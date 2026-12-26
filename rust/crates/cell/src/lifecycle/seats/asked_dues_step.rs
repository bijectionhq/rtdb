//! Evidence for a remote pool's right to request dues.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FamilyCheck { Reject, Inspect }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: asked_dues
pub(crate) enum Kinship {
    Disposed,
    Compared(bool),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: asked_dues
pub(crate) enum Review {
    Covered,
    Family(bool),
    WithoutBirth(Option<bool>),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: asked_dues = RTDB.Erase.AskedDues.otherDatabase
pub(crate) open spec fn relative_spec(left: nat, right: nat) -> bool {
    left != right
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.sharedFounder
pub(crate) open spec fn same_founder_spec(left: nat, right: nat) -> bool {
    left == right
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.forkHandoff
pub(crate) open spec fn attachment_spec(pending: bool, complete: bool) -> bool {
    pending || complete
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.leftPool
pub(crate) open spec fn departure_spec(route: bool, fork: bool) -> bool {
    route || fork
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.remoteRequest
pub(crate) open spec fn remote_request_spec(own_pool: bool, works: usize, limit: usize) -> bool {
    !own_pool && 0 < works && works <= limit
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.localEnd
pub(crate) open spec fn ended(own: bool, terminal: bool) -> bool {
    own && terminal
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.selfEnd
pub(crate) open spec fn self_end_spec(unrouted_end: Option<bool>) -> bool {
    match unrouted_end {
        None => false,
        Some(observed) => observed,
    }
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.familyPermits
pub(crate) open spec fn relative_permitted_spec(kinship: Kinship) -> bool {
    match kinship {
        Kinship::Disposed => true,
        Kinship::Compared(same) => same,
    }
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.disposed
pub(crate) open spec fn gone(birth_after_local_end: Option<bool>) -> bool {
    match birth_after_local_end {
        Some(present) => !present,
        None => false,
    }
}

// lean-link: asked_dues = RTDB.Erase.AskedDues.mayReview
pub(crate) open spec fn may_review(evidence: Review) -> bool {
    match evidence {
        Review::Covered => true,
        Review::Family(same) => same,
        Review::WithoutBirth(head) => match head {
            Some(terminal) => terminal,
            None => false,
        },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remote_request_spec(own_pool, works, limit),
))]
pub(crate) fn remote_request(own_pool: bool, works: usize, limit: usize) -> bool {
    !(works == 0 || works > limit || own_pool)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> relative_spec(asker as nat, database as nat),
))]
pub(crate) fn relative(asker: u128, database: u128) -> bool {
    asker != database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Inspect <==> held,
))]
pub(crate) fn family_check(held: bool) -> FamilyCheck {
    if held { FamilyCheck::Inspect } else { FamilyCheck::Reject }
}

/// A routed database has no observation that can replace the departure check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == self_end_spec(unrouted_end),
))]
pub(crate) fn self_end(unrouted_end: Option<bool>) -> bool {
    matches!(unrouted_end, Some(true))
}

/// A disposed database has no birth left to compare and owes no dues.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == relative_permitted_spec(kinship),
))]
pub(crate) fn relative_permitted(kinship: Kinship) -> bool {
    match kinship {
        Kinship::Compared(related) => related,
        Kinship::Disposed => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> departure_spec(moved, attached),
))]
pub(crate) fn departure(moved: bool, attached: bool) -> bool {
    moved || attached
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ended(own, terminal),
))]
pub(crate) fn local_end(own: bool, terminal: bool) -> bool {
    terminal && own
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> gone(birth_after_local_end),
))]
pub(crate) fn disposed(birth_after_local_end: Option<bool>) -> bool {
    matches!(birth_after_local_end, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_founder_spec(first as nat, second as nat),
))]
pub(crate) fn same_founder(first: u128, second: u128) -> bool {
    first == second
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> may_review(evidence),
))]
pub(crate) fn reviewable(evidence: Review) -> bool {
    match evidence {
        Review::Family(same) => same,
        Review::WithoutBirth(head) => matches!(head, Some(true)),
        Review::Covered => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> attachment_spec(attaching, attached),
))]
pub(crate) fn attachment(attaching: bool, attached: bool) -> bool {
    attaching || attached
}
