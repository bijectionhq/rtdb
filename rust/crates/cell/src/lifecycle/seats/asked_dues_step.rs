//! Evidence for a remote pool's right to request dues.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum FamilyCheck { Reject, Inspect }

pub(crate) enum Review {
    Family(bool),
    WithoutBirth(Option<bool>),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn ended(own: bool, terminal: bool) -> bool {
    own && terminal
}

pub(crate) open spec fn gone(birth_after_local_end: Option<bool>) -> bool {
    birth_after_local_end == Some(false)
}

pub(crate) open spec fn may_review(evidence: Review) -> bool {
    match evidence {
        Review::Family(same) => same,
        Review::WithoutBirth(head) => head == Some(true),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> asker != database,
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (moved || attached),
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
    ensures out <==> first == second,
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
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (attaching || attached),
))]
pub(crate) fn attachment(attaching: bool, attached: bool) -> bool {
    attaching || attached
}
