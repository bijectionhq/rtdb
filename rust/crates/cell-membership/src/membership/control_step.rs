//! When a Control registration is live, and when two observations are of one registration.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn seat(tag: bool, instance: bool, addr: bool) -> bool {
    tag && instance && addr
}
}

/// Whether a lease still runs. It is over at the instant that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(expires_at <= now),
))]
pub(crate) fn is_live(now: i64, expires_at: i64) -> bool {
    now < expires_at
}

/// Whether two rosters hold the same seat, though something else in them changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seat(same_tag, same_instance, same_addr),
))]
pub(crate) fn is_same_seat(same_tag: bool, same_instance: bool, same_addr: bool) -> bool {
    same_tag && same_instance && same_addr
}

/// Whether a member was observed under one registration: in one revision of the roster, or on the same seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_node && (same_revision || same_seat)),
))]
pub(crate) fn is_same_registration(same_node: bool, same_revision: bool, same_seat: bool) -> bool {
    same_node && (same_revision || same_seat)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_revision == Some(true)),
))]
pub(crate) fn roster_stands(same_revision: Option<bool>) -> bool {
    matches!(same_revision, Some(true))
}
