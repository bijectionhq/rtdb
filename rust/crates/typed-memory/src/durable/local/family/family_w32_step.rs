//! What a family directory decides about the length of an image, the binding of a new directory and the end of a reservation.
//!
//! `verification/verus/w32_c03_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the discard of a fork finds under its identity.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Discarding {
    /// A copy that nobody attached. It goes with its reservation.
    Born,
    /// An attached copy. It won the race and stays.
    Attached,
    /// No copy that the discard could take.
    Unborn,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A checkpoint is its digest and its records. Before the first image there is neither.
pub open spec fn stored(digest: int, records: Option<usize>) -> int {
    match records { Some(records) => digest + records, None => 0 }
}

pub(super) open spec fn found(held: bool, reserved: bool, attached: bool) -> Discarding {
    if held && reserved { Discarding::Born } else if held && attached { Discarding::Attached } else { Discarding::Unborn }
}

}

/// The bytes that a checkpoint takes. A length that this machine cannot count is the greatest one, which no segment holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stored(digest as int, records) <= usize::MAX ==> out == stored(digest as int, records),
    stored(digest as int, records) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn checkpoint_bytes(digest: usize, records: Option<usize>) -> usize {
    match records {
        Some(records) => if records <= usize::MAX - digest { digest + records } else { usize::MAX },
        None => 0,
    }
}

/// Whether nothing of a family belongs to a directory yet: neither its membership, its projection nor a member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (families && projection && members)))]
pub(super) fn is_unbound(families: bool, projection: bool, members: bool) -> bool {
    families && projection && members
}

/// `held` says that the family keeps a copy under the identity, and the other two which route it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == found(held, reserved, attached)))]
pub(super) fn discarding(held: bool, reserved: bool, attached: bool) -> Discarding {
    if !held {
        Discarding::Unborn
    } else if reserved {
        Discarding::Born
    } else if attached {
        Discarding::Attached
    } else {
        Discarding::Unborn
    }
}

/// Whether the copy of a fork goes with its reservation. `closed` is none where the reservation is still open, and else says
/// whether the fork was born.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> closed == Some(true)))]
pub(super) fn drops_copy(closed: Option<bool>) -> bool {
    match closed {
        Some(born) => born,
        None => false,
    }
}

/// Whether a turn writes a new base instead of a record behind the last one: keys or contents went, or an erase waits for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (discards || removals)))]
pub(super) fn writes_base(discards: bool, removals: bool) -> bool {
    discards || removals
}
