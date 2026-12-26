//! Pure decisions for the shape of an append: names, digests, events and binding intents.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn within(count: int, limit: int) -> bool { 0 < count && count <= limit }
pub(crate) open spec fn named_event(bytes: Seq<u8>) -> bool {
    bytes.len() == 16 && exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
}
pub(crate) open spec fn compatible(must_exist: bool, descendant: bool, attach_only: bool) -> bool {
    if attach_only { descendant && !must_exist } else { !(must_exist && descendant) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == 32,
))]
pub(super) fn permit_digest(length: usize) -> bool {
    length == 32
}

/// Whether bytes name an event: sixteen, and not all zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named_event(bytes@),
))]
pub(super) fn event_named(bytes: &[u8]) -> bool {
    if bytes.len() != 16 {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes.len(),
            bytes.len() == 16,
            forall|j: int| 0 <= j < i ==> #[trigger] bytes@[j] == 0,
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length <= limit && valid_role),
))]
pub(super) fn deadline_address(length: usize, limit: usize, valid_role: bool) -> bool {
    length <= limit && valid_role
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left && right),
))]
pub(super) fn both(left: bool, right: bool) -> bool {
    left && right
}

/// Whether an erase names a unit, of any generation or of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(units == 0 && generation_units == 0),
))]
pub(super) fn names_unit(units: usize, generation_units: usize) -> bool {
    units > 0 || generation_units > 0
}

/// Whether the fields of a binding state one intent. An attach names its descendant, and an existing binding names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == compatible(must_exist, descendant, attach_only),
))]
pub(super) fn intent_compatible(must_exist: bool, descendant: bool, attach_only: bool) -> bool {
    !((must_exist && descendant) || (attach_only && !descendant) || (must_exist && attach_only))
}

/// Whether a list or name holds something and no more than its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within(count as int, limit as int),
))]
pub(super) fn counted_within(count: usize, limit: usize) -> bool {
    count > 0 && count <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> units <= limit,
))]
pub(super) fn units_fit(units: usize, limit: usize) -> bool {
    units <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= limit,
))]
pub(super) fn operation_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}
