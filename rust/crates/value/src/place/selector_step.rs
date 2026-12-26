//! Selector bounds, family prefixes and equality of family names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The search invariants bound each index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn prefix(place: Seq<u8>, end: int) -> bool {
    &&& 0 <= end <= place.len()
    &&& forall|i: int| 0 <= i < end ==> #[trigger] place[i] != 0
    &&& end < place.len() ==> place[end] == 0
}

pub open spec fn valid_family(name: Seq<u8>, limit: usize) -> bool {
    name.len() <= limit && !name.contains(0u8)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == 0 || oversized),
))]
pub(crate) fn invalid_count(count: usize, oversized: bool) -> bool {
    count == 0 || oversized
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= limit,
))]
pub(crate) fn fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> byte == 0,
))]
pub(crate) fn separator(byte: u8) -> bool {
    byte == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures prefix(place@, out as int),
))]
pub(crate) fn family_end(place: &[u8]) -> usize {
    let mut end = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant end <= place@.len(), forall|i: int| 0 <= i < end ==> #[trigger] place@[i] != 0,
        decreases place@.len() - end,
    ))]
    while end < place.len() && !separator(place[end]) {
        end += 1;
    }
    end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= length,
    ensures out <==> end < length,
))]
pub(crate) fn contains_separator(end: usize, length: usize) -> bool {
    end < length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> valid_family(name@, limit),
))]
pub(crate) fn check_family(name: &[u8], limit: usize) -> Result<(), &'static str> {
    if !fits(name.len(), limit) {
        return Err("A selected family is too long");
    }
    let end = family_end(name);
    if contains_separator(end, name.len()) {
        #[cfg(verus_keep_ghost)]
        proof! { assert(name@[end as int] == 0u8); }
        return Err("A family holds no member separator");
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < name@.len() implies #[trigger] name@[i] != 0u8 by {}
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> a == b,
))]
pub(crate) fn same_size(a: usize, b: usize) -> bool {
    a == b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> a@ == b@,
))]
pub(crate) fn same_family(a: &[u8], b: &[u8]) -> bool {
    if !same_size(a.len(), b.len()) { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= a@.len(), a@.len() == b@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] a@[i] == b@[i],
        decreases a@.len() - at,
    ))]
    while at < a.len() {
        if a[at] != b[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}
