//! What a plan of an authority cut must state, and which keys belong to a family of a pool.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.validPlan
pub(crate) open spec fn plan_stands_spec(
    named: bool, unscanned: bool, ordered: bool, witnessed: bool,
    owners: nat, sorted: bool, identified: bool,
) -> bool {
    named && !unscanned && ordered && witnessed && owners > 0 && sorted && identified
}

/// `part` stands in `text` from `at` on.
pub(crate) open spec fn found(text: Seq<u8>, at: int, part: Seq<u8>) -> bool {
    &&& at + part.len() <= text.len()
    &&& forall|i: int| 0 <= i < part.len() ==> #[trigger] part[i] == text[at + i]
}

/// Behind the separator at `cut` stands `tail`, and behind that another separator.
pub(crate) open spec fn continues(key: Seq<u8>, cut: int, tail: Seq<u8>) -> bool {
    &&& cut < key.len()
    &&& found(key, cut + 1, tail)
    &&& cut + 1 + tail.len() < key.len()
    &&& key[cut + 1 + tail.len()] == 47
}
}

/// Whether a digest is not the empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < 32 && #[trigger] digest@[i] != 0,
))]
pub(super) fn any_set(digest: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, digest@.len() == 32,
            forall|i: int| 0 <= i < at ==> #[trigger] digest@[i] == 0,
        decreases 32 - at,
    ))]
    while at < 32 {
        if digest[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(digest@[at as int] != 0); }
            return true;
        }
        at += 1;
    }
    false
}

/// A predecessor is evidence for an address, never part of its identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==>
        (exists|i: int| 0 <= i < 32 && #[trigger] owner@[i] != 0)
        && (exists|i: int| 0 <= i < 32 && #[trigger] resource@[i] != 0)
        && (exists|i: int| 0 <= i < 32 && #[trigger] predecessor@[i] != 0),
))]
pub(super) fn complete_item(owner: &[u8; 32], resource: &[u8; 32], predecessor: &[u8; 32]) -> bool {
    any_set(owner) && any_set(resource) && any_set(predecessor)
}

/// The inventory may be empty, but a successor must have at least one identified owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan_stands_spec(named, unscanned, ordered, witnessed, owners as nat, sorted, identified),
))]
pub(super) fn plan_stands(
    named: bool, unscanned: bool, ordered: bool, witnessed: bool,
    owners: usize, sorted: bool, identified: bool,
) -> bool {
    let inventoried = ordered && witnessed;
    let owned = owners != 0 && sorted && identified;
    named && !unscanned && inventoried && owned
}

/// Every planned item must have a disposition and every planned owner a predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_inventory && disposed && same_owners && installed),
))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.closesPlan
pub(super) fn closure_stands(same_inventory: bool, disposed: bool, same_owners: bool, installed: bool) -> bool {
    same_inventory && same_owners && disposed && installed
}

/// Restart may supply the closure itself only for the empty grant-root bootstrap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (legacy_count == 0 && sole_grant_root && empty_scans),
))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.bootstrap
pub(super) fn can_bootstrap(legacy_count: usize, sole_grant_root: bool, empty_scans: bool) -> bool {
    legacy_count == 0 && sole_grant_root && empty_scans
}

/// Whether `part` stands in `text` from `at` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures out <==> found(text@, at as int, part@),
))]
pub(super) fn stands_at(text: &[u8], at: usize, part: &[u8]) -> bool {
    if part.len() > text.len() - at { return false; }
    let mut seen = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= part@.len(), at + part@.len() <= text@.len(), text@.len() <= usize::MAX,
            forall|i: int| 0 <= i < seen ==> #[trigger] part@[i] == text@[at + i],
        decreases part@.len() - seen,
    ))]
    while seen < part.len() {
        if part[seen] != text[at + seen] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(part@[seen as int] != text@[at + seen]); }
            return false;
        }
        seen += 1;
    }
    true
}

/// Where the first separator of a key stands from `at` on, or the end of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= key@.len(),
    ensures
        at <= out <= key@.len(),
        forall|i: int| at <= i < out ==> #[trigger] key@[i] != 47,
        out < key@.len() ==> key@[out as int] == 47,
))]
pub(super) fn next_separator(key: &[u8], at: usize) -> usize {
    let mut next = at;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= next <= key@.len(),
            forall|i: int| at <= i < next ==> #[trigger] key@[i] != 47,
        decreases key@.len() - next,
    ))]
    while next < key.len() {
        if key[next] == b'/' { return next; }
        next += 1;
    }
    next
}

/// Whether the family `tail` holds the key whose scope ends at `cut`. A family whose name only begins with `tail` does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cut <= key@.len(),
    ensures out <==> continues(key@, cut as int, tail@),
))]
pub(super) fn holds_family(key: &[u8], cut: usize, tail: &[u8]) -> bool {
    if cut >= key.len() || !stands_at(key, cut + 1, tail) { return false; }
    let end = cut + 1 + tail.len();
    end < key.len() && key[end] == b'/'
}
