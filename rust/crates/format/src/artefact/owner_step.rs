//! A pack must contain the entry's trie and reproduce the recorded member list in canonical order.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (contains_trie && canonical_members),
))]
pub(super) fn accepts_pack(contains_trie: bool, canonical_members: bool) -> bool {
    contains_trie && canonical_members
}
