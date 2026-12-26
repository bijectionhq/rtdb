//! Compile-time separation of owner feeds, private ingress and family exchanges.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn member(path: Seq<u8>, pair: (Seq<u8>, Seq<u8>)) -> bool {
    path == pair.0 || path == pair.1
}

pub open spec fn separate(a: (Seq<u8>, Seq<u8>), b: (Seq<u8>, Seq<u8>)) -> bool {
    !member(a.0, b) && !member(a.1, b)
}

pub open spec fn distinct(pair: (Seq<u8>, Seq<u8>)) -> bool { pair.0 != pair.1 }

pub open spec fn paths(pair: (&[u8], &[u8])) -> (Seq<u8>, Seq<u8>) { (pair.0@, pair.1@) }
}

#[allow(clippy::indexing_slicing, reason = "The loop stays inside both equal lengths.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@ == right@),
))]
pub(crate) const fn same_path(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> member(path@, paths(pair)),
))]
pub(crate) const fn contains(path: &[u8], pair: (&[u8], &[u8])) -> bool {
    same_path(path, pair.0) || same_path(path, pair.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> separate(paths(a), paths(b)),
))]
pub(crate) const fn disjoint(a: (&[u8], &[u8]), b: (&[u8], &[u8])) -> bool {
    !contains(a.0, b) && !contains(a.1, b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> distinct(paths(pair)),
))]
pub(crate) const fn unique(pair: (&[u8], &[u8])) -> bool {
    !same_path(pair.0, pair.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct(paths(private)) && distinct(paths(exchanges))
        && separate(paths(private), paths(exchanges))),
))]
pub(crate) const fn family_paths(private: (&[u8], &[u8]), exchanges: (&[u8], &[u8])) -> bool {
    unique(private) && unique(exchanges) && disjoint(private, exchanges)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct(paths(feeds)) && separate(paths(feeds), paths(private))
        && separate(paths(feeds), paths(exchanges))),
))]
pub(crate) const fn owner_paths(feeds: (&[u8], &[u8]), private: (&[u8], &[u8]), exchanges: (&[u8], &[u8])) -> bool {
    unique(feeds) && disjoint(feeds, private) && disjoint(feeds, exchanges)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner@ != family@ && owner@.len() > 0 && family@.len() > 0),
))]
pub(crate) const fn distinct_features(owner: &[u8], family: &[u8]) -> bool {
    !owner.is_empty() && !family.is_empty() && !same_path(owner, family)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "typed.family-member-relay"@,
))]
pub(crate) const fn family_feature() -> &'static str {
    "typed.family-member-relay"
}
