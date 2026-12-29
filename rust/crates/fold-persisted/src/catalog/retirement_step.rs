//! Root identity and the top-page delta, independent of object-key resolution.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The comparison loop stays within both 32-byte arrays.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Object space, sequence number and content digest.
pub(crate) type Root = ([u8; 32], u64, [u8; 32]);

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn names_match(left: Root, right: Root) -> bool {
    (left.0@ =~= right.0@) && left.1 == right.1
}

pub(crate) open spec fn identical(left: Root, right: Root) -> bool {
    names_match(left, right) && (left.2@ =~= right.2@)
}

pub(crate) open spec fn replaced(previous: Option<Root>, current: Root) -> bool {
    match previous { None => false, Some(old) => !identical(old, current) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left@ =~= right@),
))]
pub(crate) fn same_bytes(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if left[at] != right[at] { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == right,
))]
pub(crate) fn same_sequence(left: u64, right: u64) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names_match(*left, *right),
))]
pub(crate) fn same_name(left: &Root, right: &Root) -> bool {
    same_sequence(left.1, right.1) && same_bytes(&left.0, &right.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == identical(*left, *right),
))]
pub(crate) fn same_root(left: &Root, right: &Root) -> bool {
    same_name(left, right) && same_bytes(&left.2, &right.2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replaced(previous, *current),
))]
pub(crate) fn supersedes(previous: Option<Root>, current: &Root) -> bool {
    match previous {
        None => false,
        Some(old) => !same_root(&old, current),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if changed { previous } else { None },
))]
pub(crate) fn retired<T>(previous: Option<T>, changed: bool) -> Option<T> {
    if changed { previous } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if changed { previous } else { None }), out.1 == current,
))]
pub(crate) fn top_pages<T>(previous: Option<T>, current: T, changed: bool) -> (Option<T>, T) {
    (retired(previous, changed), current)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (space, sequence, digest),
))]
pub(crate) fn identity(space: [u8; 32], sequence: u64, digest: [u8; 32]) -> Root {
    (space, sequence, digest)
}

/// A source file owns its physical keys. Only standalone runs use the manifest's key pair.
pub(super) enum RunObjects<S, K> {
    Source(S),
    Standalone(K, K),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match source {
        Some(file) => RunObjects::Source(file),
        None => RunObjects::Standalone(data, meta),
    },
))]
pub(super) fn run_objects<S, K>(source: Option<S>, data: K, meta: K) -> RunObjects<S, K> {
    match source {
        Some(file) => RunObjects::Source(file),
        None => RunObjects::Standalone(data, meta),
    }
}
