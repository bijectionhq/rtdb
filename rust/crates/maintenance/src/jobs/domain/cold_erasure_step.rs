//! Cold archive eligibility, manifest selection and settlement handoff.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound<T>(archive: Option<T>, latest: Option<u64>) -> Option<(T, u64)> {
    match (archive, latest) {
        (Some(a), Some(v)) => Some((a, v)),
        _ => None,
    }
}

pub open spec fn selected(lagging: bool, named: bool) -> bool { lagging && named }

pub open spec fn same_key(left: Seq<u8>, right: Seq<u8>) -> bool {
    left.len() == right.len() && forall|i: int| 0 <= i < left.len() ==> #[trigger] left[i] == right[i]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(archive, latest),
))]
pub(super) fn archive_at<T>(archive: Option<T>, latest: Option<u64>) -> Option<(T, u64)> {
    match (archive, latest) {
        (Some(root), Some(erase)) => Some((root, erase)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if lagging { Some(summary) } else { None },
))]
pub(super) fn owed<T>(summary: T, lagging: bool) -> Option<T> {
    if lagging { Some(summary) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored == requested),
))]
pub(super) fn same_length(stored: usize, requested: usize) -> bool {
    stored == requested
}

#[allow(clippy::indexing_slicing, reason = "Both manifest names have the same length and the loop bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_key(stored@, requested@),
))]
pub(super) fn key_matches(stored: &[u8], requested: &[u8]) -> bool {
    if !same_length(stored.len(), requested.len()) { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            stored@.len() == requested@.len(),
            i <= stored@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] stored@[j] == requested@[j],
        decreases stored@.len() - i,
    ))]
    while i < stored.len() {
        if stored[i] != requested[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if named { candidate } else { None },
        (out is Some) == selected(candidate is Some, named),
))]
pub(super) fn target<T>(candidate: Option<T>, named: bool) -> Option<T> {
    if named { candidate } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match target { Some(t) => Some((t, after, through)), None => None },
))]
pub(super) fn coverage<T>(target: Option<T>, after: u64, through: u64) -> Option<(T, u64, u64)> {
    match target { Some(t) => Some((t, after, through)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match settled { Some(s) => Some((summary, s)), None => None },
))]
pub(super) fn successor<T, S>(summary: T, settled: Option<S>) -> Option<(T, S)> {
    match settled { Some(evidence) => Some((summary, evidence)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result { Ok(record) => Ok(Some(record)), Err(e) => Err(e) },
))]
pub(super) fn staged<T, E>(result: Result<T, E>) -> Result<Option<T>, E> {
    match result { Ok(record) => Ok(Some(record)), Err(e) => Err(e) }
}
