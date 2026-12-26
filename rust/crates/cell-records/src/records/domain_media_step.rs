//! Matching opened records, finding bound pools and requiring a complete census before a media move.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn readable(complete: bool, unresolved: usize) -> bool {
    unresolved == 0 && complete
}

pub(super) open spec fn running<T>(evidence: Option<T>) -> bool { evidence is None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match record {
        None => Err(None),
        Some(pair) => if pair.0 { Ok(()) } else { Err(Some(pair.1)) },
    }),
))]
pub(super) fn confirmation<T>(record: Option<(bool, T)>) -> Result<(), Option<T>> {
    match record {
        Some((true, _)) => Ok(()),
        Some((false, actual)) => Err(Some(actual)),
        None => Err(None),
    }
}

/// A first binding may create a record. A confirmation always needs one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match bound {
        Some(pair) => if pair.0 { Ok(()) } else { Err(pair.1) },
        None => Ok(()),
    }),
))]
pub(super) fn binding<T>(bound: Option<(bool, T)>) -> Result<(), T> {
    match confirmation(bound) {
        Err(Some(actual)) => Err(actual),
        Ok(()) | Err(None) => Ok(()),
    }
}

/// A missing media record in a domain with any pools belongs to a move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if pools@.len() == 0 { Ok(()) } else { Err(pools) },
))]
pub(super) fn initial_media<T>(pools: Vec<T>) -> Result<(), Vec<T>> {
    if pools.is_empty() { Ok(()) } else { Err(pools) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> byte == 47,
))]
pub(super) fn separator(byte: u8) -> bool {
    byte == b'/'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => end < rest@.len() && rest@[end as int] == 47
            && (forall |j: int| 0 <= j < end ==> #[trigger] rest@[j] != 47),
        None => forall |j: int| 0 <= j < rest@.len() ==> #[trigger] rest@[j] != 47,
    },
))]
pub(super) fn pool_end(rest: &[u8]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rest@.len(),
            forall |j: int| 0 <= j < i ==> #[trigger] rest@[j] != 47,
        decreases rest@.len() - i,
    ))]
    while i < rest.len() {
        if separator(rest[i]) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if canonical { Some(name) } else { None },
))]
pub(super) fn listed<T>(canonical: bool, name: T) -> Option<T> {
    if canonical { Some(name) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> equal == Some(true),
))]
pub(super) fn belongs(equal: Option<bool>) -> bool {
    match equal { Some(same) => same, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> readable(complete, unresolved),
))]
pub(super) fn complete_census(complete: bool, unresolved: usize) -> bool {
    complete && unresolved == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if readable(complete, unresolved) { Some(members) } else { None },
))]
pub(super) fn readable_members<T>(complete: bool, unresolved: usize, members: T) -> Option<T> {
    if complete_census(complete, unresolved) { Some(members) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if running(*evidence) { Some(node) } else { None },
))]
pub(super) fn still_running<T, N>(evidence: &Option<T>, node: N) -> Option<N> {
    match evidence { None => Some(node), Some(_) => None }
}
