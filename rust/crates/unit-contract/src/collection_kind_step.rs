//! Collection key boundaries and the association of a record with its declared database.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The component bounds are proved before indexing.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn separator(byte: u8) -> bool { byte == 47 }

pub open spec fn next(at: usize, len: usize) -> Option<usize> {
    if at < len { Some((at + 1) as usize) } else { None }
}

pub open spec fn named_database(end: usize, len: usize) -> bool {
    end == 32 && end <= len
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == separator(byte),
))]
pub(crate) fn slash(byte: u8) -> bool {
    byte == b'/'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= bytes.len(),
        out < bytes.len() ==> separator(bytes@[out as int]),
        forall|j: int| 0 <= j < out ==> !separator(#[trigger] bytes@[j]),
))]
pub(crate) fn boundary(bytes: &[u8]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes.len(),
            forall|j: int| 0 <= j < at ==> !separator(#[trigger] bytes@[j]),
        decreases bytes.len() - at,
    ))]
    while at < bytes.len() {
        if slash(bytes[at]) { return at; }
        at += 1;
    }
    at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next(at, len),
))]
pub(crate) fn after(at: usize, len: usize) -> Option<usize> {
    if at < len { Some(at + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if tail.len() > 0 && separator(tail@[0]) { Some(1usize) } else { None },
))]
pub(crate) fn kind_start(tail: &[u8]) -> Option<usize> {
    if !tail.is_empty() && slash(tail[0]) { Some(1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if end == 0 { None } else { next(end, len) },
))]
pub(crate) fn database_start(end: usize, len: usize) -> Option<usize> {
    if end == 0 { None } else { after(end, len) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named_database(end, len),
))]
pub(crate) fn database_width(end: usize, len: usize) -> bool {
    end <= len && end == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if named_database(end, len) { Some(next(end, len)) } else { None },
))]
pub(crate) fn record_offset(end: usize, len: usize) -> Option<Option<usize>> {
    if database_width(end, len) { Some(after(end, len)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (kind, database) {
        (Some(k), Some(db)) => Some((k, db, name)),
        _ => None,
    },
))]
pub(crate) fn record<K, D, N>(kind: Option<K>, database: Option<D>, name: Option<N>) -> Option<(K, D, Option<N>)> {
    match (kind, database) {
        (Some(k), Some(db)) => Some((k, db, name)),
        (None, _) | (Some(_), None) => None,
    }
}
