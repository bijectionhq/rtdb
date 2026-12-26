//! Terminal key components, successor terms and evidence retained by reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn plain(raw: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < raw.len() ==> #[trigger] raw[i] != 47
}

pub open spec fn terms<T, C, D>(next: T, cut: C, digest: D) -> (T, C, D, u64) {
    (next, cut, digest, 0u64)
}

pub open spec fn memo<T, D>(next: Option<T>, digest: D) -> Option<(T, D)> {
    match next { None => None, Some(db) => Some((db, digest)) }
}

pub open spec fn opened<T, E>(record: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match record { None => Ok(None), Some(Ok(value)) => Ok(Some(value)), Some(Err(error)) => Err(error) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < raw@.len(),
    ensures out <==> raw@[i as int] == 47,
))]
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
pub(crate) fn separator_at(raw: &[u8], i: usize) -> bool {
    raw[i] == b'/'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plain(raw@),
))]
pub(crate) fn single_component(raw: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= raw@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] raw@[k] != 47,
        decreases raw@.len() - i,
    ))]
    while i < raw.len() {
        if separator_at(raw, i) { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if seal { seals } else { decisions },
))]
pub(crate) fn key_root<T>(seal: bool, decisions: T, seals: T) -> T {
    if seal { seals } else { decisions }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opened(record),
))]
pub(crate) fn decoded<T, E>(record: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match record {
        None => Ok(None),
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == terms(next, cut, digest),
))]
pub(crate) fn successor_terms<T, C, D>(next: T, cut: C, digest: D) -> (T, C, D, u64) {
    (next, cut, digest, 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == memo(next, digest),
))]
pub(crate) fn memo_parts<T, D>(next: Option<T>, digest: D) -> Option<(T, D)> {
    match next { Some(db) => Some((db, digest)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match check { Ok(()) => Ok(Some(record)), Err(error) => Err(error) },
))]
pub(crate) fn checked_record<T, E>(record: T, check: Result<(), E>) -> Result<Option<T>, E> {
    match check {
        Ok(()) => Ok(Some(record)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record { Some(drop) => drop, None => None },
))]
pub(crate) fn drop_witness<T>(record: Option<Option<T>>) -> Option<T> {
    match record { None => None, Some(witness) => witness }
}
