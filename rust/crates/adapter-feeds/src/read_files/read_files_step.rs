//! Byte admission, feed observation and range bounds of the reads of one captured placement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a feed read ended. One that is dropped before that has neither.
pub(crate) enum Ended {
    Complete,
    Refused,
}

/// What names the rows of a feed page: the owner's postings, or the commits of its window.
pub(crate) enum PageKind {
    Signed,
    Changed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn within_memory(bytes: u64) -> int {
    if bytes as int <= usize::MAX as int { bytes as int } else { usize::MAX as int }
}

pub(crate) open spec fn observed(unrestricted: bool, enabled: bool) -> bool {
    unrestricted && enabled
}

} // verus!

/// The bytes that this machine can hold of an admission of `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == within_memory(bytes),
))]
pub(crate) fn admitted_bytes(bytes: u64) -> usize {
    if bytes <= usize::MAX as u64 { bytes as usize } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == bytes as int,
))]
pub(crate) fn reported_bytes(bytes: usize) -> u64 {
    bytes as u64
}

/// Whether a feed read counts its storage reads. A restricted reader is told of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> observed(unrestricted, enabled),
))]
pub(crate) fn observes(unrestricted: bool, enabled: bool) -> bool {
    unrestricted && enabled
}

/// Whether each event is held against the scope of the reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !unrestricted,
))]
pub(crate) fn filters_events(unrestricted: bool) -> bool {
    !unrestricted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Signed) <==> signed,
))]
pub(crate) fn page_kind(signed: bool) -> PageKind {
    if signed { PageKind::Signed } else { PageKind::Changed }
}

/// The outcome of a feed read and the bytes that it leaves retained. A refused one leaves none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        read matches Ok(bytes) ==> out == (Ended::Complete, bytes),
        read is Err ==> out == (Ended::Refused, 0usize),
))]
pub(crate) fn settled<E>(read: Result<usize, E>) -> (Ended, usize) {
    match read {
        Ok(bytes) => (Ended::Complete, bytes),
        Err(_) => (Ended::Refused, 0),
    }
}

/// The upper end of a range key, where `open` stands for a range without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        end matches Some(at) ==> out == at,
        end is None ==> out == open,
))]
pub(crate) fn upper_end<T>(end: Option<T>, open: T) -> T {
    match end {
        Some(at) => at,
        None => open,
    }
}
