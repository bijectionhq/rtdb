//! Listing boundaries, staged upload capacity and the actions permitted by a provider marker.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only a fork carries a digest checked against these exact bytes.
pub(super) enum StageContent<T> {
    Read(T),
    VerifiedFork { bytes: T, digest: [u8; 32] },
}

impl<T> StageContent<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            StageContent::Read(bytes) => (bytes, None),
            StageContent::VerifiedFork { bytes, digest } => (bytes, Some(digest)),
        },
    ))]
    pub(super) fn into_parts(self) -> (T, Option<[u8; 32]>) {
        match self {
            Self::Read(bytes) => (bytes, None),
            Self::VerifiedFork { bytes, digest } => (bytes, Some(digest)),
        }
    }
}

pub(super) enum AbortAction {
    Revoke,
    Ended,
    ReadReceipt,
    Unconfirmed,
}

pub(super) enum Receipt {
    Pending,
    Published,
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn can_revoke(marker: Option<u8>) -> bool {
    marker == Some(b'R') || marker == Some(b'F')
}

pub(super) open spec fn abort_for(marker: Option<u8>) -> AbortAction {
    if can_revoke(marker) { AbortAction::Revoke }
    else if marker == Some(b'A') { AbortAction::Ended }
    else if marker == Some(b'C') { AbortAction::ReadReceipt }
    else { AbortAction::Unconfirmed }
}

pub(super) open spec fn receipt_for(marker: u8, single: bool) -> Receipt {
    if marker == b'C' { Receipt::Published }
    else if single && marker == b'P' { Receipt::Pending }
    else { Receipt::Absent }
}

pub(super) open spec fn fits_stage(payload: int, maximum: int) -> bool {
    payload + 1 <= maximum
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == abort_for(marker),
))]
pub(super) fn abort_action(marker: Option<u8>) -> AbortAction {
    match marker {
        Some(b'R') | Some(b'F') => AbortAction::Revoke,
        Some(b'A') => AbortAction::Ended,
        Some(b'C') => AbortAction::ReadReceipt,
        Some(_) | None => AbortAction::Unconfirmed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == receipt_for(marker, single),
))]
pub(super) fn receipt_action(marker: u8, single: bool) -> Receipt {
    match marker {
        b'P' if single => Receipt::Pending,
        b'C' => Receipt::Published,
        _ => Receipt::Absent,
    }
}

/// An allocation has no payload. A ready upload can have an empty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (body@.len() == 1 && body@[0] == b'F'),
))]
pub(super) fn fork_allocated(body: &[u8]) -> bool {
    body.len() == 1 && matches!(body.first().copied(), Some(b'F'))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (body@.len() > 0 && body@[0] == b'R'),
    out matches Some(start) ==> start == 1 && start <= body@.len(),
))]
pub(super) fn ready_start(body: &[u8]) -> Option<usize> {
    if matches!(body.first().copied(), Some(b'R')) { Some(1) } else { None }
}

/// One full multipart chunk or the remaining suffix, whichever is shorter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < length, width > 0,
    ensures
        start < out <= length,
        out as int == if start + width < length { start as int + width } else { length as int },
))]
pub(super) fn part_end(start: usize, length: usize, width: usize) -> usize {
    if width < length - start { start + width } else { length }
}

/// The published record after its marker is a SHA-256 digest followed by the entire tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> record@.len() >= 32,
    out matches Some((digest, tag)) ==> digest@.len() == 32 && record@ == digest@ + tag@,
))]
pub(super) fn receipt_fields(record: &[u8]) -> Option<(&[u8], &[u8])> {
    if record.len() < 32 { return None; }
    let (digest, tag) = record.split_at(32);
    #[cfg(verus_keep_ghost)]
    proof! { assert(record@ =~= digest@ + tag@); }
    Some((digest, tag))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (field@ == observed@)))]
pub(super) fn field_matches(field: &[u8], observed: &[u8]) -> bool {
    let equal = field == observed;
    #[cfg(verus_keep_ghost)]
    proof! { if equal { assert(field@ =~= observed@); } }
    equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits_stage(payload as int, maximum as int),
))]
pub(super) fn fork_fits(payload: u64, maximum: u64) -> bool {
    payload < maximum
}

/// The refusal reports the saturated size including the marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum < usize::MAX,
    ensures
        (out is Ok) == fits_stage(payload as int, maximum as int),
        out matches Ok(size) ==> size == payload + 1,
        out matches Err(size) ==> size > maximum && size == if payload < usize::MAX {
            payload + 1
        } else {
            usize::MAX as int
        },
))]
pub(super) fn ready_size(payload: usize, maximum: usize) -> Result<usize, usize> {
    let size = payload.saturating_add(1);
    if size > maximum { Err(size) } else { Ok(size) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start == end && start <= length),
))]
pub(super) fn valid_empty_range(start: u64, end: u64, length: u64) -> bool {
    end <= length && end == start
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out > 0, asked == 0 ==> out == 1, asked > 0 ==> out == asked,
))]
pub(super) fn page_size(asked: usize) -> usize {
    if asked == 0 { 1 } else { asked }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (greater != Some(false)),
))]
pub(super) fn after_cursor(greater: Option<bool>) -> bool {
    match greater {
        None => true,
        Some(later) => later,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if more { last } else { None },
))]
pub(super) fn continuation<T>(more: bool, last: Option<T>) -> Option<T> {
    if more { last } else { None }
}
