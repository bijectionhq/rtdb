//! What the seals over the floors of a database sign, and when a seal binds what it stands beside.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a digest tells that an incarnation was opened.
pub(crate) enum Opening {
    Unsaid,
    Birth,
    RestoredAt(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn opening_byte(opening: Opening) -> u8 {
    match opening {
        Opening::Unsaid => 0,
        Opening::Birth => 1,
        Opening::RestoredAt(_) => 2,
    }
}

pub(crate) open spec fn restored_marker(opening: Opening) -> Option<u64> {
    match opening {
        Opening::RestoredAt(marker) => Some(marker),
        Opening::Unsaid => None,
        Opening::Birth => None,
    }
}

pub(crate) open spec fn mark(present: bool) -> u8 { if present { 1 } else { 0 } }

pub(crate) open spec fn binds(activation: u64, version: u64, signed: Seq<u8>, content: Seq<u8>) -> bool {
    activation == version && signed == content
}
}

/// The items of the array that a seal's statement is written as: the activation, the cell, the pool and the digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 4,
))]
pub(super) fn statement_items() -> u64 {
    4
}

/// Whether an array of `items` can be the statement of a seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> items == 4,
))]
pub(super) fn is_statement(items: u64) -> bool {
    items == statement_items()
}

/// The byte in front of a field that may be missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mark(present),
))]
pub(super) fn presence_byte(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

/// The mark and the content of a time that may be missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == mark(time is Some), out.1 == time,
))]
pub(super) fn time_part(time: Option<i64>) -> (u8, Option<i64>) {
    match time {
        Some(micros) => (presence_byte(true), Some(micros)),
        None => (presence_byte(false), None),
    }
}

/// The tag of an incarnation, and the marker that only a restored one has behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == opening_byte(opening), out.1 == restored_marker(opening),
))]
pub(super) fn opening_part(opening: Opening) -> (u8, Option<u64>) {
    match opening {
        Opening::Unsaid => (0, None),
        Opening::Birth => (1, None),
        Opening::RestoredAt(marker) => (2, Some(marker)),
    }
}

/// The word that a digest puts in front of `length` bytes or items.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == length as int,
))]
pub(super) fn length_word(length: usize) -> u64 {
    length as u64
}

/// The row that a digest adds for the entry at `index`, where its retirement names its own version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match version {
        Some(at) => out == Some((index as u64, at)),
        None => out is None,
    },
))]
pub(super) fn version_row(index: usize, version: Option<u64>) -> Option<(u64, u64)> {
    match version {
        Some(at) => Some((length_word(index), at)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> signed@ == content@,
))]
fn same_digest(signed: &[u8], content: &[u8]) -> bool {
    if signed.len() != content.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= signed@.len(),
            signed@.len() == content@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] signed@[i]) == content@[i],
        decreases signed@.len() - at,
    ))]
    while at < signed.len() {
        if signed[at] != content[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(signed@[at as int] != content@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(signed@ =~= content@); }
    true
}

/// Whether a statement of the signer's `activation` over the digest `signed` binds what has the digest `content`, under a
/// slot of `version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> binds(activation, version, signed@, content@),
))]
pub(super) fn seal_binds(activation: u64, version: u64, signed: &[u8], content: &[u8]) -> bool {
    activation == version && same_digest(signed, content)
}
