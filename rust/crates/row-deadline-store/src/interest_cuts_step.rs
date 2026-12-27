//! Checkpoint ordering, rewind debt, trim batches and directory keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn reversed(version: u64) -> u64 {
    (u64::MAX - version) as u64
}

pub open spec fn eligible(version: u64, at: u64) -> bool {
    at >= version
}

pub open spec fn debt(latest: Option<u64>, marker: u64) -> bool {
    latest is Some && latest->0 < marker
}

pub open spec fn batch(size: usize, limit: usize) -> Option<bool> {
    if size == 0 { None } else { Some(size < limit) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> eligible(version, at),
))]
pub(crate) fn inline_visible(version: u64, at: u64) -> bool {
    version <= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> debt(latest, marker),
))]
pub(crate) fn rewind_due(latest: Option<u64>, marker: u64) -> bool {
    match latest { Some(version) => version < marker, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size < limit),
))]
pub(crate) fn more_edits(size: usize, limit: usize) -> bool {
    size < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == batch(size, limit),
))]
pub(crate) fn trim_batch(size: usize, limit: usize) -> Option<bool> {
    if size == 0 { None } else { Some(more_edits(size, limit)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reversed(version),
))]
pub(crate) fn directory_word(version: u64) -> u64 {
    u64::MAX - version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reversed(word),
))]
pub(crate) fn directory_version(word: u64) -> u64 {
    u64::MAX - word
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0),
))]
pub(crate) fn inline_present(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first == Some(namespace)),
))]
pub(crate) fn cut_namespace(first: Option<u8>, namespace: u8) -> bool {
    match first { Some(byte) => byte == namespace, None => false }
}

#[allow(clippy::indexing_slicing, reason = "The length check establishes all eight indices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some <==> bytes@.len() == 8),
        out is Some ==> (out->0)@ == bytes@,
))]
pub(crate) fn version_bytes(bytes: &[u8]) -> Option<[u8; 8]> {
    if bytes.len() != 8 { return None; }
    let word = [bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < 8 implies #[trigger] word@[i] == bytes@[i] by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6 || i == 7);
        }
        assert(word@ =~= bytes@);
    }
    Some(word)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if version is Some { slots } else { None },
))]
pub(crate) fn inline_root(version: Option<u64>, slots: Option<[u8; 32]>) -> Option<[u8; 32]> {
    match version { Some(_) => slots, None => None }
}
