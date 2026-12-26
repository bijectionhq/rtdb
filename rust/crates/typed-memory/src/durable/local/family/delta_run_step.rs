//! Which bytes of an image its delta copies from the predecessor, and which it has to write.
//!
//! `verification/verus/w28_c12_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The distance between two anchors of the predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub(super) const BLOCK: usize = 512;

/// The bytes of one anchor.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub(super) const ANCHOR: usize = 32;

#[cfg(verus_keep_ghost)]
verus! {

/// The first `count` bytes are the same.
pub(crate) open spec fn agree(one: Seq<u8>, other: Seq<u8>, count: int) -> bool {
    &&& 0 <= count <= one.len()
    &&& count <= other.len()
    &&& forall|i: int| 0 <= i < count ==> #[trigger] one[i] == other[i]
}

/// The last `count` bytes are the same.
pub(crate) open spec fn agree_back(one: Seq<u8>, other: Seq<u8>, count: int) -> bool {
    &&& 0 <= count <= one.len()
    &&& count <= other.len()
    &&& forall|i: int| one.len() - count <= i < one.len() ==> #[trigger] one[i] == other[i - one.len() + other.len()]
}

pub(crate) open spec fn anchored(at: int, end: int) -> bool { at + 32 <= end }

pub(crate) open spec fn block_after(at: usize, end: usize) -> Option<usize> {
    if anchored(at + 512, end as int) { Some((at + 512) as usize) } else { None }
}

}

/// How many bytes two images share from their start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    agree(one@, other@, out as int),
    out < one@.len() && out < other@.len() ==> one@[out as int] != other@[out as int],
))]
pub(super) fn common_prefix(one: &[u8], other: &[u8]) -> usize {
    let mut same = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant agree(one@, other@, same as int),
        decreases one@.len() - same,
    ))]
    while same < one.len() && same < other.len() && one[same] == other[same] {
        same += 1;
    }
    same
}

/// How many bytes two images share before their end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    agree_back(one@, other@, out as int),
    out < one@.len() && out < other@.len() ==> one@[one@.len() - 1 - out] != other@[other@.len() - 1 - out],
))]
pub(super) fn common_suffix(one: &[u8], other: &[u8]) -> usize {
    let mut tail = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant agree_back(one@, other@, tail as int),
        decreases one@.len() - tail,
    ))]
    while tail < one.len() && tail < other.len() && one[one.len() - 1 - tail] == other[other.len() - 1 - tail] {
        tail += 1;
    }
    tail
}

/// Whether a whole anchor stands between `at` and `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> anchored(at as int, end as int)))]
pub(super) fn has_anchor(at: usize, end: usize) -> bool {
    at <= end && end - at >= ANCHOR
}

/// Where the anchor after the one at `at` starts, if a whole one still stands before `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == block_after(at, end)))]
pub(super) fn next_block(at: usize, end: usize) -> Option<usize> {
    if at <= end && end - at >= BLOCK + ANCHOR { Some(at + BLOCK) } else { None }
}

/// Where the shared end of an image starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires suffix <= length,
    ensures out + suffix == length,
))]
pub(super) fn end_before(length: usize, suffix: usize) -> usize {
    length - suffix
}

/// Where a copy starts that also takes the `back` bytes before `source`. The publication owner admits only images whose
/// offsets have 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires back <= source, source <= u32::MAX,
    ensures out + back == source,
))]
pub(super) fn copy_at(source: usize, back: usize) -> u32 {
    (source - back) as u32
}

/// The length of a copy with `same` bytes from its anchor on and `back` bytes before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same + back <= usize::MAX,
    ensures out == same + back,
))]
pub(super) fn copy_length(same: usize, back: usize) -> usize {
    same + back
}

/// Whether a run is written at all. No reader takes an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(super) fn is_written(count: usize) -> bool {
    count != 0
}

/// Whether the runs of a delta made the image that its head states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> built == stated))]
pub(super) fn is_whole(built: usize, stated: usize) -> bool {
    built == stated
}
