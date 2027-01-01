//! Object partitioning, cached prefixes and sibling selection in the seed tree.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Partition { Free, Named, Split }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn child_prefix(parent: u64, right: bool) -> int {
    2 * parent + if right { 1int } else { 0int }
}

pub open spec fn sibling(bit: u64) -> u64 {
    if bit != 0 { 0 } else { 1 }
}

pub open spec fn bucket_of(object: u32) -> int {
    (object / 16) as int
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if names == 0 { Partition::Free } else if depth == width { Partition::Named } else { Partition::Split },
))]
pub(crate) fn partition(names: usize, depth: u8, width: u8) -> Partition {
    if names == 0 { Partition::Free } else if depth == width { Partition::Named } else { Partition::Split }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth < 16, prefix < 65536,
    ensures out.0 == depth + 1,
        out.1 == child_prefix(prefix, false),
        out.2 == child_prefix(prefix, true),
))]
pub(crate) fn children(depth: u8, prefix: u64) -> (u8, u64, u64) {
    (depth + 1, prefix * 2, prefix * 2 + 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth <= width, width < 64,
    ensures out <==> (((object as u64) >> ((width - depth) as u8)) < high),
))]
pub(crate) fn below(object: u32, width: u8, depth: u8, high: u64) -> bool {
    ((object as u64) >> (width - depth)) < high
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bit == 1 { 1u8 } else { 0u8 },
))]
pub(crate) fn direction(bit: u64) -> u8 {
    if bit == 1 { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bucket_of(object),
))]
pub(crate) fn cache_bucket(object: u32) -> usize {
    (object / 16) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (depth == 0 && nodes == 1),
))]
pub(crate) fn cache_root(nodes: usize, depth: u8) -> bool {
    nodes == 1 && depth == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit <= 1,
    ensures out == sibling(bit), out + bit == 1,
))]
pub(crate) fn sibling_bit(bit: u64) -> u64 {
    if bit == 0 { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nodes + depth <= usize::MAX,
    ensures out - nodes == depth,
))]
pub(crate) fn cover_capacity(nodes: usize, depth: u8) -> usize {
    nodes + depth as usize
}

/// Derive the retained sibling before descending into the half to remove.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit <= 1,
    ensures out.0 + bit == 1, out.1 == bit,
))]
pub(crate) fn split_bits(bit: u64) -> (u64, u64) {
    (sibling_bit(bit), bit)
}
