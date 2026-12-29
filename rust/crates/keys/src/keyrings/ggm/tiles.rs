//! Whether subtrees make up the whole tree, each leaf in exactly one of them.
//!
//! A keyring that punctures every ordinal without a name must reach every such ordinal, and none with a name.
//! `verification/verus/tree_tiles` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::apart::Leaves;

/// The number of leaves of the tree.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures WHOLE == 0x1_0000_0000))]
const WHOLE: u64 = {
    #[cfg(verus_keep_ghost)]
    proof! { assert(1u64 << 32u8 == 0x1_0000_0000u64) by (bit_vector); }
    1u64 << super::path::DEPTH
};

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
const _: () = assert!(WHOLE == 0x1_0000_0000);

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn within(span: Leaves, leaf: u64) -> bool { span.start <= leaf < span.end }

/// The first `n` spans follow each other from leaf zero to the leaf before `end`.
pub(super) open spec fn joined(spans: Seq<Leaves>, n: int, end: u64) -> bool {
    &&& n == 0 ==> end == 0
    &&& n > 0 ==> spans[0].start == 0 && spans[n - 1].end == end
    &&& forall|i: int| 0 <= i < n ==> (#[trigger] spans[i]).start < spans[i].end
    &&& forall|i: int, j: int| 0 <= i && j < n && j == i + 1 ==> (#[trigger] spans[i]).end == (#[trigger] spans[j]).start
}

pub(super) open spec fn whole() -> u64 { 0x1_0000_0000 }

}

/// Whether `spans`, in the order of their starts, follow each other from the first leaf of the tree to its last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> joined(spans@, spans@.len() as int, whole())))]
pub(super) fn tiles(spans: &[Leaves]) -> bool {
    let mut end = 0;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= spans@.len(),
            joined(spans@, i as int, end),
        decreases spans@.len() - i,
    ))]
    while i < spans.len() {
        if spans[i].start != end || spans[i].end <= spans[i].start { return false; }
        end = spans[i].end;
        i += 1;
    }
    end == WHOLE
}
