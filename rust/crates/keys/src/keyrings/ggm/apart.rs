//! Whether a keyring's cover derives nothing the keyring records as punctured.
//!
//! A subtree is the half-open range of its leaf indices, and a node derives exactly the leaves in its range.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The leaf indices `start..end` of one subtree.
#[derive(Clone, Copy)]
// lean-link: puncture_cover
pub(super) struct Leaves {
    pub(super) start: u64,
    pub(super) end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: puncture_cover = RTDB.Erase.PunctureCover.Disjoint
    pub(super) open spec fn disjoint(a: Leaves, b: Leaves) -> bool { a.end <= b.start || b.end <= a.start }

    /// The first `n` spans are nonempty and ascend without overlap.
    pub(super) open spec fn ascending(spans: Seq<Leaves>, n: int) -> bool {
        &&& forall|i: int| 0 <= i < n ==> (#[trigger] spans[i]).start < spans[i].end
        &&& forall|i: int, j: int| 0 <= i < j < n ==> (#[trigger] spans[i]).end <= (#[trigger] spans[j]).start
    }
}

/// Whether `cover`, in ascending order, is pairwise disjoint and reaches no span of `gone`, in order of its starts. Input
/// in any other order is refused. `gone` may nest, since an object's puncture follows those of its pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> ascending(cover@, cover@.len() as int),
        out ==> forall|i: int, j: int| 0 <= i < cover@.len() && 0 <= j < gone@.len()
            ==> disjoint(#[trigger] cover@[i], #[trigger] gone@[j]),
))]
pub(super) fn apart(cover: &[Leaves], gone: &[Leaves]) -> bool {
    let mut end = 0;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= cover@.len(),
            ascending(cover@, i as int),
            forall|a: int| 0 <= a < i ==> (#[trigger] cover@[a]).end <= end,
        decreases cover@.len() - i,
    ))]
    while i < cover.len() {
        if cover[i].start < end || cover[i].end <= cover[i].start { return false; }
        end = cover[i].end;
        i += 1;
    }
    let mut floor = 0;
    let mut next = 0;
    let mut j = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            j <= gone@.len(),
            next <= cover@.len(),
            ascending(cover@, cover@.len() as int),
            forall|a: int| 0 <= a < next ==> (#[trigger] cover@[a]).end <= floor,
            forall|a: int, b: int| 0 <= a < cover@.len() && 0 <= b < j
                ==> disjoint(#[trigger] cover@[a], #[trigger] gone@[b]),
        decreases gone@.len() - j,
    ))]
    while j < gone.len() {
        if gone[j].start < floor || gone[j].end <= gone[j].start { return false; }
        floor = gone[j].start;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= cover@.len(),
                forall|a: int| 0 <= a < next ==> (#[trigger] cover@[a]).end <= floor,
            decreases cover@.len() - next,
        ))]
        while next < cover.len() && cover[next].end <= floor {
            next += 1;
        }
        if next < cover.len() && cover[next].start < gone[j].end { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|a: int| 0 <= a < cover@.len() implies disjoint(#[trigger] cover@[a], gone@[j as int]) by {
                if a > next { assert(cover@[next as int].end <= cover@[a].start); }
            }
        }
        j += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spans(all: &[(u64, u64)]) -> Vec<Leaves> { all.iter().map(|&(start, end)| Leaves { start, end }).collect() }

    #[test]
    fn a_cover_that_reaches_a_recorded_puncture_is_refused() {
        let gone = spans(&[(4, 8), (5, 6)]);
        assert!(apart(&spans(&[(0, 4), (8, 16)]), &gone));
        assert!(apart(&[], &gone));
        for cover in [[(0, 5), (8, 16)], [(0, 4), (7, 16)], [(0, 4), (5, 6)]] {
            assert!(!apart(&spans(&cover), &gone), "{cover:?}");
        }
        assert!(!apart(&spans(&[(0, 16)]), &gone), "a node over the puncture");
        assert!(!apart(&spans(&[(0, 8), (4, 8)]), &[]), "overlapping nodes: a puncture would remove only one");
    }
}
