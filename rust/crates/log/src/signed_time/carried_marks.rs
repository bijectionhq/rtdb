//! Whether a commit folded a pending witness, by the positions at which entries that carry it were sealed.
//!
//! `verification/verus/carried_marks` mounts this file; the link area `carried_marks` proves `covering` equal to Lean
//! `RTDB.Writer.FoldedCount.covers`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Some mark lies in `first..=last`.
// lean-link: carried_marks = RTDB.Writer.FoldedCount.covers
pub open spec fn covering(marks: Seq<u64>, first: u64, last: u64) -> bool {
    exists|i: int| 0 <= i && i < marks.len() && first <= (#[trigger] marks[i]) && marks[i] <= last
}

} // verus!

/// Whether an entry sealed at one of `marks` is among the committed entries at `first..=last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covering(marks@, first, last),
))]
pub(super) fn covers(marks: &[u64], first: u64, last: u64) -> bool {
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= marks@.len(),
            forall|i: int| 0 <= i < n ==> !(first <= (#[trigger] marks@[i]) && marks@[i] <= last),
        decreases marks@.len() - n,
    ))]
    while n < marks.len() {
        if first <= marks[n] && marks[n] <= last { return true; }
        n += 1;
    }
    false
}
