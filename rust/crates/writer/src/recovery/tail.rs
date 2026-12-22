//! The fenced segments between the root a recovery opens from and the segment it continues.
//!
//! A walk goes from the newest segment to older ones. [`FencedTail`] takes a segment only where the walk stands, at the
//! position before the oldest segment it holds, and gives the segments up only together with a root that reaches them.
//! So a recovery has every record between its root and its own segment, each in one segment. The Verus area
//! `recovery_tail` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The segments walked so far, newest first. Every position from `low` up to the segment the walk began below is in one.
pub(crate) struct FencedTail<S> {
    newest_first: Vec<S>,
    low: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<S> FencedTail<S> {
    pub closed spec fn segments(&self) -> Seq<S> { self.newest_first@ }

    pub closed spec fn low(&self) -> u64 { self.low }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> FencedTail<S> {
    /// Nothing walked yet, below a segment whose first position is `top`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.low() == top, out.segments() == Seq::<S>::empty(),
    ))]
    pub(crate) fn below(top: u64) -> Self {
        Self { newest_first: Vec::new(), low: top }
    }

    /// Takes `segment`, which holds `base` to `end`, or nothing when `end` is before `base`. Answers `false`, taking
    /// nothing, unless it ends right before the oldest segment held.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (0 < base <= end + 1 && end + 1 == old(self).low()),
            out ==> final(self).low() == base && final(self).segments() == old(self).segments().push(segment),
            !out ==> final(self).low() == old(self).low() && final(self).segments() == old(self).segments(),
    ))]
    pub(crate) fn extend(&mut self, segment: S, base: u64, end: u64) -> bool {
        if base == 0 || base > self.low || end.checked_add(1) != Some(self.low) { return false; }
        self.newest_first.push(segment);
        self.low = base;
        true
    }

    /// The root to open from and the segments to replay over it, oldest first. `None` when `through`, the last position
    /// the root covers, leaves positions below the oldest segment that neither holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (0 < self.low() <= through + 1),
            out matches Some((opened, tail)) ==> {
                &&& opened == root
                &&& tail@.len() == self.segments().len()
                &&& forall|i: int| 0 <= i < tail@.len() ==> #[trigger] tail@[i] == self.segments()[tail@.len() - 1 - i]
            },
    ))]
    pub(crate) fn opened<R>(self, root: R, through: u64) -> Option<(R, Vec<S>)> {
        if self.low == 0 || through < self.low - 1 { return None; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost walked = self.segments(); }
        let mut rest = self.newest_first;
        let mut tail = Vec::with_capacity(rest.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                rest@.len() + tail@.len() == walked.len(),
                forall|i: int| 0 <= i < rest@.len() ==> #[trigger] rest@[i] == walked[i],
                forall|i: int| 0 <= i < tail@.len() ==> #[trigger] tail@[i] == walked[walked.len() - 1 - i],
            decreases rest@.len(),
        ))]
        while !rest.is_empty() {
            let oldest = rest.pop().expect("a nonempty tail");
            tail.push(oldest);
        }
        Some((root, tail))
    }
}
