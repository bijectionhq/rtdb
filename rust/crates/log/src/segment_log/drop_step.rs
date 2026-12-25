//! How far one pass of `SegmentLog::drop_covered` may go.
//!
//! A pass drops the oldest segments first and can stop after any of them. A segment ends where the next one begins, so the
//! log then begins right after the last dropped segment. Whether a recovery may begin there is the writer's to choose, by
//! the end that it passes (`flush::drop_scope`).
//!
//! `verification/verus/covered_drop` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The records through `last` may go: the checkpoint covers them, and the writer needs none of them.
// lean-link: covered_drop = RTDB.System.Multi.RetirementA.dropTail
pub open spec fn may_go(last: u64, covered: u64, through: u64) -> bool {
    last <= covered && last <= through
}

/// The last position before `base`. No record is at position 0.
pub open spec fn last_before(base: u64) -> u64 {
    if base == 0 { 0 } else { (base - 1) as u64 }
}

impl DropPass {
    /// Everything that went could go.
    pub open spec fn sound(self) -> bool {
        &&& self.gone <= self.nexts@.len()
        &&& forall|at: int| 0 <= at < self.gone ==> may_go(last_before(#[trigger] self.nexts@[at]), self.covered, self.through)
    }

    /// The pass has no segment left that may go.
    pub open spec fn over(self) -> bool {
        self.gone == self.nexts@.len() || !may_go(last_before(self.nexts@[self.gone as int]), self.covered, self.through)
    }
}

} // verus!

/// One pass over the tail of a writer, the oldest segment first. Whoever runs it asks for the drop that [`Self::asks`] names and
/// tells the pass by [`Self::went`] only that the drop was confirmed.
pub struct DropPass {
    /// Where the segment after each segment of the tail begins.
    pub nexts: Vec<u64>,
    /// The checkpoint covers every record through here.
    pub covered: u64,
    /// The writer needs no record through here.
    pub through: u64,
    /// How many of the oldest segments went.
    pub gone: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DropPass {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.sound(), out.gone == 0, out.nexts == nexts, out.covered == covered, out.through == through,
    ))]
    pub fn begin(nexts: Vec<u64>, covered: u64, through: u64) -> Self {
        Self { nexts, covered, through, gone: 0 }
    }

    /// The place in the tail of the next segment to drop, and its end. Every older one went.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures
            out is None <==> self.over(),
            out matches Some((at, end)) ==> at == self.gone && end == last_before(self.nexts@[at as int]) && may_go(end, self.covered, self.through),
    ))]
    pub fn asks(&self) -> Option<(usize, u64)> {
        if self.gone >= self.nexts.len() {
            return None;
        }
        match droppable(self.nexts[self.gone], self.covered, self.through) {
            Some(end) => Some((self.gone, end)),
            None => None,
        }
    }

    /// The drop that the pass asked for is confirmed. A pass that asked for none stays as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(),
            final(self).nexts == old(self).nexts, final(self).covered == old(self).covered, final(self).through == old(self).through,
            final(self).gone == if old(self).over() { old(self).gone as int } else { old(self).gone + 1 },
    ))]
    pub fn went(&mut self) {
        if self.asks().is_some() {
            let len = self.nexts.len();
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.gone < len); }
            self.gone += 1;
        }
    }
}

/// The end of a segment whose successor begins at `next_base`, if every record through that end may go.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> end == last_before(next_base) && may_go(end, covered, through),
        out is None ==> !may_go(last_before(next_base), covered, through),
))]
pub(super) fn droppable(next_base: u64, covered: u64, through: u64) -> Option<u64> {
    let end = if next_base == 0 { 0 } else { next_base - 1 };
    if end <= covered && end <= through { Some(end) } else { None }
}
