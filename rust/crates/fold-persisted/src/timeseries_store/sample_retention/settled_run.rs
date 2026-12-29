//! Which settled blocks of a series are packed into one.
//!
//! A read decodes a block as a whole, so a packed block stays within [`MOST_ROWS`] and [`MOST_BYTES`]. A block that is larger
//! by itself stands alone. A [`Run`] holds one version of each start: a block that writes a start again begins another run,
//! so a hold keeps each version. The Verus area `settled_run` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::btree_map_inv};

const MOST_ROWS: usize = 16384;
const MOST_BYTES: u64 = 8 * 1024 * 1024;

/// The rows of some blocks, and the bytes that decoding them takes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Load { pub(super) rows: usize, pub(super) bytes: u64 }

/// Where the next block of a series goes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Place {
    /// It is packed with the blocks before it.
    Joins,
    /// It is the first block of another run.
    Opens,
    /// It is kept as it is.
    Alone,
}

#[cfg(verus_keep_ghost)]
verus! {

/// One block may hold `rows` rows that take `bytes` to decode.
pub(super) closed spec fn packs(rows: int, bytes: int) -> bool { rows <= MOST_ROWS && bytes <= MOST_BYTES }

impl Load {
    pub(super) open spec fn packed(self) -> bool { packs(self.rows as int, self.bytes as int) }

    pub(super) open spec fn packed_with(self, block: Load) -> bool { packs(self.rows + block.rows, self.bytes + block.bytes) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Load {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows == 0, out.bytes == 0, out.packed()))]
    pub(super) fn none() -> Self { Self { rows: 0, bytes: 0 } }

    /// Where `block` goes behind a run that holds `self`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Place::Joins => self.packed_with(block),
            Place::Opens => block.packed() && !self.packed_with(block),
            Place::Alone => !block.packed(),
        },
    ))]
    pub(super) fn place(self, block: Load) -> Place {
        if block.rows > MOST_ROWS || block.bytes > MOST_BYTES { return Place::Alone; }
        if self.rows > MOST_ROWS - block.rows || self.bytes > MOST_BYTES - block.bytes { return Place::Opens; }
        Place::Joins
    }

    /// The run after `block` joined it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.packed_with(block) ==> out.rows == self.rows + block.rows && out.bytes == self.bytes + block.bytes && out.packed(),
    ))]
    pub(super) fn with(self, block: Load) -> Self {
        Self { rows: self.rows.saturating_add(block.rows), bytes: self.bytes.saturating_add(block.bytes) }
    }
}

/// The samples of the blocks packed so far, by their starts.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Run<T> {
    held: BTreeMap<i64, T>,
    load: Load,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a block holds for `start`, in its order.
#[verifier::opaque]
pub(super) open spec fn written<T>(block: Seq<(i64, T)>, start: i64) -> Seq<T>
    decreases block.len(),
{
    if block.len() == 0 {
        Seq::empty()
    } else {
        let rest = written(block.drop_first(), start);
        if block[0].0 == start { seq![block[0].1] + rest } else { rest }
    }
}

/// What a run holds for `start`.
pub(super) open spec fn kept<T>(held: Map<i64, T>, start: i64) -> Seq<T> {
    if held.contains_key(start) { seq![held[start]] } else { Seq::empty() }
}

pub(super) open spec fn climbs<T>(block: Seq<(i64, T)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < block.len() ==> (#[trigger] block[i]).0 < (#[trigger] block[j]).0
}

/// Some start of `block` is held.
pub(super) open spec fn meets<T>(held: Map<i64, T>, block: Seq<(i64, T)>) -> bool {
    exists|i: int| 0 <= i < block.len() && held.contains_key((#[trigger] block[i]).0)
}

proof fn starts_are_ordered()
    ensures obeys_cmp::<i64>(), obeys_cmp_concrete_eq::<i64>(),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
    reveal(obeys_cmp_concrete_eq);
}

proof fn an_absent_start_is_not_written<T>(block: Seq<(i64, T)>, start: i64)
    requires forall|i: int| 0 <= i < block.len() ==> (#[trigger] block[i]).0 != start,
    ensures written(block, start) == Seq::<T>::empty(),
    decreases block.len(),
{
    reveal(written);
    if block.len() > 0 {
        let rest = block.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).0 != start by {
            assert(rest[i] == block[i + 1]);
        }
        an_absent_start_is_not_written(rest, start);
        assert(block[0].0 != start);
    }
}

impl<T> Run<T> {
    pub(super) closed spec fn view(&self) -> Map<i64, T> { self.held@ }

    pub(super) closed spec fn wf(&self) -> bool { btree_map_inv(&self.held) }

    pub(super) closed spec fn weight(&self) -> Load { self.load }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Run<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.wf(), out.view() == Map::<i64, T>::empty(), out.weight().packed(),
    ))]
    pub(super) fn new() -> Self { Self { held: BTreeMap::new(), load: Load::none() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.weight()))]
    pub(super) fn load(&self) -> Load { self.load }

    /// Ends the run, which is then empty, and gives its samples in the order of their starts.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == old(self).view(),
        final(self).wf(), final(self).view() == Map::<i64, T>::empty(), final(self).weight().packed(),
    ))]
    pub(super) fn take(&mut self) -> BTreeMap<i64, T> {
        let mut full = Self::new();
        std::mem::swap(self, &mut full);
        full.held
    }

    /// Whether the starts of `block` ascend and none is held.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out == (climbs(block@) && !meets(self.view(), block@)),
    ))]
    fn admits(&self, block: &[(i64, T)]) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { starts_are_ordered(); }
        let mut next = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= block@.len(),
                self.wf(),
                obeys_cmp::<i64>(), obeys_cmp_concrete_eq::<i64>(),
                forall|i: int, j: int| 0 <= i < j < next ==> (#[trigger] block@[i]).0 < (#[trigger] block@[j]).0,
                forall|i: int| 0 <= i < next ==> !self.view().contains_key((#[trigger] block@[i]).0),
            decreases block@.len() - next,
        ))]
        while next < block.len() {
            #[cfg(verus_keep_ghost)]
            proof! { broadcast use vstd::std_specs::btree::group_btree_axioms; }
            let start = block[next].0;
            if next > 0 && block[next - 1].0 >= start {
                #[cfg(verus_keep_ghost)]
                proof! { assert(block@[next - 1].0 >= block@[next as int].0); }
                return false;
            }
            if self.held.contains_key(&start) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.view().contains_key(block@[next as int].0)); }
                return false;
            }
            next += 1;
        }
        true
    }

    /// Packs `block` into this run: afterwards the run holds for each start what it held and then what the block wrote. The
    /// block comes back, and the run stays as it is, where the run holds one of its starts or its starts do not ascend.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            out is Ok ==> forall|start: i64| #[trigger] kept(final(self).view(), start)
                == kept(old(self).view(), start) + written(block@, start),
            out is Ok && old(self).weight().packed_with(load) ==> final(self).weight().packed(),
            out matches Err(given) ==> {
                &&& given == block && final(self).view() == old(self).view() && final(self).weight() == old(self).weight()
                &&& !climbs(block@) || meets(old(self).view(), block@)
            },
    ))]
    pub(super) fn join(&mut self, load: Load, block: Vec<(i64, T)>) -> Result<(), Vec<(i64, T)>> {
        if !self.admits(block.as_slice()) { return Err(block); }
        let mut block = block;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = block@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            starts_are_ordered();
            assert(whole.take(whole.len() as int) =~= whole);
            assert(whole.skip(whole.len() as int) =~= Seq::<(i64, T)>::empty());
            assert forall|start: i64| #[trigger] kept(self.held@, start)
                == kept(old(self).view(), start) + written(whole.skip(whole.len() as int), start) by {
                reveal(written);
                assert(kept(old(self).view(), start) + Seq::<T>::empty() =~= kept(old(self).view(), start));
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                obeys_cmp::<i64>(), obeys_cmp_concrete_eq::<i64>(),
                self.wf(),
                self.load == old(self).weight(),
                climbs(whole), !meets(old(self).view(), whole),
                block@.len() <= whole.len(),
                block@ == whole.take(block@.len() as int),
                forall|start: i64| #[trigger] kept(self.held@, start)
                    == kept(old(self).view(), start) + written(whole.skip(block@.len() as int), start),
            decreases block@.len(),
        ))]
        while !block.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! { broadcast use vstd::std_specs::btree::group_btree_axioms; }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self.held@;
                let ghost at = block@.len() - 1;
            }
            let (start, sample) = block.pop().unwrap();
            self.held.insert(start, sample);
            #[cfg(verus_keep_ghost)]
            proof! {
                let first = old(self).view();
                let (rest, more) = (whole.skip(at + 1), whole.skip(at));
                assert(whole[at] == (start, sample));
                assert(block@ =~= whole.take(at));
                assert(more[0] == whole[at]);
                assert(more.drop_first() =~= rest);
                assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).0 != start by {
                    assert(rest[i] == whole[at + 1 + i]);
                }
                an_absent_start_is_not_written(rest, start);
                assert(!first.contains_key(whole[at].0));
                assert(self.held@ == before.insert(start, sample));
                assert forall|other: i64| #[trigger] kept(self.held@, other) == kept(first, other) + written(more, other) by {
                    reveal(written);
                    assert(kept(before, other) == kept(first, other) + written(rest, other));
                    if other == start {
                        assert(kept(self.held@, other) =~= kept(first, other) + written(more, other));
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(whole.skip(0) =~= whole); }
        self.load = self.load.with(load);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_that_is_written_again_waits_for_the_next_run() {
        let load = Load { rows: 2, bytes: 5 };
        let mut run = Run::new();
        run.join(load, vec![(1, 'a'), (3, 'b')]).unwrap();
        run.join(load, vec![(0, 'c'), (4, 'd')]).unwrap();
        assert_eq!(run.join(load, vec![(2, 'e'), (3, 'f')]), Err(vec![(2, 'e'), (3, 'f')]));
        assert_eq!(run.load(), Load { rows: 4, bytes: 10 });
        assert_eq!(run.take(), BTreeMap::from([(0, 'c'), (1, 'a'), (3, 'b'), (4, 'd')]));
        assert_eq!(run.load(), Load::none());
        run.join(load, vec![(2, 'e'), (3, 'f')]).unwrap();
        assert_eq!(run.take(), BTreeMap::from([(2, 'e'), (3, 'f')]));
        assert!(run.join(load, vec![(3, 'a'), (3, 'b')]).is_err() && run.join(load, vec![(3, 'a'), (2, 'b')]).is_err());
        assert!(run.take().is_empty());
    }

    #[test]
    fn a_run_takes_blocks_up_to_both_limits() {
        let load = |rows, bytes| Load { rows, bytes };
        let run = load(MOST_ROWS - 2, MOST_BYTES - 2);
        assert_eq!(run.place(load(2, 2)), Place::Joins);
        assert_eq!(run.with(load(2, 2)), load(MOST_ROWS, MOST_BYTES));
        assert_eq!(run.place(load(3, 0)), Place::Opens);
        assert_eq!(run.place(load(0, 3)), Place::Opens);
        assert_eq!(Load::none().place(load(MOST_ROWS, MOST_BYTES)), Place::Joins);
        assert_eq!(Load::none().place(load(MOST_ROWS + 1, 0)), Place::Alone);
        assert_eq!(Load::none().place(load(0, u64::MAX)), Place::Alone);
    }
}
