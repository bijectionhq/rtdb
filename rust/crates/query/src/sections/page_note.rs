//! What a page notes that ends: every item that the read opened, up to the first one that the page left.
//!
//! A page that says that something is left changes when a commit takes that away. So the note holds the first item left too, and
//! a guard over the page meets the commit. Every read that ends a page inside its ranges goes through [`end_page`]. Each kind of
//! read says once which items it opened, which of them come behind the first one left, and which a note holds.
//!
//! The Verus area is `page_note`.

#![allow(unexpected_cfgs)]

#[path = "page_note_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_note_step;
use page_note_step as step;

use rtdb_index::spatial::{LeafRange, clip};
use rtdb_index_witness::clipped;
use rtdb_storage_encoding::index_key::successor;

use crate::sections::ordered_merge::observed::{OrderedRun, observed};
#[cfg(all(verus_keep_ghost, typed_area))]
use crate::sections::ordered_merge::observed::{fixed, held, looked_for, position};
#[cfg(all(verus_keep_ghost, typed_area))]
use crate::sections::ordered_merge::{page::entry, selection::Position};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_index::spatial::{disjoint, within as holds_leaf};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_index_witness::covers;
#[cfg(all(verus_keep_ghost, typed_area))]
use {rtdb_storage_encoding::index_key::{below_successor, extends, lies_in, within}, rtdb_scalar::lex};
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

#[cfg(not(all(verus_keep_ghost, typed_area)))]
pub trait Reading<N, P> {}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// What a commit can write under a read.
pub enum Item {
    /// An entry of an index section.
    Key(Seq<u8>),
    /// The entries of one leaf cell.
    Cell(u64),
}

/// A kind of paged read. `P` names the first item that a page left, and `N` is what the page notes.
pub trait Reading<N, P> {
    spec fn sound(&self) -> bool;

    /// The whole read meets the item.
    spec fn opened(&self, item: Item) -> bool;

    /// The read comes to the item only after the first one left.
    spec fn behind(&self, first: P, item: Item) -> bool;

    spec fn is_left(&self, first: P, item: Item) -> bool;

    /// A commit that writes the item meets the note.
    spec fn holds(&self, note: N, item: Item) -> bool;

    /// The first item left does not come behind itself.
    proof fn the_first_left_is_owed(&self, first: P, item: Item)
        requires self.is_left(first, item),
        ensures self.opened(item), !self.behind(first, item);
}

/// The page depends on the item. `first` is the first item that it left, or none where it read everything or cannot name one.
pub open spec fn owed<N, P, R: Reading<N, P>>(read: R, first: Option<P>, item: Item) -> bool {
    read.opened(item) && match first { Some(first) => !read.behind(first, item), None => true }
}

/// The one rule of a recorded footprint: the note holds everything that the page depends on.
pub open spec fn noted<N, P, R: Reading<N, P>>(read: R, first: Option<P>, note: N) -> bool {
    forall|item: Item| #[trigger] owed(read, first, item) ==> read.holds(note, item)
}

/// Two states of the database that differ in nothing the page depends on.
pub open spec fn agree<N, P, V, R: Reading<N, P>>(
    read: R, first: Option<P>, one: spec_fn(Item) -> V, other: spec_fn(Item) -> V,
) -> bool {
    forall|item: Item| #[trigger] owed(read, first, item) ==> one(item) == other(item)
}

/// The page is the same over two states that agree: it looked at nothing else.
pub open spec fn answers<N, P, V, A, R: Reading<N, P>>(
    read: R, first: Option<P>, page: spec_fn(spec_fn(Item) -> V) -> A,
) -> bool {
    forall|one: spec_fn(Item) -> V, other: spec_fn(Item) -> V| #[trigger] agree(read, first, one, other) ==> page(one) == page(other)
}

/// What the judge goes back on. Commits that meet no part of the note leave the page as it was, so a guard over the page may
/// hold. The judge owes that it finds each written item that the note holds.
pub proof fn commits_beside_the_note_change_no_page<N, P, V, A, R: Reading<N, P>>(
    read: R, first: Option<P>, note: N, page: spec_fn(spec_fn(Item) -> V) -> A,
    recorded: spec_fn(Item) -> V, now: spec_fn(Item) -> V,
)
    requires
        noted(read, first, note),
        answers(read, first, page),
        forall|item: Item| #[trigger] read.holds(note, item) ==> recorded(item) == now(item),
    ensures page(recorded) == page(now),
{
    assert forall|item: Item| #[trigger] owed(read, first, item) implies recorded(item) == now(item) by {
        assert(read.holds(note, item));
    }
    assert(agree(read, first, recorded, now));
}

/// A commit that takes away the first item left meets the note.
pub proof fn the_first_left_is_noted<N, P, R: Reading<N, P>>(read: R, first: P, note: N, item: Item)
    requires noted(read, Some(first), note), read.is_left(first, item),
    ensures read.holds(note, item),
{
    read.the_first_left_is_owed(first, item);
    assert(owed(read, Some(first), item));
}

/// An entry of the run `i` that a page ending at `end` looked for.
pub open spec fn stands(
    runs: Seq<OrderedRun<'_>>, reverse: bool, end: Option<Position>, i: int, suffix: Seq<u8>, tail: Seq<u8>, key: Seq<u8>,
) -> bool {
    &&& 0 <= i < runs.len()
    &&& key == entry(fixed(runs[i]), suffix, tail)
    &&& looked_for(runs[i], reverse, end, suffix, tail)
}

pub open spec fn met(runs: Seq<OrderedRun<'_>>, reverse: bool, end: Option<Position>, key: Seq<u8>) -> bool {
    exists|i: int, suffix: Seq<u8>, tail: Seq<u8>| #[trigger] stands(runs, reverse, end, i, suffix, tail, key)
}

/// An entry of the candidate at `at`.
pub open spec fn of_candidate(runs: Seq<OrderedRun<'_>>, at: Position, i: int, tail: Seq<u8>, key: Seq<u8>) -> bool {
    &&& 0 <= i < runs.len()
    &&& runs[i].place@ == at.1
    &&& key == entry(fixed(runs[i]), at.0, tail)
    &&& within(runs[i].range, key)
}

proof fn no_key_is_before_the_empty_one(key: Seq<u8>)
    ensures !lex::before(key, Seq::<u8>::empty()),
{
    if lex::before(key, Seq::<u8>::empty()) {
        let i = choose|i: int| #[trigger] lex::shared(key, Seq::<u8>::empty(), i) && lex::smaller(key, Seq::<u8>::empty(), i);
        assert(false);
    }
}
}

/// Every kind of paged read has one way to a note, and it keeps the rule.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
pub trait PagedRead<N, P>: Reading<N, P> + Sized {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires self.sound(),
        ensures noted(self, first, out),
    ))]
    fn note(self, first: Option<P>) -> N;
}

/// Ends a page. `first` is the first item that the page left. A page that says that something is left and cannot name it
/// passes none, and notes everything.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires read.sound(),
    ensures noted(read, first, out),
))]
pub(crate) fn end_page<N, P, R: PagedRead<N, P>>(read: R, first: Option<P>) -> N { read.note(first) }

/// An aggregate over ranges in key order. The first item left is an entry of the group whose keys share a prefix.
pub struct GroupsRead { pub ranges: Vec<(Vec<u8>, Vec<u8>)> }

/// A region over its leaves in order. The first item left lies in the cell.
pub struct LeavesRead { pub leaves: Vec<LeafRange> }

/// An ordered page over its runs. The first item left is the candidate at a suffix and a place.
pub struct RunsRead<'r, 'a> { pub runs: &'r [OrderedRun<'a>], pub reverse: bool }

#[cfg(not(all(verus_keep_ghost, typed_area)))]
impl<'p> Reading<Vec<(Vec<u8>, Vec<u8>)>, &'p [u8]> for GroupsRead {}
#[cfg(not(all(verus_keep_ghost, typed_area)))]
impl Reading<Vec<LeafRange>, u64> for LeavesRead {}
#[cfg(not(all(verus_keep_ghost, typed_area)))]
impl<'p> Reading<Vec<(Vec<u8>, Vec<u8>)>, (&'p [u8], &'p [u8])> for RunsRead<'_, '_> {}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
impl<'p> Reading<Vec<(Vec<u8>, Vec<u8>)>, &'p [u8]> for GroupsRead {
    open spec fn sound(&self) -> bool { true }

    open spec fn opened(&self, item: Item) -> bool { item matches Item::Key(key) && covers(self.ranges@, key) }

    open spec fn behind(&self, first: &'p [u8], item: Item) -> bool {
        item matches Item::Key(key) && !extends(key, first@) && !lex::before(key, first@)
    }

    open spec fn is_left(&self, first: &'p [u8], item: Item) -> bool {
        item matches Item::Key(key) && covers(self.ranges@, key) && extends(key, first@)
    }

    open spec fn holds(&self, note: Vec<(Vec<u8>, Vec<u8>)>, item: Item) -> bool {
        item matches Item::Key(key) && covers(note@, key)
    }

    proof fn the_first_left_is_owed(&self, first: &'p [u8], item: Item) {
        assert(!self.behind(first, item));
    }
}

impl Reading<Vec<LeafRange>, u64> for LeavesRead {
    open spec fn sound(&self) -> bool { disjoint(self.leaves@) }

    open spec fn opened(&self, item: Item) -> bool { item matches Item::Cell(cell) && holds_leaf(self.leaves@, cell) }

    open spec fn behind(&self, first: u64, item: Item) -> bool { item matches Item::Cell(cell) && first < cell }

    open spec fn is_left(&self, first: u64, item: Item) -> bool {
        item matches Item::Cell(cell) && holds_leaf(self.leaves@, cell) && cell == first
    }

    open spec fn holds(&self, note: Vec<LeafRange>, item: Item) -> bool {
        item matches Item::Cell(cell) && holds_leaf(note@, cell)
    }

    proof fn the_first_left_is_owed(&self, first: u64, item: Item) {}
}

impl<'p> Reading<Vec<(Vec<u8>, Vec<u8>)>, (&'p [u8], &'p [u8])> for RunsRead<'_, '_> {
    open spec fn sound(&self) -> bool { true }

    open spec fn opened(&self, item: Item) -> bool { item matches Item::Key(key) && met(self.runs@, self.reverse, None, key) }

    open spec fn behind(&self, first: (&'p [u8], &'p [u8]), item: Item) -> bool {
        item matches Item::Key(key) && !met(self.runs@, self.reverse, Some((first.0@, first.1@)), key)
    }

    open spec fn is_left(&self, first: (&'p [u8], &'p [u8]), item: Item) -> bool {
        item matches Item::Key(key)
            && exists|i: int, tail: Seq<u8>| #[trigger] of_candidate(self.runs@, (first.0@, first.1@), i, tail, key)
    }

    open spec fn holds(&self, note: Vec<(Vec<u8>, Vec<u8>)>, item: Item) -> bool {
        item matches Item::Key(key) && held(note@, key)
    }

    proof fn the_first_left_is_owed(&self, first: (&'p [u8], &'p [u8]), item: Item) {
        let at = (first.0@, first.1@);
        let key = item->Key_0;
        let (i, tail) = choose|i: int, tail: Seq<u8>| #[trigger] of_candidate(self.runs@, at, i, tail, key);
        lex::order(at.0, at.0);
        lex::order(at.1, at.1);
        assert(stands(self.runs@, self.reverse, None, i, at.0, tail, key));
        assert(stands(self.runs@, self.reverse, Some(at), i, at.0, tail, key));
    }
}
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl<'p> PagedRead<Vec<(Vec<u8>, Vec<u8>)>, &'p [u8]> for GroupsRead {
    fn note(self, first: Option<&'p [u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost whole = self; }
        let Some(prefix) = step::boundary(self.ranges.len(), first) else { return self.ranges };
        let part = (Vec::new(), successor(prefix));
        let out = clipped(&self.ranges, &part);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert forall|item: Item| #[trigger] owed(whole, first, item) implies
                Reading::<Vec<(Vec<u8>, Vec<u8>)>, &'p [u8]>::holds(&whole, out, item) by {
                let key = item->Key_0;
                no_key_is_before_the_empty_one(key);
                assert(part.0@ =~= Seq::<u8>::empty());
                below_successor(key, prefix@);
                assert(lies_in(part, key));
                assert(covers(out@, key));
            }
        }
        out
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl PagedRead<Vec<LeafRange>, u64> for LeavesRead {
    #[allow(clippy::indexing_slicing, reason = "The single-range path checks the length before taking its only leaf.")]
    fn note(self, first: Option<u64>) -> Vec<LeafRange> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost whole = self; }
        let out = match step::boundary(self.leaves.len(), first) {
            Some(last) if step::single(self.leaves.len()) => {
                let range = self.leaves[0];
                if step::fully_covered(range.first, range.last, last) { return self.leaves; }
                let mut part = Vec::new();
                if let Some((lo, hi)) = step::intersection(range.first, range.last, last) {
                    part.push(LeafRange { first: lo, last: hi });
                }
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    assert forall|item: Item| #[trigger] owed(whole, first, item) implies
                        Reading::<Vec<LeafRange>, u64>::holds(&whole, part, item) by {
                        let cell = item->Cell_0;
                        let i = choose|i: int| 0 <= i < whole.leaves@.len()
                            && rtdb_index::spatial::holds(#[trigger] whole.leaves@[i], cell);
                        assert(i == 0);
                        assert(rtdb_index::spatial::holds(part@[0], cell));
                    }
                }
                part
            }
            Some(last) => clip(self.leaves, Some(LeafRange { first: 0, last })),
            None => self.leaves,
        };
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert(noted(whole, first, out)); }
        out
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl<'p> PagedRead<Vec<(Vec<u8>, Vec<u8>)>, (&'p [u8], &'p [u8])> for RunsRead<'_, '_> {
    fn note(self, first: Option<(&'p [u8], &'p [u8])>) -> Vec<(Vec<u8>, Vec<u8>)> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost whole = self; }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost requested = first; }
        let first = step::run_end(self.runs.len(), first);
        let out = observed(self.runs, self.reverse, first);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert forall|item: Item| #[trigger] owed(whole, requested, item) implies
                Reading::<Vec<(Vec<u8>, Vec<u8>)>, (&'p [u8], &'p [u8])>::holds(&whole, out, item) by {
                let key = item->Key_0;
                let end = position(first);
                assert(whole.runs@.len() > 0) by {
                    if whole.runs@.len() == 0 { assert(!whole.opened(item)); }
                }
                assert(met(whole.runs@, whole.reverse, end, key));
                let (i, suffix, tail) = choose|i: int, suffix: Seq<u8>, tail: Seq<u8>|
                    #[trigger] stands(whole.runs@, whole.reverse, end, i, suffix, tail, key);
                assert(held(out@, entry(fixed(whole.runs@[i]), suffix, tail)));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_read_determines_its_note_and_first_item_types() {
        fn infer<N, P>(_: impl Reading<N, P>) {}

        infer(GroupsRead { ranges: vec![] });
        infer(LeavesRead { leaves: vec![] });
        infer(RunsRead { runs: &[], reverse: false });
    }

    #[test]
    fn one_leaf_range_includes_the_first_cell_left() {
        let read = || LeavesRead { leaves: vec![LeafRange { first: 3, last: 9 }] };
        assert!(end_page(read(), Some(2)).is_empty());
        for last in [3, 5, 9] {
            assert_eq!(end_page(read(), Some(last)), [LeafRange { first: 3, last }]);
        }
        assert_eq!(end_page(read(), Some(u64::MAX)), read().leaves);
        assert!(end_page(LeavesRead { leaves: vec![] }, Some(0)).is_empty());
    }

    #[test]
    fn a_page_notes_the_first_item_that_it_left() {
        let range = |lo: &[u8], hi: &[u8]| (lo.to_vec(), hi.to_vec());
        let ranges = || vec![range(b"ac", b"b"), range(b"cc", b"d"), range(b"ec", b"f")];
        assert_eq!(end_page(GroupsRead { ranges: ranges() }, None::<&[u8]>), ranges());
        // The group `c` begins before the bound `cc`, and its first entry is `cf`.
        assert_eq!(end_page(GroupsRead { ranges: ranges() }, Some(&b"c"[..])), ranges()[..2]);

        let leaves = || vec![LeafRange { first: 2, last: 5 }, LeafRange { first: 8, last: 9 }];
        assert_eq!(end_page(LeavesRead { leaves: leaves() }, None), leaves());
        assert_eq!(end_page(LeavesRead { leaves: leaves() }, Some(8)), [LeafRange { first: 2, last: 5 }, LeafRange { first: 8, last: 8 }]);

        let runs = [OrderedRun { range: range(b"ac", b"b"), suffix_start: 1, place: b"a" }];
        assert_eq!(end_page(RunsRead { runs: &runs, reverse: false }, None), [range(b"ac", b"b")]);
        assert_eq!(end_page(RunsRead { runs: &runs, reverse: false }, Some((&b"m"[..], &b"a"[..]))), [range(b"ac", b"an")]);
    }
}
