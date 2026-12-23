//! The search for a row of a key that can still answer, and the row it uses up.
//!
//! `INTERSECT ALL` and `EXCEPT ALL` give each row of the second input to at most one row of the first. The index holds
//! the second input with a flag at each row, and a search takes the row that it matched, so no later search meets it.
//! `DISTINCT`, `INTERSECT` and `EXCEPT` search the same rows and take none.
//!
//! [`Search`] walks the rows of one key bucket (`row_chains`) and names each row that still stands, once and in input
//! order. The caller asks whether that row equals its key, which can fail or be cancelled, and gives the row that does to
//! [`take`]. Verus area `take_once` proves each step and, in `laws.rs`, that the row found is the first one that stands
//! and is equal. Link area `take_once` proves the two decisions equal to Lean `OuterJoin.standsFor` and
//! `OuterJoin.takenAfter`, over which `Semantics.the_index_answers_intersectAll` and `the_index_answers_exceptAll` prove
//! the set operations.

#![allow(unexpected_cfgs)]

use crate::row_chains::{Chains, Runs};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An item of an index, and whether a search took it.
#[derive(Clone, Copy)]
pub struct Held<T> {
    pub item: T,
    pub taken: bool,
}

/// The place of a search in the rows of a bucket.
#[derive(Clone, Copy)]
pub struct Search {
    /// The next row to look at.
    pub next: Option<usize>,
    /// Whether a row answers only once.
    pub all: bool,
}

#[derive(Clone, Copy)]
pub enum Step {
    /// No row is left.
    Done,
    /// An earlier search took the row.
    Passed,
    /// This row can answer if it equals the key.
    Ask(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

impl Search {
    pub open spec fn fits<T>(self, rows: Chains<Held<T>>) -> bool {
        rows.sound() && (self.next matches Some(row) ==> row < rows.count())
    }

    /// The rows that the search has not looked at, in its order.
    pub open spec fn left<T>(self, rows: Chains<Held<T>>) -> Seq<int> {
        match self.next {
            Some(row) => rows.from(row as int),
            None => Seq::empty(),
        }
    }
}

}

/// Whether a row can still answer.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!all || !taken),
))]
// lean-link: take_once = RTDB.Query.OuterJoin.standsFor
pub fn stands_for(all: bool, taken: bool) -> bool {
    !(all && taken)
}

/// Whether a row is taken once it answered.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (all || taken),
))]
// lean-link: take_once = RTDB.Query.OuterJoin.takenAfter
pub fn taken_after(all: bool, taken: bool) -> bool {
    if all { true } else { taken }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Search {
    /// Looks at the next row.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).fits(*rows),
        ensures
            final(self).fits(*rows), final(self).all == old(self).all,
            match out {
                Step::Done => old(self).left(*rows).len() == 0,
                Step::Passed => {
                    &&& old(self).left(*rows).len() > 0
                    &&& !(!old(self).all || !rows.kept(old(self).left(*rows)[0]).taken)
                    &&& final(self).left(*rows) == old(self).left(*rows).drop_first()
                },
                Step::Ask(row) => {
                    &&& old(self).left(*rows).len() > 0 && row < rows.count()
                    &&& row == old(self).left(*rows)[0]
                    &&& !old(self).all || !rows.kept(row as int).taken
                    &&& final(self).left(*rows) == old(self).left(*rows).drop_first()
                },
            },
    ))]
    pub fn step<T: Copy>(&mut self, rows: &Chains<Held<T>>) -> Step {
        let row = match self.next { Some(row) => row, None => return Step::Done };
        self.next = rows.after(row);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rows.from(row as int)[0] == row);
            assert(self.left(*rows) =~= rows.from(row as int).drop_first());
        }
        if stands_for(self.all, rows.item(row).taken) { Step::Ask(row) } else { Step::Passed }
    }
}

/// Uses up the row that answered, if a row answers only once.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires old(rows).sound(), row < old(rows).chains().count(),
    ensures
        final(rows).sound(), final(rows).chains().count() == old(rows).chains().count(),
        final(rows).chains().kept(row as int).item == old(rows).chains().kept(row as int).item,
        final(rows).chains().kept(row as int).taken == (all || old(rows).chains().kept(row as int).taken),
        forall|other: int| 0 <= other < old(rows).chains().count() && other != row
            ==> #[trigger] final(rows).chains().kept(other) == old(rows).chains().kept(other),
        forall|other: int| 0 <= other < old(rows).chains().count()
            ==> #[trigger] final(rows).chains().from(other) == old(rows).chains().from(other),
        forall|other: int| #[trigger] final(rows).starts(other) == old(rows).starts(other),
))]
pub fn take<T: Copy>(rows: &mut Runs<Held<T>>, row: usize, all: bool) {
    let held = rows.rows().item(row);
    let taken = taken_after(all, held.taken);
    if taken != held.taken { rows.keep(row, Held { item: held.item, taken }); }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn found(rows: &mut Runs<Held<char>>, key: char, all: bool) -> Option<usize> {
        let mut search = Search { next: Some(0), all };
        loop {
            match search.step(rows.rows()) {
                Step::Done => return None,
                Step::Passed => {}
                Step::Ask(row) => if rows.rows().item(row).item == key {
                    take(rows, row, all);
                    return Some(row);
                },
            }
        }
    }

    #[test]
    fn each_row_answers_once_with_all_and_always_without() {
        let mut rows = Runs::new();
        for (row, item) in ['a', 'b', 'a'].into_iter().enumerate() {
            let held = Held { item, taken: false };
            assert_eq!(if row == 0 { rows.start(held) } else { rows.extend(0, held) }, Some(row));
        }
        assert_eq!([(); 3].map(|()| found(&mut rows, 'a', false)), [Some(0); 3]);
        assert_eq!([(); 3].map(|()| found(&mut rows, 'a', true)), [Some(0), Some(2), None]);
        assert_eq!(found(&mut rows, 'b', true), Some(1), "a row that is not equal is passed and stays");
        assert_eq!(found(&mut rows, 'c', true), None);
    }
}
