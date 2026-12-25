//! What a batch has told of the deadlines that its writes end, write by write.
//!
//! [`super::removals`] says of one deadline when it is told. Here the batch keeps the tables, the rows and the deadlines that its
//! writes ended, and [`Told::state`] of each deadline is what those steps say.
#![allow(unexpected_cfgs)]

use super::removals::{Gone, Names, Takes, is_told, names};
use crate::seen::Seen;
#[cfg(verus_keep_ghost)]
use super::removals::{self, Step, asked, tells, then};
#[cfg(verus_keep_ghost)]
use rtdb_value::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*};

/// `R` names a row with its table, and `D` a deadline with its row.
pub(super) struct Told<T, R, D> {
    tables: Seen<T>,
    rows: Seen<R>,
    /// Those that ended at a write that left their row in place.
    ended: Seen<D>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn lawful<T: Ord, R: Ord, D: Ord>() -> bool { obeys_cmp::<T>() && obeys_cmp::<R>() && obeys_cmp::<D>() }

/// One write's change, for a deadline that it names. `found` says that the deadline is in the answer to `names`.
pub(super) open spec fn noted(told: removals::Told, names: Names, found: bool) -> removals::Told {
    removals::Told {
        gone: Gone { table: told.gone.table || names is Table, row: told.gone.row || names is Row },
        ended: told.ended || (names is Ended && found),
    }
}

/// Both answer every later write alike.
pub(super) open spec fn alike(a: removals::Told, b: removals::Told) -> bool {
    a.gone.table == b.gone.table && (a.gone.table || (a.gone.row == b.gone.row && (a.gone.row || a.ended == b.ended)))
}

/// What the batch keeps goes on answering as the steps of `removals` do, though it looks nothing up for a row that is gone.
pub(super) proof fn what_is_kept_answers_as_the_steps(kept: removals::Told, by: removals::Told, step: Step)
    requires alike(kept, by),
    ensures
        tells(kept, step) == tells(by, step),
        alike(noted(kept, asked(step.takes, kept.gone), step.ends), then(by, step)),
{}

impl<T: Ord, R: Ord, D: Ord> Told<T, R, D> {
    pub(super) closed spec fn stands(self) -> bool { self.tables.stands() && self.rows.stands() && self.ended.stands() }

    /// What the batch did to `deadline`, to its row and to its table.
    pub(super) closed spec fn state(self, table: T, row: R, deadline: D) -> removals::Told {
        removals::Told { gone: Gone { table: self.tables.has(table), row: self.rows.has(row) }, ended: self.ended.has(deadline) }
    }
}

/// `deadline` is one of `found`.
pub(super) open spec fn among<R, D: Ord>(found: Seq<(R, D)>, deadline: D) -> bool {
    exists|i: int| 0 <= i < found.len() && same((#[trigger] found[i]).1, deadline)
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Ord, R: Ord, D: Ord> Told<T, R, D> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(),
        forall|table: T, row: R, deadline: D| #[trigger] out.state(table, row, deadline)
            == (removals::Told { gone: Gone { table: false, row: false }, ended: false }),
    ))]
    pub(super) fn new() -> Self { Self { tables: Seen::new(), rows: Seen::new(), ended: Seen::new() } }

    /// Which deadlines the judge looks up for a write to `row`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires lawful::<T, R, D>(), self.stands(),
        ensures forall|deadline: D| out == asked(takes, (#[trigger] self.state(*table, *row, deadline)).gone),
    ))]
    pub(super) fn asks(&self, takes: Takes, table: &T, row: &R) -> Names {
        names(takes, Gone { table: self.tables.holds(table), row: self.rows.holds(row) })
    }

    /// Notes a write to `row` of `table` that asked for `names` and `found` these deadlines, each with its row. The answer says
    /// of each whether it is told now.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires lawful::<T, R, D>(), old(self).stands(),
        ensures
            final(self).stands(),
            out@.len() == found@.len(),
            forall|i: int, t: T| 0 <= i < found@.len() ==> #[trigger] out@[i] == {
                let before = #[trigger] old(self).state(t, found@[i].0, found@[i].1);
                !(names is Nothing) && !before.gone.row && !before.ended
            },
            forall|t: T, r: R, d: D| #[trigger] final(self).state(t, r, d) == {
                let before = old(self).state(t, r, d);
                removals::Told {
                    gone: Gone {
                        table: before.gone.table || (names is Table && same(table, t)),
                        row: before.gone.row || (names is Row && same(row, r)),
                    },
                    ended: before.ended || (names is Ended && among(found@, d)),
                }
            },
    ))]
    pub(super) fn note(&mut self, names: Names, table: T, row: R, found: Vec<(R, D)>) -> Vec<bool> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; let ghost all = found@; }
        let mut told = Vec::new();
        let mut next = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *self == before,
                next <= found@.len(),
                told@.len() == next,
                lawful::<T, R, D>(),
                self.stands(),
                forall|i: int| 0 <= i < next ==> #[trigger] told@[i]
                    == (!(names is Nothing) && !self.rows.has(found@[i].0) && !self.ended.has(found@[i].1)),
            decreases found@.len() - next,
        ))]
        while next < found.len() {
            let deadline = &found[next];
            told.push(is_told(names, self.rows.holds(&deadline.0), self.ended.holds(&deadline.1)));
            next += 1;
        }
        match names {
            Names::Nothing => {}
            Names::Row => self.rows.enter(row),
            Names::Table => self.tables.enter(table),
            Names::Ended => {
                let mut left = found;
                #[cfg(verus_keep_ghost)]
                proof! { assert(left@ =~= all.subrange(0, left@.len() as int)); }
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        lawful::<T, R, D>(),
                        self.stands(),
                        self.tables == before.tables,
                        self.rows == before.rows,
                        left@.len() <= all.len(),
                        left@ == all.subrange(0, left@.len() as int),
                        forall|d: D| #[trigger] self.ended.has(d) == (before.ended.has(d)
                            || exists|i: int| left@.len() <= i < all.len() && same((#[trigger] all[i]).1, d)),
                    ensures left@.len() == 0,
                    decreases left@.len(),
                ))]
                while !left.is_empty() {
                    #[cfg(verus_keep_ghost)]
                    proof_decl! { let ghost held = *self; let ghost at = left@.len() - 1; }
                    let Some((_, deadline)) = left.pop() else { break };
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(deadline == all[at].1); assert(left@ =~= all.subrange(0, at)); }
                    self.ended.enter(deadline);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|d: D| #[trigger] self.ended.has(d) == (before.ended.has(d)
                            || exists|i: int| at <= i < all.len() && same((#[trigger] all[i]).1, d)) by {
                            assert(self.ended.has(d) == (held.ended.has(d) || same(all[at].1, d)));
                            if exists|i: int| at <= i < all.len() && same((#[trigger] all[i]).1, d) {
                                let i = choose|i: int| at <= i < all.len() && same((#[trigger] all[i]).1, d);
                                if i > at { assert(held.ended.has(d)); }
                            }
                        }
                    }
                }
            }
        }
        told
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_deadline_is_noted_at_the_first_write_that_ends_it() {
        let mut told = Told::new();
        let at = |role| ("row", ("row", role));
        assert_eq!(told.asks(Takes::Evidence, &"t", &"row"), Names::Ended);
        assert_eq!(told.note(Names::Ended, "t", "row", vec![at("a")]), [true]);
        assert_eq!(told.asks(Takes::Row, &"t", &"row"), Names::Row);
        assert_eq!(told.note(Names::Row, "t", "row", vec![at("a"), at("b")]), [false, true]);
        assert_eq!(told.asks(Takes::Row, &"t", &"row"), Names::Nothing);
        assert_eq!(told.note(Names::Table, "t", "", vec![at("b"), ("other", ("other", "a"))]), [false, true]);
        assert_eq!((told.asks(Takes::Table, &"t", &""), told.asks(Takes::Row, &"u", &"row2")), (Names::Nothing, Names::Row));
    }
}
