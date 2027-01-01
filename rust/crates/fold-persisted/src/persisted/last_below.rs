//! The last row at or below a position, over rows that are met in any order.
//!
//! The row of a batch says when a version was written. The rows stand in live segments and in files whose pages may overlap,
//! so no search by halves finds the last one. A search meets the rows as they come. It asks for the files and the pages one
//! after another, and passes over those whose rows cannot beat the one it holds. The Verus area `last_below` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last row met so far whose key is at or below `target`, as its key and what the caller keeps of it. The key is an IID
/// as a big-endian number, which orders as the IID does.
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(T))]
pub(crate) struct LastBelow<T> {
    pub(crate) target: u128,
    pub(crate) best: Option<(u128, T)>,
}

/// The files of a table or the pages of a file, each with the highest key that it can show. `next` is the first one that no
/// search has decided about.
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(P))]
pub(crate) struct Parts<P> {
    pub(crate) parts: Vec<(u128, P)>,
    pub(crate) next: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> LastBelow<T> {
    /// A row of `key` would be taken: it lies at or below the target and above the row that is held.
    pub(crate) open spec fn wanted(self, key: u128) -> bool {
        key <= self.target && (self.best matches Some(held) ==> held.0 < key)
    }

    /// No row at or below `upper` can be wanted any more, because the row that is held lies there or above.
    pub(crate) open spec fn settled(self, upper: u128) -> bool { self.best matches Some(held) && upper <= held.0 }

    /// `later` is the same search after more rows. What this one wants no more, that one doesn't either.
    pub(crate) open spec fn goes_on(self, later: Self) -> bool {
        &&& later.target == self.target
        &&& self.best matches Some(held) ==> (later.best matches Some(next) && held.0 <= next.0)
    }
}

impl<P> Parts<P> {
    /// A search with the state `last` passes over every part from `from` up to `to`.
    pub(crate) open spec fn passed<T>(self, last: LastBelow<T>, from: int, to: int) -> bool {
        forall|i: int| from <= i < to ==> last.settled((#[trigger] self.parts@[i]).0)
    }
}

/// The row at the place `row` of a page has the key `at`.
pub(crate) open spec fn has_key<E, F: Fn(usize) -> Result<u128, E>>(key: F, row: usize, at: u128) -> bool {
    call_ensures(key, (row,), Ok::<u128, E>(at))
}

/// The search has met the row at the place `row` of a page.
pub(crate) closed spec fn has_met<E, F: Fn(usize) -> Result<u128, E>>(last: LastBelow<usize>, key: F, row: usize) -> bool {
    exists|at: u128| #[trigger] has_key(key, row, at) && !last.wanted(at)
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> LastBelow<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.target == target, out.best is None))]
    pub(crate) fn new(target: u128) -> Self { Self { target, best: None } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.wanted(key)))]
    fn wants(&self, key: u128) -> bool {
        key <= self.target && match &self.best { Some((held, _)) => *held < key, None => true }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.settled(upper)))]
    fn settles(&self, upper: u128) -> bool {
        match &self.best { Some((held, _)) => upper <= *held, None => false }
    }

    /// Meets a row of `key`, and reads it with `row` only where the search wants it. Afterwards it is wanted no more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(row, ()),
        ensures
            old(self).goes_on(*final(self)),
            out is Err ==> final(self).best == old(self).best,
            out is Ok ==> !final(self).wanted(key),
            out is Ok && !old(self).wanted(key) ==> final(self).best == old(self).best,
            out is Ok && old(self).wanted(key) ==> (final(self).best matches Some(held) && held.0 == key
                && call_ensures(row, (), Ok::<T, E>(held.1))),
    ))]
    pub(crate) fn meet<E, F: FnOnce() -> Result<T, E>>(&mut self, key: u128, row: F) -> Result<(), E> {
        if !self.wants(key) { return Ok(()); }
        match row() {
            Ok(read) => {
                self.best = Some((key, read));
                Ok(())
            }
            Err(refused) => Err(refused),
        }
    }

    /// The next part that can still hold the last row. None where every part is read or passed over.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(parts).next <= old(parts).parts@.len(),
        ensures
            final(parts).parts@ == old(parts).parts@,
            old(parts).next <= final(parts).next <= final(parts).parts@.len(),
            match out {
                Some(part) => {
                    &&& old(parts).next < final(parts).next
                    &&& final(parts).parts@[final(parts).next - 1].1 == part
                    &&& final(parts).passed(*self, old(parts).next as int, final(parts).next - 1)
                },
                None => {
                    &&& final(parts).next == final(parts).parts@.len()
                    &&& final(parts).passed(*self, old(parts).next as int, final(parts).next as int)
                },
            },
    ))]
    pub(crate) fn next<P: Copy>(&self, parts: &mut Parts<P>) -> Option<P> {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                parts.parts@ == old(parts).parts@,
                old(parts).next <= parts.next <= parts.parts@.len(),
                parts.passed(*self, old(parts).next as int, parts.next as int),
            decreases parts.parts@.len() - parts.next,
        ))]
        while parts.next < parts.parts.len() {
            let held = &parts.parts[parts.next];
            let upper = held.0;
            let part = held.1;
            parts.next += 1;
            if !self.settles(upper) { return Some(part); }
        }
        None
    }

    /// The last row at or below the target of all that the search met, or none where it met none there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match self.best { Some(held) => out == Some(held.1), None => out is None },
    ))]
    pub(crate) fn into_row(self) -> Option<T> {
        match self.best { Some((_, row)) => Some(row), None => None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LastBelow<usize> {
    /// Meets the `rows` rows of a page, whose keys `key` reads, and keeps the place of the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|row: usize| row < rows ==> #[trigger] call_requires(key, (row,)),
        ensures out matches Ok(last) ==> {
            &&& last.target == target
            &&& forall|row: usize| row < rows ==> #[trigger] has_met(last, key, row)
            &&& last.best matches Some(held) ==> held.0 <= target && held.1 < rows && has_key(key, held.1, held.0)
        },
    ))]
    pub(crate) fn of_page<E, F: Fn(usize) -> Result<u128, E>>(target: u128, rows: usize, key: F) -> Result<Self, E> {
        let mut last = Self::new(target);
        let mut row = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                row <= rows,
                last.target == target,
                forall|r: usize| r < rows ==> #[trigger] call_requires(key, (r,)),
                forall|r: usize| r < row ==> #[trigger] has_met(last, key, r),
                last.best matches Some(held) ==> held.0 <= target && held.1 < row && has_key(key, held.1, held.0),
            decreases rows - row,
        ))]
        while row < rows {
            let at = match key(row) { Ok(at) => at, Err(refused) => return Err(refused) };
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = last; }
            if last.wants(at) { last.best = Some((at, row)); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(has_key(key, row, at));
                assert forall|r: usize| r <= row implies #[trigger] has_met(last, key, r) by {
                    if r < row {
                        assert(has_met(before, key, r));
                        let own = choose|own: u128| #[trigger] has_key(key, r, own) && !before.wanted(own);
                        assert(has_key(key, r, own) && !last.wanted(own));
                    }
                }
            }
            row += 1;
        }
        Ok(last)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P> Parts<P> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.parts@ == parts@, out.next == 0))]
    pub(crate) fn of(parts: Vec<(u128, P)>) -> Self { Self { parts, next: 0 } }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn rows_in_any_order_leave_the_last_one_at_or_below_the_target() {
        let mut last = LastBelow::new(10);
        for (key, row) in [(4, 'a'), (11, 'b'), (9, 'c'), (7, 'd'), (9, 'e')] { last.meet(key, || Ok::<_, ()>(row)).unwrap(); }
        assert!(last.settles(9) && !last.settles(10));
        assert_eq!(last.into_row(), Some('c'));
        assert_eq!(LastBelow::<()>::new(3).into_row(), None);
    }

    #[test]
    fn a_row_is_read_only_where_it_is_wanted_and_a_refusal_changes_nothing() {
        let mut last = LastBelow::new(10);
        assert_eq!(last.meet(5, || Err('x')), Err('x'));
        last.meet(5, || Ok::<_, char>('a')).unwrap();
        assert_eq!(last.meet(5, || Err('x')), Ok(()));
        assert_eq!(last.meet(11, || Err('x')), Ok(()));
        assert_eq!(last.into_row(), Some('a'));
    }

    #[test]
    fn a_page_answers_the_place_of_its_last_row() {
        let keys = [4_u128, 11, 9, 7];
        let last = LastBelow::of_page(10, keys.len(), |row| Ok::<_, ()>(keys[row])).unwrap();
        assert_eq!(last.best, Some((9, 2)));
        assert_eq!(LastBelow::of_page(3, keys.len(), |row| Ok::<_, ()>(keys[row])).unwrap().best, None);
        assert_eq!(LastBelow::of_page(3, 1, |_| Err('x')).err(), Some('x'));
    }

    #[test]
    fn a_part_is_passed_over_only_where_it_cannot_beat_the_held_row() {
        let mut parts = Parts::of(vec![(9, 'a'), (5, 'b'), (7, 'c'), (5, 'd')]);
        let mut last = LastBelow::new(9);
        assert_eq!(last.next(&mut parts), Some('a'));
        last.meet(5, || Ok::<_, ()>(())).unwrap();
        assert_eq!(last.next(&mut parts), Some('c'));
        assert_eq!(last.next(&mut parts), None);
    }
}
