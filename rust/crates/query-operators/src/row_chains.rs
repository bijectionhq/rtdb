//! The rows of one key, linked in input order.
//!
//! An index numbers its rows as they arrive and finds one row of a key. [`Chains`] leads from that row to the others. A
//! link only ever points at a later row, so a walk ends. A walk from the first row of a key meets every row that was
//! appended behind it, once and in order, and no other row (`Chains::append`). Each row also keeps an item of its owner.
//! `verification/verus/row_chains` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// No later row is linked. A row never gets this number.
const END: u32 = u32::MAX;

#[derive(Clone, Copy)]
pub struct Row<T> {
    pub item: T,
    next: u32,
}

/// Rows by number.
pub struct Chains<T> {
    rows: Vec<Row<T>>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Row `at` leads to a later row.
spec fn leads<T>(rows: Seq<Row<T>>, at: int) -> bool {
    0 <= at < rows.len() && at < rows[at].next < rows.len()
}

/// The rows of a walk from `at`.
spec fn walk<T>(rows: Seq<Row<T>>, at: int) -> Seq<int>
    decreases rows.len() - at,
{
    if leads(rows, at) { seq![at] + walk(rows, rows[at].next as int) } else { seq![at] }
}

spec fn linked<T>(rows: Seq<Row<T>>) -> bool {
    &&& rows.len() <= END
    &&& forall|at: int| 0 <= at < rows.len() ==> #[trigger] rows[at].next == END || at < rows[at].next < rows.len()
}

/// `rows` with `item` as its new last row, which the row `behind` leads to.
spec fn extended<T>(rows: Seq<Row<T>>, behind: Option<usize>, item: T) -> Seq<Row<T>> {
    let last = Row { item, next: END };
    match behind {
        Some(at) => rows.update(at as int, Row { item: rows[at as int].item, next: rows.len() as u32 }).push(last),
        None => rows.push(last),
    }
}

impl<T> Chains<T> {
    pub closed spec fn sound(&self) -> bool { linked(self.rows@) }

    pub closed spec fn count(&self) -> nat { self.rows@.len() }

    pub closed spec fn kept(&self, row: int) -> T { self.rows@[row].item }

    /// The rows from `row` on, in the order of a walk.
    pub closed spec fn from(&self, row: int) -> Seq<int> { walk(self.rows@, row) }

    /// `row` leads to no other row yet.
    pub closed spec fn ends(&self, row: int) -> bool { 0 <= row < self.rows@.len() && self.rows@[row].next == END }
}

/// The rows of a walk once a row was appended.
pub open spec fn after_append(before: Seq<int>, behind: Option<usize>, row: int) -> Seq<int> {
    if behind is Some && before.last() == behind->0 { before.push(row) } else { before }
}

proof fn a_walk_is_not_empty<T>(rows: Seq<Row<T>>, at: int)
    ensures walk(rows, at).len() > 0, walk(rows, at)[0] == at,
{}

proof fn a_walk_grows_at_its_end<T>(rows: Seq<Row<T>>, behind: Option<usize>, item: T, at: int)
    requires
        linked(rows), rows.len() < END, 0 <= at < rows.len(),
        behind matches Some(last) ==> last < rows.len() && rows[last as int].next == END,
    ensures walk(extended(rows, behind, item), at) =~= after_append(walk(rows, at), behind, rows.len() as int),
    decreases rows.len() - at,
{
    let more = extended(rows, behind, item);
    let row = rows.len() as int;
    if behind is Some && behind->0 == at {
        assert(!leads(rows, at) && leads(more, at) && more[at].next == row);
        assert(!leads(more, row));
        assert(walk(more, row) =~= seq![row]);
    } else {
        assert(more[at] == rows[at]);
        if leads(rows, at) {
            let next = rows[at].next as int;
            assert(leads(more, at));
            a_walk_grows_at_its_end(rows, behind, item, next);
            a_walk_is_not_empty(rows, next);
            assert(walk(rows, at).last() == walk(rows, next).last());
        } else {
            assert(rows[at].next == END && !leads(more, at));
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy> Chains<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.count() == 0))]
    pub fn new() -> Self { Self { rows: Vec::new() } }

    /// Makes room for `more` rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).count() == old(self).count(), final(self).sound() == old(self).sound(),
        forall|row: int| #[trigger] final(self).kept(row) == old(self).kept(row),
        forall|row: int| #[trigger] final(self).from(row) == old(self).from(row),
    ))]
    pub fn reserve(&mut self, more: usize) { self.rows.reserve(more); }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.count()))]
    pub fn len(&self) -> usize { self.rows.len() }

    /// Appends a row and links it behind the row `behind`, the last one of its key. The row is the first of a new key
    /// when `behind` is `None`. Answers with its number, or with `None` when there is no number left.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), behind matches Some(last) ==> old(self).ends(last as int),
        ensures
            final(self).sound(),
            out is None ==> *final(self) == *old(self),
            out matches Some(row) ==> {
                &&& row == old(self).count() && final(self).count() == old(self).count() + 1
                &&& final(self).ends(row as int) && final(self).from(row as int) =~= seq![row as int]
                &&& final(self).kept(row as int) == item
                &&& forall|other: int| 0 <= other < row ==> #[trigger] final(self).kept(other) == old(self).kept(other)
                &&& forall|other: int| 0 <= other < row ==> #[trigger] final(self).from(other)
                    == after_append(old(self).from(other), behind, row as int)
            },
    ))]
    pub fn append(&mut self, behind: Option<usize>, item: T) -> Option<usize> {
        let row = self.rows.len();
        if row >= END as usize { return None; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.rows@; }
        if let Some(last) = behind {
            let held = self.rows[last].item;
            self.rows[last] = Row { item: held, next: row as u32 };
        }
        self.rows.push(Row { item, next: END });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.rows@ =~= extended(before, behind, item));
            assert(!leads(self.rows@, row as int));
            assert forall|other: int| 0 <= other < row implies #[trigger] self.from(other)
                == after_append(walk(before, other), behind, row as int) by {
                a_walk_grows_at_its_end(before, behind, item, other);
            }
        }
        Some(row)
    }

    /// The row that `row` leads to.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(), row < self.count(),
        ensures match out {
            Some(next) => row < next < self.count() && self.from(row as int) =~= seq![row as int] + self.from(next as int),
            None => self.ends(row as int) && self.from(row as int) =~= seq![row as int],
        },
    ))]
    pub fn after(&self, row: usize) -> Option<usize> {
        let next = self.rows[row].next;
        if next == END { None } else { Some(next as usize) }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires row < self.count(), ensures out == self.kept(row as int)))]
    pub fn item(&self, row: usize) -> T { self.rows[row].item }

    /// Changes what `row` keeps. No link moves.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(), row < old(self).count(),
        ensures
            final(self).sound(), final(self).count() == old(self).count(), final(self).kept(row as int) == item,
            forall|other: int| 0 <= other < old(self).count() && other != row
                ==> #[trigger] final(self).kept(other) == old(self).kept(other),
            forall|other: int| 0 <= other < old(self).count()
                ==> #[trigger] final(self).from(other) == old(self).from(other),
    ))]
    pub fn keep(&mut self, row: usize, item: T) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.rows@; }
        let next = self.rows[row].next;
        self.rows[row] = Row { item, next };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int| 0 <= other < before.len() implies
                #[trigger] self.from(other) == walk(before, other) by {
                an_item_moves_no_link(before, self.rows@, other);
            }
        }
    }

    /// The rows in input order, without what links them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@.len() == self.count()))]
    pub fn into_rows(self) -> Vec<Row<T>> { self.rows }
}

#[cfg(verus_keep_ghost)]
verus! {

proof fn an_item_moves_no_link<T>(before: Seq<Row<T>>, now: Seq<Row<T>>, at: int)
    requires
        before.len() == now.len(), 0 <= at < before.len(),
        forall|i: int| 0 <= i < before.len() ==> #[trigger] now[i].next == before[i].next,
    ensures walk(now, at) == walk(before, at),
    decreases before.len() - at,
{
    assert(now[at].next == before[at].next);
    if leads(before, at) { an_item_moves_no_link(before, now, before[at].next as int); }
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_walk_meets_the_rows_of_its_key_in_input_order() {
        let keys = [3, 1, 3, 3, 2, 1, 3];
        let mut chains = Chains::new();
        let mut last = [None; 4];
        for (row, &key) in keys.iter().enumerate() {
            assert_eq!(chains.append(last[key], key), Some(row));
            last[key] = Some(row);
        }
        chains.keep(3, 9);
        for (first, rows) in [(0, vec![0, 2, 3, 6]), (1, vec![1, 5]), (4, vec![4])] {
            let met: Vec<usize> = std::iter::successors(Some(first), |&row| chains.after(row)).collect();
            assert_eq!(met, rows);
        }
        assert_eq!(chains.len(), 7);
        assert_eq!(chains.into_rows().iter().map(|row| row.item).collect::<Vec<_>>(), [3, 1, 3, 9, 2, 1, 3]);
    }
}
