//! The rows of one key, linked in input order.
//!
//! An index numbers its rows as they arrive and finds one row of a key. [`Chains`] leads from that row to the others. A
//! link only ever points at a later row, so a walk ends. A walk from the first row of a key meets every row that was
//! appended behind it, once and in order, and no other row (`Chains::append`). Each row also keeps an item of its owner.
//!
//! An index is built through [`Runs`], which alone knows the last row of each key. A new row goes behind the last row of
//! the key whose first row it is given, and the rows of every other key stay as they were (`Runs::extend`). So an index that
//! starts each new key and extends each known one leads from the first row of a key to exactly the rows of that key
//! (`laws.rs` `a_key_leads_to_exactly_its_rows`), on whatever page they came.
//! `verification/verus/row_chains` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// No later row is linked. A row never gets this number.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const END: u32 = u32::MAX;

#[derive(Clone, Copy)]
pub struct Row<T> {
    pub item: T,
    next: u32,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<T> Row<T> {
    pub closed spec fn value(self) -> T { self.item }
}
}

/// Rows by number.
pub struct Chains<T> {
    rows: Vec<Row<T>>,
}

/// The rows of an index while it grows.
pub struct Runs<T> {
    rows: Chains<T>,
    /// The last row so far of the run that a row starts, or `END` at a row that starts none.
    last: Vec<u32>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Row `at` leads to a later row.
spec fn leads<T>(rows: Seq<Row<T>>, at: int) -> bool {
    0 <= at < rows.len() && at < rows[at].next < rows.len()
}

/// The rows of a walk from `at`.
#[verifier::opaque]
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

impl<T> Runs<T> {
    pub closed spec fn chains(&self) -> Chains<T> { self.rows }

    /// `row` is the first of its key.
    pub closed spec fn starts(&self, row: int) -> bool { 0 <= row < self.last@.len() && self.last@[row] != END }

    /// The rows of a sound index are sound.
    pub proof fn its_chains_are_sound(self)
        requires self.sound(),
        ensures self.chains().sound(),
    {}

    /// Each first row knows the end of its own walk, and no two walks share an end.
    pub closed spec fn sound(&self) -> bool {
        &&& self.rows.sound()
        &&& self.last@.len() == self.rows.count()
        &&& forall|row: int| #[trigger] self.starts(row) ==> {
            &&& self.rows.ends(self.last@[row] as int)
            &&& self.rows.from(row).last() == self.last@[row]
        }
        &&& forall|a: int, b: int| #[trigger] self.starts(a) && #[trigger] self.starts(b) && a != b
            ==> self.last@[a] != self.last@[b]
    }
}

/// The rows of a walk once a row was appended.
pub open spec fn after_append(before: Seq<int>, behind: Option<usize>, row: int) -> Seq<int> {
    if behind is Some && before.last() == behind->0 { before.push(row) } else { before }
}

proof fn a_walk_is_not_empty<T>(rows: Seq<Row<T>>, at: int)
    ensures walk(rows, at).len() > 0, walk(rows, at)[0] == at,
{
    reveal(walk);
}

proof fn a_walk_grows_at_its_end<T>(rows: Seq<Row<T>>, behind: Option<usize>, item: T, at: int)
    requires
        linked(rows), rows.len() < END, 0 <= at < rows.len(),
        behind matches Some(last) ==> last < rows.len() && rows[last as int].next == END,
    ensures walk(extended(rows, behind, item), at) =~= after_append(walk(rows, at), behind, rows.len() as int),
    decreases rows.len() - at,
{
    reveal(walk);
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
        forall|row: int| #[trigger] final(self).ends(row) == old(self).ends(row),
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
            out is Some <==> old(self).count() < u32::MAX,
            out is None ==> *final(self) == *old(self),
            out matches Some(row) ==> {
                &&& row == old(self).count() && final(self).count() == old(self).count() + 1
                &&& final(self).ends(row as int) && final(self).from(row as int) =~= seq![row as int]
                &&& final(self).kept(row as int) == item
                &&& forall|other: int| 0 <= other < row ==> #[trigger] final(self).kept(other) == old(self).kept(other)
                &&& forall|other: int| 0 <= other < row ==> #[trigger] final(self).from(other)
                    == after_append(old(self).from(other), behind, row as int)
                &&& forall|other: int| old(self).ends(other) && behind != Some(other as usize)
                    ==> #[trigger] final(self).ends(other)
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
            assert(self.from(row as int) =~= seq![row as int]) by { reveal(walk); }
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
        #[cfg(verus_keep_ghost)]
        proof! { reveal(walk); }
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
            forall|other: int| #[trigger] final(self).ends(other) == old(self).ends(other),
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@.len() == self.count(),
        forall|row: int| 0 <= row < self.count() ==> #[trigger] out@[row].value() == self.kept(row),
    ))]
    pub fn into_rows(self) -> Vec<Row<T>> { self.rows }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy> Runs<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.chains().count() == 0))]
    pub fn new() -> Self { Self { rows: Chains::new(), last: Vec::new() } }

    /// Makes room for `more` rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).chains().count() == old(self).chains().count(),
            forall|row: int| #[trigger] final(self).chains().kept(row) == old(self).chains().kept(row),
            forall|row: int| #[trigger] final(self).chains().from(row) == old(self).chains().from(row),
            forall|row: int| #[trigger] final(self).starts(row) == old(self).starts(row),
    ))]
    pub fn reserve(&mut self, more: usize) {
        self.rows.reserve(more);
        self.last.reserve(more);
        #[cfg(verus_keep_ghost)]
        proof! { the_ends_stay(*old(self), *self); }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.chains().count()))]
    pub fn len(&self) -> usize { self.rows.len() }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.chains(), self.sound() ==> out.sound()))]
    pub fn rows(&self) -> &Chains<T> { &self.rows }

    /// Appends the first row of a new key. Answers with its number, or with `None` when there is no number left.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(),
            out is Some <==> old(self).chains().count() < u32::MAX,
            out is None ==> *final(self) == *old(self),
            out matches Some(row) ==> {
                &&& row == old(self).chains().count() && final(self).chains().count() == row + 1
                &&& final(self).starts(row as int) && final(self).chains().from(row as int) =~= seq![row as int]
                &&& final(self).chains().kept(row as int) == item
                &&& forall|other: int| 0 <= other < row
                    ==> #[trigger] final(self).chains().kept(other) == old(self).chains().kept(other)
                &&& forall|other: int| old(self).starts(other) ==> #[trigger] final(self).starts(other)
                    && final(self).chains().from(other) == old(self).chains().from(other)
                &&& forall|other: int| #[trigger] final(self).starts(other) ==> other == row || old(self).starts(other)
            },
    ))]
    pub fn start(&mut self, item: T) -> Option<usize> {
        let row = match self.rows.append(None, item) { Some(row) => row, None => return None };
        self.last.push(row as u32);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int| #[trigger] self.starts(other) implies
                self.rows.ends(self.last@[other] as int) && self.rows.from(other).last() == self.last@[other]
                && (other != row ==> old(self).starts(other) && self.last@[other] == old(self).last@[other]
                    && self.last@[other] < row) by {
                if other != row {
                    assert(self.last@[other] == old(self).last@[other]);
                    assert(old(self).starts(other));
                    assert(old(self).rows.ends(old(self).last@[other] as int));
                }
            }
        }
        Some(row)
    }

    /// Appends a row behind the last one of the key whose first row is `first`.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), old(self).starts(first as int),
        ensures
            final(self).sound(),
            out is Some <==> old(self).chains().count() < u32::MAX,
            out is None ==> *final(self) == *old(self),
            out matches Some(row) ==> {
                &&& row == old(self).chains().count() && final(self).chains().count() == row + 1
                &&& final(self).chains().from(first as int) == old(self).chains().from(first as int).push(row as int)
                &&& final(self).chains().kept(row as int) == item
                &&& forall|other: int| 0 <= other < row
                    ==> #[trigger] final(self).chains().kept(other) == old(self).chains().kept(other)
                &&& forall|other: int| old(self).starts(other) ==> #[trigger] final(self).starts(other)
                &&& forall|other: int| #[trigger] final(self).starts(other) ==> old(self).starts(other)
                &&& forall|other: int| old(self).starts(other) && other != first
                    ==> #[trigger] final(self).chains().from(other) == old(self).chains().from(other)
            },
    ))]
    pub fn extend(&mut self, first: usize, item: T) -> Option<usize> {
        let behind = self.last[first] as usize;
        let row = match self.rows.append(Some(behind), item) { Some(row) => row, None => return None };
        self.last[first] = row as u32;
        self.last.push(END);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int| #[trigger] self.starts(other) implies old(self).starts(other)
                && self.rows.ends(self.last@[other] as int) && self.rows.from(other).last() == self.last@[other]
                && (other != first ==> self.last@[other] == old(self).last@[other] && self.last@[other] != row) by {
                assert(other != row);
                assert(old(self).starts(other) && old(self).starts(first as int));
                if other != first {
                    assert(old(self).last@[other] != behind);
                    assert(old(self).rows.ends(old(self).last@[other] as int));
                }
            }
            assert forall|other: int| old(self).starts(other) implies #[trigger] self.starts(other) by {}
        }
        Some(row)
    }

    /// Changes what `row` keeps. No row changes its key or its place.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(), row < old(self).chains().count(),
        ensures
            final(self).sound(), final(self).chains().count() == old(self).chains().count(),
            final(self).chains().kept(row as int) == item,
            forall|other: int| 0 <= other < old(self).chains().count() && other != row
                ==> #[trigger] final(self).chains().kept(other) == old(self).chains().kept(other),
            forall|other: int| 0 <= other < old(self).chains().count()
                ==> #[trigger] final(self).chains().from(other) == old(self).chains().from(other),
            forall|other: int| #[trigger] final(self).starts(other) == old(self).starts(other),
    ))]
    pub fn keep(&mut self, row: usize, item: T) {
        self.rows.keep(row, item);
        #[cfg(verus_keep_ghost)]
        proof! { the_ends_stay(*old(self), *self); }
    }

    /// The rows of an index that grows no more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.sound(), ensures out == self.chains(), out.sound()))]
    pub fn finish(self) -> Chains<T> { self.rows }
}

#[cfg(verus_keep_ghost)]
verus! {

/// An index whose walks and whose last rows are the same is as sound as before.
proof fn the_ends_stay<T>(before: Runs<T>, now: Runs<T>)
    requires
        before.sound(), now.rows.sound(), now.last@ == before.last@, now.rows.count() == before.rows.count(),
        forall|row: int| 0 <= row < before.rows.count() ==> #[trigger] now.rows.from(row) == before.rows.from(row),
        forall|row: int| #[trigger] now.rows.ends(row) == before.rows.ends(row),
    ensures now.sound(), forall|row: int| #[trigger] now.starts(row) == before.starts(row),
{
    assert forall|row: int| #[trigger] now.starts(row) implies {
        &&& now.rows.ends(now.last@[row] as int)
        &&& now.rows.from(row).last() == now.last@[row]
    } by {
        assert(before.starts(row));
        assert(now.rows.from(row) == before.rows.from(row));
    }
    assert forall|a: int, b: int| #[trigger] now.starts(a) && #[trigger] now.starts(b) && a != b
        implies now.last@[a] != now.last@[b] by {
        assert(before.starts(a) && before.starts(b));
    }
}

proof fn an_item_moves_no_link<T>(before: Seq<Row<T>>, now: Seq<Row<T>>, at: int)
    requires
        before.len() == now.len(), 0 <= at < before.len(),
        forall|i: int| 0 <= i < before.len() ==> #[trigger] now[i].next == before[i].next,
    ensures walk(now, at) == walk(before, at),
    decreases before.len() - at,
{
    reveal(walk);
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
        let mut runs = Runs::new();
        assert!(runs.last.is_empty());
        let mut firsts = [None; 4];
        for (row, &key) in keys.iter().enumerate() {
            let appended = match firsts[key] {
                Some(first) => runs.extend(first, key),
                None => { firsts[key] = Some(row); runs.start(key) }
            };
            assert_eq!(appended, Some(row));
        }
        runs.reserve(8);
        runs.keep(3, 9);
        let chains = runs.finish();
        for (first, rows) in [(0, vec![0, 2, 3, 6]), (1, vec![1, 5]), (4, vec![4])] {
            let met: Vec<usize> = std::iter::successors(Some(first), |&row| chains.after(row)).collect();
            assert_eq!(met, rows);
        }
        assert_eq!(chains.len(), 7);
        assert_eq!(chains.into_rows().iter().map(|row| row.item).collect::<Vec<_>>(), [3, 1, 3, 9, 2, 1, 3]);
    }
}
