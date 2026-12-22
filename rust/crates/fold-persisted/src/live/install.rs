//! Which rows an applied group of staged writes adds to each live table: every row its writes hold for the table, in
//! apply order, and no other.
//!
//! [`ByTable`] sorts the writes of a group by table and [`ByTable::installed`] builds each touched table once, from the
//! state it had and its own writes. [`laid`] gives the batches of one table their row addresses. The replay of one record
//! and the promotion of a whole group both come through here (`LiveIndex::with_writes`, `LiveTable::append_group`).
//!
//! [`super::relation::append`] puts those batches after the rows of the table and joins small neighbours. No proof reads
//! inside a batch: that a joined batch holds the rows of its inputs is the contract of the Arrow buffers.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The writes of one group by the table they write. A table is here only once some write names it.
pub(super) struct ByTable<K, W> {
    tables: Vec<K>,
    writes: Vec<Vec<W>>,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// What `given` holds for `table`, in the order it was given.
    pub open spec fn written<K, W>(given: Seq<(K, W)>, table: K) -> Seq<W>
        decreases given.len(),
    {
        if given.len() == 0 {
            Seq::empty()
        } else if given.last().0 == table {
            written(given.drop_last(), table).push(given.last().1)
        } else {
            written(given.drop_last(), table)
        }
    }

    /// `same` decides equality of tables.
    pub open spec fn decides<K, Same: Fn(&K, &K) -> bool>(same: Same) -> bool {
        &&& forall|a: &K, b: &K| #[trigger] same.requires((a, b))
        &&& forall|a: &K, b: &K, out: bool| #[trigger] same.ensures((a, b), out) ==> out == (*a == *b)
    }

    impl<K, W> ByTable<K, W> {
        pub closed spec fn keys(&self) -> Seq<K> { self.tables@ }

        pub closed spec fn of(&self, i: int) -> Seq<W> { self.writes@[i]@ }

        /// Every table of `given` is here once, with exactly the writes `given` holds for it.
        pub closed spec fn groups(&self, given: Seq<(K, W)>) -> bool {
            &&& self.tables@.len() == self.writes@.len()
            &&& forall|i: int, j: int| 0 <= i < j < self.tables@.len() ==>
                #[trigger] self.tables@[i] != #[trigger] self.tables@[j]
            &&& forall|i: int| 0 <= i < self.tables@.len() ==>
                (#[trigger] self.writes@[i])@ == written(given, self.tables@[i])
            &&& forall|n: int| 0 <= n < given.len() ==> names(self.tables@, (#[trigger] given[n]).0)
        }

        /// What [`Self::groups`] says of each table, and of a table no write names.
        pub proof fn exact(&self, given: Seq<(K, W)>)
            requires self.groups(given),
            ensures
                forall|i: int, j: int| 0 <= i < j < self.keys().len() ==>
                    #[trigger] self.keys()[i] != #[trigger] self.keys()[j],
                forall|i: int| 0 <= i < self.keys().len() ==>
                    #[trigger] self.of(i) == written(given, self.keys()[i]),
                forall|table: K| !names(self.keys(), table) ==> #[trigger] written(given, table) == Seq::<W>::empty(),
        {
            assert forall|table: K| !names(self.keys(), table) implies
                #[trigger] written(given, table) == Seq::<W>::empty() by {
                absent(given, self.tables@, table);
            }
        }
    }

    pub open spec fn names<K>(tables: Seq<K>, table: K) -> bool {
        exists|i: int| 0 <= i < tables.len() && #[trigger] tables[i] == table
    }

    /// A table that no write names has no write.
    pub proof fn absent<K, W>(given: Seq<(K, W)>, tables: Seq<K>, table: K)
        requires
            !names(tables, table),
            forall|n: int| 0 <= n < given.len() ==> names(tables, (#[trigger] given[n]).0),
        ensures written(given, table) == Seq::<W>::empty(),
        decreases given.len(),
    {
        if given.len() > 0 {
            let before = given.drop_last();
            assert(given[given.len() - 1] == given.last());
            assert forall|n: int| 0 <= n < before.len() implies names(tables, (#[trigger] before[n]).0) by {
                assert(before[n] == given[n]);
            }
            absent(before, tables, table);
        }
    }

    /// One more write changes its own table only, by itself at the end.
    pub proof fn written_push<K, W>(given: Seq<(K, W)>, one: (K, W), table: K)
        ensures
            written(given.push(one), table) == if one.0 == table { written(given, table).push(one.1) }
                else { written(given, table) },
    {
        assert(given.push(one).drop_last() =~= given);
        assert(given.push(one).last() == one);
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K, W> ByTable<K, W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.groups(Seq::empty())))]
    pub(super) fn new() -> Self {
        Self { tables: Vec::new(), writes: Vec::new() }
    }

    /// Adds the next write of the group.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        with Ghost(given): Ghost<Seq<(K, W)>>
        requires old(self).groups(given), decides(same),
        ensures final(self).groups(given.push((table, write))),
    ))]
    pub(super) fn put<Same: Fn(&K, &K) -> bool>(&mut self, table: K, write: W, same: Same) {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost tables = self.tables@;
            let ghost held = self.writes@;
            let ghost one = (table, write);
            let ghost next = given.push(one);
        }
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                decides(same),
                old(self).groups(given),
                *self == *old(self),
                tables == self.tables@, held == self.writes@,
                one == (table, write), next == given.push(one),
                i <= tables.len(),
                forall|j: int| 0 <= j < i ==> #[trigger] tables[j] != table,
            decreases tables.len() - i,
        ))]
        while i < self.tables.len() {
            if same(&self.tables[i], &table) {
                self.writes[i].push(write);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(tables[i as int] == one.0);
                    assert forall|k: int| 0 <= k < tables.len() implies
                        (#[trigger] self.writes@[k])@ == written(next, tables[k]) by {
                        written_push(given, one, tables[k]);
                        assert(held[k]@ == written(given, tables[k]));
                        if k < i { assert(tables[k] != tables[i as int]); }
                        if k > i { assert(tables[i as int] != tables[k]); }
                    }
                    assert forall|n: int| 0 <= n < next.len() implies names(tables, (#[trigger] next[n]).0) by {
                        if n < given.len() { assert(next[n] == given[n]); } else { assert(tables[i as int] == next[n].0); }
                    }
                }
                return;
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(!names(tables, one.0));
            absent(given, tables, one.0);
        }
        let mut first = Vec::new();
        first.push(write);
        #[cfg(verus_keep_ghost)]
        proof! { assert(first@ =~= Seq::<W>::empty().push(one.1)); }
        self.tables.push(table);
        self.writes.push(first);
        #[cfg(verus_keep_ghost)]
        proof! {
            let last = tables.len() as int;
            assert(self.tables@ =~= tables.push(one.0));
            assert(self.writes@.len() == last + 1 && self.writes@[last]@ == Seq::<W>::empty().push(one.1));
            assert forall|k: int| 0 <= k < self.tables@.len() implies
                (#[trigger] self.writes@[k])@ == written(next, self.tables@[k]) by {
                written_push(given, one, self.tables@[k]);
                if k < last {
                    assert(self.tables@[k] == tables[k] && tables[k] != one.0);
                    assert(self.writes@[k] == held[k] && held[k]@ == written(given, tables[k]));
                }
            }
            assert forall|i: int, j: int| 0 <= i < j < self.tables@.len() implies
                #[trigger] self.tables@[i] != #[trigger] self.tables@[j] by {
                assert(self.tables@[i] == tables[i]);
                if j < last { assert(self.tables@[j] == tables[j]); }
            }
            assert forall|n: int| 0 <= n < next.len() implies names(self.tables@, (#[trigger] next[n]).0) by {
                if n < given.len() {
                    assert(next[n] == given[n]);
                    let k = choose|k: int| 0 <= k < tables.len() && #[trigger] tables[k] == given[n].0;
                    assert(self.tables@[k] == given[n].0);
                } else {
                    assert(self.tables@[last] == next[n].0);
                }
            }
        }
    }

    /// Each table of the group as `append` builds it from all of that table's writes. A refused table refuses the group,
    /// so no caller sees some of the tables.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        with Ghost(builds): Ghost<spec_fn(K, Seq<W>, L) -> bool>
        requires
            self.keys().len() == self.lists(),
            forall|table: &K, writes: &Vec<W>| #[trigger] append.requires((table, writes)),
            forall|table: &K, writes: &Vec<W>, made: L| #[trigger] append.ensures((table, writes), Ok(made))
                ==> builds(*table, writes@, made),
        ensures
            out matches Ok(tables) ==> tables@.len() == self.keys().len()
                && forall|i: int| 0 <= i < tables@.len() ==> (#[trigger] tables@[i]).0 == self.keys()[i]
                    && builds(self.keys()[i], self.of(i), tables@[i].1),
    ))]
    pub(super) fn installed<L, E, Append: Fn(&K, &Vec<W>) -> Result<L, E>>(
        &self, append: Append,
    ) -> Result<Vec<(K, L)>, E>
    where K: Copy {
        let mut built = Vec::with_capacity(self.tables.len());
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.tables@.len(),
                self.tables@.len() == self.writes@.len(),
                built@.len() == i,
                forall|table: &K, writes: &Vec<W>| #[trigger] append.requires((table, writes)),
                forall|table: &K, writes: &Vec<W>, made: L| #[trigger] append.ensures((table, writes), Ok(made))
                    ==> builds(*table, writes@, made),
                forall|j: int| 0 <= j < i ==> (#[trigger] built@[j]).0 == self.tables@[j]
                    && builds(self.tables@[j], self.writes@[j]@, built@[j].1),
            decreases self.tables@.len() - i,
        ))]
        while i < self.tables.len() {
            let table = self.tables[i];
            let made = append(&table, &self.writes[i])?;
            built.push((table, made));
            i += 1;
        }
        Ok(built)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<K, W> ByTable<K, W> {
        pub closed spec fn lists(&self) -> nat { self.writes@.len() }

        pub proof fn listed(&self, given: Seq<(K, W)>)
            requires self.groups(given),
            ensures self.keys().len() == self.lists(),
        {}
    }

    /// The batches of `writes` that hold a row, in order, each with its row count.
    pub open spec fn holding<W, B>(writes: Seq<W>, batch: spec_fn(W) -> Option<(usize, B)>) -> Seq<(usize, B)>
        decreases writes.len(),
    {
        if writes.len() == 0 {
            Seq::empty()
        } else {
            let before = holding(writes.drop_last(), batch);
            match batch(writes.last()) {
                Some(held) => if held.0 > 0 { before.push(held) } else { before },
                None => before,
            }
        }
    }

    pub open spec fn rows<B>(batches: Seq<(usize, B)>) -> nat
        decreases batches.len(),
    {
        if batches.len() == 0 { 0 } else { rows(batches.drop_last()) + batches.last().0 as nat }
    }

    proof fn rows_push<B>(batches: Seq<(usize, B)>, one: (usize, B))
        ensures rows(batches.push(one)) == rows(batches) + one.0,
    {
        assert(batches.push(one).drop_last() =~= batches);
    }

    proof fn rows_grow<W, B>(writes: Seq<W>, batch: spec_fn(W) -> Option<(usize, B)>, count: int)
        requires 0 <= count <= writes.len(),
        ensures rows(holding(writes.take(count), batch)) <= rows(holding(writes, batch)),
        decreases writes.len(),
    {
        if count == writes.len() {
            assert(writes.take(count) =~= writes);
        } else {
            rows_grow(writes.drop_last(), batch, count);
            assert(writes.drop_last().take(count) =~= writes.take(count));
            match batch(writes.last()) {
                Some(held) => if held.0 > 0 { rows_push(holding(writes.drop_last(), batch), held); },
                None => {},
            }
        }
    }

    /// `runs` are `batches` at row addresses that follow each other from `first` to `end`: no address is left out and
    /// none is given twice.
    pub open spec fn follows<B>(runs: Seq<(u32, B)>, batches: Seq<(usize, B)>, first: u32, end: u32) -> bool {
        &&& runs.len() == batches.len()
        &&& end == first + rows(batches)
        &&& forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).1 == batches[i].1
            && runs[i].0 == first + rows(batches.take(i))
    }
}

/// The batches one table takes from `writes`, each at the row address right after the rows before it, and the address
/// after the last. `None` when the addresses run out. A write with no batch, or with an empty one, adds no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(model): Ghost<spec_fn(W) -> Option<(usize, B)>>
    requires
        forall|write: &W| #[trigger] batch.requires((write,)),
        forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held) ==> held == model(*write),
    ensures
        out.is_some() == (first + rows(holding(writes@, model)) <= u32::MAX),
        out matches Some((runs, end)) ==> follows(runs@, holding(writes@, model), first, end),
))]
pub(super) fn laid<W, B, Batch: Fn(&W) -> Option<(usize, B)>>(
    writes: &[W], first: u32, batch: Batch,
) -> Option<(Vec<(u32, B)>, u32)> {
    let mut runs: Vec<(u32, B)> = Vec::with_capacity(writes.len());
    let mut end = first;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(writes@.take(0) =~= Seq::<W>::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= writes@.len(),
            forall|write: &W| #[trigger] batch.requires((write,)),
            forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held)
                ==> held == model(*write),
            follows(runs@, holding(writes@.take(i as int), model), first, end),
        decreases writes@.len() - i,
    ))]
    while i < writes.len() {
        let held = batch(&writes[i]);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = holding(writes@.take(i as int), model);
            let ghost laid_before = runs@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = writes@.take(i + 1);
            assert(next.drop_last() =~= writes@.take(i as int));
            assert(next.last() == writes@[i as int]);
            assert(held == model(writes@[i as int]));
            rows_grow(writes@, model, i + 1);
        }
        if let Some((count, rows_of)) = held {
            if count > 0 {
                #[cfg(verus_keep_ghost)]
                proof! { rows_push(before, (count, rows_of)); }
                if count > (u32::MAX - end) as usize { return None; }
                runs.push((end, rows_of));
                end += count as u32;
                #[cfg(verus_keep_ghost)]
                proof! {
                    let after = before.push((count, rows_of));
                    assert forall|k: int| 0 <= k < runs@.len() implies (#[trigger] runs@[k]).1 == after[k].1
                        && runs@[k].0 == first + rows(after.take(k)) by {
                        assert(after.take(k) =~= before.take(k));
                        if k < before.len() {
                            assert(runs@[k] == laid_before[k]);
                        } else {
                            assert(before.take(k) =~= before);
                        }
                    }
                }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(writes@.take(i as int) =~= writes@); }
    Some((runs, end))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{ByTable, laid};

    #[test]
    fn a_group_builds_each_table_once_from_all_of_its_writes_in_order() {
        let mut group = ByTable::new();
        for (table, write) in [("a", 1), ("b", 2), ("a", 3), ("c", 4), ("b", 5), ("a", 6)] {
            group.put(table, write, |a, b| a == b);
        }
        let built = group.installed(|_, writes| Ok::<_, ()>(writes.clone())).unwrap();
        assert_eq!(built, [("a", vec![1, 3, 6]), ("b", vec![2, 5]), ("c", vec![4])]);
        assert_eq!(group.installed(|table, _| if *table == "c" { Err(*table) } else { Ok(()) }), Err("c"));
    }

    #[test]
    fn every_batch_with_a_row_takes_the_next_addresses() {
        let batch = |write: &Option<usize>| write.map(|rows| (rows, rows));
        assert_eq!(laid(&[Some(2), None, Some(0), Some(3)], 7, batch), Some((vec![(7, 2), (9, 3)], 12)));
        assert_eq!(laid(&[Some(1)], u32::MAX, batch), None);
        assert_eq!(laid(&[Some(1)], u32::MAX - 1, batch), Some((vec![(u32::MAX - 1, 1)], u32::MAX)));
    }
}
