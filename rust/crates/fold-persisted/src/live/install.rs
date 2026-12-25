//! Which rows an applied group of staged writes adds to each live table: every row its writes hold for the table, in
//! apply order, and no other.
//!
//! [`install`] is the one way to add rows to the live tables. [`ByTable`] sorts the writes of a group by table and
//! [`ByTable::installed`] builds each touched table once, from the state it had and its own writes. [`laid`] gives the batches of one table their row addresses. The replay of one record
//! and the promotion of a whole group both come through here (`LiveIndex::with_writes`, `LiveTable::append_group`).
//!
//! [`super::relation::append`] puts those batches after the rows of the table and joins small neighbours. No proof reads
//! inside a batch: that a joined batch holds the rows of its inputs is the contract of the Arrow buffers.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::relation::flat;
use rtdb_value::keyed::Tables;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::keyed::owned;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// The writes of one group by the table they write. A table is here only once some write names it.
pub(super) struct ByTable<K, W> {
    tables: Vec<K>,
    writes: Vec<Vec<W>>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

    /// The rows a table shows. A table that is not there shows none.
    pub open spec fn rows_shown<L, R>(held: Option<L>, shows: spec_fn(L) -> Seq<R>) -> Seq<R> {
        match held { Some(table) => shows(table), None => Seq::empty() }
    }

    /// `append` gives a table with the rows of the one it is given, and then those of the writes, in order.
    pub open spec fn appends<K, W, L, E, R, Append: Fn(Option<&L>, &K, &Vec<W>) -> Result<L, E>>(
        append: Append, rows_of: spec_fn(W) -> Seq<R>, shows: spec_fn(L) -> Seq<R>,
    ) -> bool {
        &&& forall|held: Option<&L>, table: &K, writes: &Vec<W>| #[trigger] append.requires((held, table, writes))
        &&& forall|held: Option<&L>, table: &K, writes: &Vec<W>, made: L|
            #[trigger] append.ensures((held, table, writes), Ok(made))
                ==> shows(made) == rows_shown(owned(held), shows) + flat(writes@, rows_of)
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub type BuildModel<K, W, L> = spec_fn(K, Seq<W>, L) -> bool;
    pub type NamesModel<S, K, W> = spec_fn(S) -> Seq<(K, W)>;
    pub type RowsModel<W> = spec_fn(W) -> Seq<int>;
    pub type ShowsModel<L> = spec_fn(L) -> Seq<int>;
    pub type BatchModel<W, B> = spec_fn(W) -> Option<(usize, B)>;
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<K, W> ByTable<K, W> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.groups(Seq::empty())))]
    fn new() -> Self {
        Self { tables: Vec::new(), writes: Vec::new() }
    }

    /// Adds the next write of the group.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        with Ghost(given): Ghost<Seq<(K, W)>>
        requires old(self).groups(given), decides(same),
        ensures final(self).groups(given.push((table, write))),
    ))]
    fn put<Same: Fn(&K, &K) -> bool>(&mut self, table: K, write: W, same: Same) {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost tables = self.tables@;
            let ghost held = self.writes@;
            let ghost one = (table, write);
            let ghost next = given.push(one);
        }
        let mut i = 0usize;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(!names(tables, one.0));
            absent(given, tables, one.0);
        }
        let mut first = Vec::new();
        first.push(write);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(first@ =~= Seq::<W>::empty().push(one.1)); }
        self.tables.push(table);
        self.writes.push(first);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        with Ghost(builds): Ghost<BuildModel<K, W, L>>
        requires
            self.keys().len() == self.lists(),
            forall|held: Option<&L>, table: &K, writes: &Vec<W>| #[trigger] append.requires((held, table, writes)),
            forall|held: Option<&L>, table: &K, writes: &Vec<W>, made: L|
                #[trigger] append.ensures((held, table, writes), Ok(made)) && owned(held) == tables.held(*table)
                    ==> builds(*table, writes@, made),
        ensures
            out matches Ok(built) ==> built@.len() == self.keys().len()
                && forall|i: int| 0 <= i < built@.len() ==> (#[trigger] built@[i]).0 == self.keys()[i]
                    && builds(self.keys()[i], self.of(i), built@[i].1),
    ))]
    fn installed<L, E, M: Tables<K, L>, Append: Fn(Option<&L>, &K, &Vec<W>) -> Result<L, E>>(
        &self, tables: &M, append: Append,
    ) -> Result<Vec<(K, L)>, E>
    where K: Copy {
        let mut built: Vec<(K, L)> = Vec::with_capacity(self.tables.len());
        let mut i = 0usize;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self.tables@.len(),
                self.tables@.len() == self.writes@.len(),
                built@.len() == i,
                forall|held: Option<&L>, table: &K, writes: &Vec<W>| #[trigger] append.requires((held, table, writes)),
                forall|held: Option<&L>, table: &K, writes: &Vec<W>, made: L|
                    #[trigger] append.ensures((held, table, writes), Ok(made)) && owned(held) == tables.held(*table)
                        ==> builds(*table, writes@, made),
                forall|j: int| 0 <= j < i ==> (#[trigger] built@[j]).0 == self.tables@[j]
                    && builds(self.tables@[j], self.writes@[j]@, built@[j].1),
            decreases self.tables@.len() - i,
        ))]
        while i < self.tables.len() {
            let table = self.tables[i];
            let made = append(tables.get(&table), &table, &self.writes[i])?;
            built.push((table, made));
            i += 1;
        }
        Ok(built)
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

    pub open spec fn total_named<S, K, W, Named: Fn(&S) -> Vec<(K, W)>>(named: Named) -> bool {
        &&& forall|write: &S| #[trigger] named.requires((write,))
        &&& forall|write: &S, a: Vec<(K, W)>, b: Vec<(K, W)>|
            #[trigger] named.ensures((write,), a) && #[trigger] named.ensures((write,), b) ==> a@ == b@
    }

    pub open spec fn names_of_fn<S, K, W, Named: Fn(&S) -> Vec<(K, W)>>(named: Named) -> NamesModel<S, K, W> {
        |write: S| choose|list: Seq<(K, W)>| exists|v: Vec<(K, W)>| named.ensures((&write,), v) && v@ == list
    }

    proof fn total_named_projects<S, K, W, Named: Fn(&S) -> Vec<(K, W)>>(named: Named)
        requires total_named(named),
        ensures
            forall|write: &S, list: Vec<(K, W)>| #[trigger] named.ensures((write,), list) ==> list@ == names_of_fn(named)(*write),
    {
        assert forall|write: &S, list: Vec<(K, W)>| #[trigger] named.ensures((write,), list)
            implies list@ == names_of_fn(named)(*write) by {
            assert(exists|v: Vec<(K, W)>| named.ensures((write,), v) && v@ == list@);
            assert(exists|l: Seq<(K, W)>| exists|v: Vec<(K, W)>| named.ensures((write,), v) && v@ == l);
            let c = names_of_fn(named)(*write);
            let v0 = choose|v: Vec<(K, W)>| named.ensures((write,), v) && v@ == c;
            assert(named.ensures((write,), v0));
        }
    }
}

/// Adds the rows of `writes` to `tables`: every table then shows the rows it had, followed by every row that the writes
/// hold for it, in order. So a table that no write names shows what it showed. A refused table refuses the group, and
/// `tables` is left as it was. `named` lists the tables of one write with what it holds for each.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        decides(same), total_named(named),
        forall|held: Option<&L>, table: &K, writes: &Vec<W>| #[trigger] append.requires((held, table, writes)),
    ensures
        out is Ok ==> forall|rows_of: RowsModel<W>, shows: ShowsModel<L>| #[trigger] appends(append, rows_of, shows) ==>
            forall|table: K| rows_shown(#[trigger] final(tables).held(table), shows)
                == rows_shown(old(tables).held(table), shows) + flat(written(flat(writes@, names_of_fn(named)), table), rows_of),
        out is Err ==> *final(tables) == *old(tables),
))]
pub(super) fn install<
    S, K: Copy, W: Copy, L, E, M: Tables<K, L>, Named: Fn(&S) -> Vec<(K, W)>,
    Same: Copy + Fn(&K, &K) -> bool, Append: Fn(Option<&L>, &K, &Vec<W>) -> Result<L, E>,
>(tables: &mut M, writes: &[S], named: Named, same: Same, append: Append) -> Result<(), E> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost names_of = names_of_fn(named); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { total_named_projects(named); }
    let mut group = ByTable::new();
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(writes@.take(0) =~= Seq::<S>::empty()); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= writes@.len(), decides(same), group.groups(flat(writes@.take(i as int), names_of)),
            forall|write: &S| #[trigger] named.requires((write,)),
            forall|write: &S, list: Vec<(K, W)>| #[trigger] named.ensures((write,), list) ==> list@ == names_of(*write),
        decreases writes@.len() - i,
    ))]
    while i < writes.len() {
        let list = named(&writes[i]);
        let mut j = 0usize;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost given = flat(writes@.take(i as int), names_of); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(given + list@.take(0) =~= given); }
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant j <= list@.len(), decides(same), group.groups(given + list@.take(j as int)),
            decreases list@.len() - j,
        ))]
        while j < list.len() {
            let (table, write) = list[j];
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert((given + list@.take(j as int)).push((table, write)) =~= given + list@.take(j + 1));
            }
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(with Ghost(given + list@.take(j as int))))]
            group.put(table, write, same);
            j += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(list@.take(j as int) =~= list@);
            assert(writes@.take(i + 1).drop_last() =~= writes@.take(i as int));
            assert(writes@.take(i + 1).last() == writes@[i as int]);
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost given = flat(writes@, names_of);
        let ghost before = |table: K| old(tables).held(table);
        let ghost builds = |table: K, list: Seq<W>, made: L|
            forall|rows_of: RowsModel<W>, shows: ShowsModel<L>| #[trigger] appends(append, rows_of, shows) ==>
                shows(made) == rows_shown(before(table), shows) + flat(list, rows_of);
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(writes@.take(i as int) =~= writes@);
        group.exact(given);
        group.listed(given);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(with Ghost(builds)))]
    let built = group.installed(&*tables, append);
    let mut built = match built { Ok(built) => built, Err(error) => return Err(error) };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = built@; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(all.take(all.len() as int) =~= all);
        assert forall|a: int, b: int| 0 <= a < b < all.len() implies (#[trigger] all[a]).0 != (#[trigger] all[b]).0 by {
            assert(group.keys()[a] != group.keys()[b]);
        }
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            built@.len() <= all.len(), built@ == all.take(built@.len() as int),
            forall|a: int, b: int| 0 <= a < b < all.len() ==> (#[trigger] all[a]).0 != (#[trigger] all[b]).0,
            forall|k: int| built@.len() <= k < all.len() ==>
                tables.held((#[trigger] all[k]).0) == Some(all[k].1),
            forall|table: K| (forall|k: int| built@.len() <= k < all.len() ==> (#[trigger] all[k]).0 != table)
                ==> #[trigger] tables.held(table) == before(table),
        decreases built@.len(),
    ))]
    while built.len() > 0 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost last = built@.len() - 1; }
        if let Some((table, made)) = built.pop() {
            tables.set(table, made);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(built@ =~= all.take(last));
                assert(all[last] == (table, made));
                assert forall|k: int| last <= k < all.len() implies
                    tables.held((#[trigger] all[k]).0) == Some(all[k].1) by {
                    if k > last { assert(all[last].0 != all[k].0); }
                }
                assert forall|other: K| (forall|k: int| last <= k < all.len() ==> (#[trigger] all[k]).0 != other)
                    implies #[trigger] tables.held(other) == before(other) by {
                    assert(all[last].0 != other);
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|rows_of: RowsModel<W>, shows: ShowsModel<L>| #[trigger] appends(append, rows_of, shows) implies
            forall|table: K| rows_shown(#[trigger] tables.held(table), shows)
                == rows_shown(before(table), shows) + flat(written(given, table), rows_of) by {
            assert forall|table: K| rows_shown(#[trigger] tables.held(table), shows)
                == rows_shown(before(table), shows) + flat(written(given, table), rows_of) by {
                if names(group.keys(), table) {
                    let k = choose|k: int| 0 <= k < group.keys().len() && #[trigger] group.keys()[k] == table;
                    assert(all[k].0 == table);
                    assert(builds(group.keys()[k], group.of(k), all[k].1));
                    assert(group.of(k) == written(given, group.keys()[k]));
                } else {
                    assert forall|k: int| 0 <= k < all.len() implies (#[trigger] all[k]).0 != table by {
                        assert(group.keys()[k] == all[k].0);
                    }
                    assert(written(given, table) == Seq::<W>::empty());
                    assert(rows_shown(before(table), shows) + flat(written(given, table), rows_of)
                        =~= rows_shown(before(table), shows));
                }
            }
        }
    }
    Ok(())
}

/// The batches one table takes from `writes`, each at the row address right after the rows before it, and the address
/// after the last. `None` when the addresses run out. A write with no batch, or with an empty one, adds no row.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    with Ghost(model): Ghost<BatchModel<W, B>>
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
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(writes@.take(0) =~= Seq::<W>::empty()); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost before = holding(writes@.take(i as int), model);
            let ghost laid_before = runs@;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let next = writes@.take(i + 1);
            assert(next.drop_last() =~= writes@.take(i as int));
            assert(next.last() == writes@[i as int]);
            assert(held == model(writes@[i as int]));
            rows_grow(writes@, model, i + 1);
        }
        if let Some((count, rows_of)) = held {
            if count > 0 {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { rows_push(before, (count, rows_of)); }
                if count > (u32::MAX - end) as usize { return None; }
                runs.push((end, rows_of));
                end += count as u32;
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(writes@.take(i as int) =~= writes@); }
    Some((runs, end))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::collections::BTreeMap;

    use super::{Tables, install, laid};

    impl Tables<&'static str, Vec<i32>> for BTreeMap<&'static str, Vec<i32>> {
        fn get(&self, table: &&'static str) -> Option<&Vec<i32>> { BTreeMap::get(self, table) }
        fn set(&mut self, table: &'static str, made: Vec<i32>) { self.insert(table, made); }
    }

    #[test]
    fn a_group_adds_each_row_once_and_a_refused_table_changes_none() {
        let mut tables = BTreeMap::from([("a", vec![0]), ("d", vec![9])]);
        let group = [vec![("a", 1), ("b", 2)], vec![], vec![("a", 3), ("c", 4)], vec![("b", 5), ("a", 6)]];
        let append = |refused: &'static str| move |held: Option<&Vec<i32>>, table: &&'static str, writes: &Vec<i32>| {
            if *table == refused { return Err(refused); }
            Ok(held.into_iter().flatten().chain(writes).copied().collect::<Vec<_>>())
        };
        let before = tables.clone();
        assert_eq!(install(&mut tables, &group, Vec::clone, |a, b| a == b, append("c")), Err("c"));
        assert_eq!(tables, before);
        assert_eq!(install(&mut tables, &group, Vec::clone, |a, b| a == b, append("")), Ok(()));
        assert_eq!(tables, BTreeMap::from([("a", vec![0, 1, 3, 6]), ("b", vec![2, 5]), ("c", vec![4]), ("d", vec![9])]));
    }

    #[test]
    fn every_batch_with_a_row_takes_the_next_addresses() {
        let batch = |write: &Option<usize>| write.map(|rows| (rows, rows));
        assert_eq!(laid(&[Some(2), None, Some(0), Some(3)], 7, batch), Some((vec![(7, 2), (9, 3)], 12)));
        assert_eq!(laid(&[Some(1)], u32::MAX, batch), None);
        assert_eq!(laid(&[Some(1)], u32::MAX - 1, batch), Some((vec![(u32::MAX - 1, 1)], u32::MAX)));
    }
}
