//! What a live index holds once staged writes are applied, over the production functions that apply them. A row is
//! whatever `rows_of` reads out of a batch, and `shows` reads out of a table. Two readings are premises, named where they
//! are used: a table shows the batches appended to it (`LiveTable::append_group` over Arrow buffers and the joining
//! `LiveRelation`), and `TableRef` equality is equality of its two names.

use crate::install::{ByTable, decides, follows, holding, laid, names, written};
use vstd::prelude::*;

verus! {

/// The rows of `writes`, one write after the other.
pub open spec fn flat<W, R>(writes: Seq<W>, rows_of: spec_fn(W) -> Seq<R>) -> Seq<R>
    decreases writes.len(),
{
    if writes.len() == 0 { Seq::empty() } else { flat(writes.drop_last(), rows_of) + rows_of(writes.last()) }
}

proof fn flat_push<W, R>(writes: Seq<W>, one: W, rows_of: spec_fn(W) -> Seq<R>)
    ensures flat(writes.push(one), rows_of) == flat(writes, rows_of) + rows_of(one),
{
    assert(writes.push(one).drop_last() =~= writes);
}

/// The rows of `table` once `given` is applied over `before`.
pub open spec fn after<K, W, R>(
    before: spec_fn(K) -> Seq<R>, given: Seq<(K, W)>, rows_of: spec_fn(W) -> Seq<R>, table: K,
) -> Seq<R> {
    before(table) + flat(written(given, table), rows_of)
}

/// Installing one more write adds its rows to its table, after every row there, and nothing anywhere else. With
/// `after(before, [], ..) == before` this makes [`after`] the fold of the writes in log order.
proof fn one_more<K, W, R>(
    before: spec_fn(K) -> Seq<R>, given: Seq<(K, W)>, one: (K, W), rows_of: spec_fn(W) -> Seq<R>, table: K,
)
    ensures
        after(before, given.push(one), rows_of, table) == if one.0 == table {
            after(before, given, rows_of, table) + rows_of(one.1)
        } else {
            after(before, given, rows_of, table)
        },
{
    crate::install::written_push(given, one, table);
    if one.0 == table {
        flat_push(written(given, table), one.1, rows_of);
        assert(after(before, given.push(one), rows_of, table)
            =~= after(before, given, rows_of, table) + rows_of(one.1));
    }
}

proof fn written_join<K, W>(first: Seq<(K, W)>, next: Seq<(K, W)>, table: K)
    ensures written(first + next, table) == written(first, table) + written(next, table),
    decreases next.len(),
{
    if next.len() == 0 {
        assert(first + next =~= first);
        assert(written(first, table) + written(next, table) =~= written(first, table));
    } else {
        written_join(first, next.drop_last(), table);
        assert((first + next).drop_last() =~= first + next.drop_last());
        assert((first + next).last() == next.last());
        assert(written(first + next, table) =~= written(first, table) + written(next, table));
    }
}

proof fn flat_join<W, R>(first: Seq<W>, next: Seq<W>, rows_of: spec_fn(W) -> Seq<R>)
    ensures flat(first + next, rows_of) == flat(first, rows_of) + flat(next, rows_of),
    decreases next.len(),
{
    if next.len() == 0 {
        assert(first + next =~= first);
        assert(flat(first, rows_of) + flat(next, rows_of) =~= flat(first, rows_of));
    } else {
        flat_join(first, next.drop_last(), rows_of);
        assert((first + next).drop_last() =~= first + next.drop_last());
        assert((first + next).last() == next.last());
        assert(flat(first + next, rows_of) =~= flat(first, rows_of) + flat(next, rows_of));
    }
}

/// A promoted group and a replay that takes the same records one group after the other leave the same rows. So a writer
/// that installed a group at once and a successor that replays the log one record at a time agree on every table.
proof fn grouped_is_serial<K, W, R>(
    before: spec_fn(K) -> Seq<R>, first: Seq<(K, W)>, next: Seq<(K, W)>, rows_of: spec_fn(W) -> Seq<R>, table: K,
)
    ensures
        after(before, first + next, rows_of, table)
            == after(|k: K| after(before, first, rows_of, k), next, rows_of, table),
{
    written_join(first, next, table);
    flat_join(written(first, table), written(next, table), rows_of);
    assert(after(before, first + next, rows_of, table)
        =~= after(|k: K| after(before, first, rows_of, k), next, rows_of, table));
}

/// `Installed`, over the production functions in the order `LiveIndex::with_writes` calls them. Every table the writes
/// name comes back once, with the rows it had and then every row the writes hold for it, in order. A table that no write
/// names is not touched and owes no row. A refused table leaves no answer at all.
///
/// `append` is `LiveTable::append_group` on the table's own state. Its premise is that a table shows the rows it had
/// followed by those of the batches appended to it.
fn installed_exactly<K: Copy, W: Copy, L, E, R, Same: Copy + Fn(&K, &K) -> bool, Append: Fn(&K, &Vec<W>) -> Result<L, E>>(
    given: &[(K, W)], same: Same, append: Append,
    Ghost(before): Ghost<spec_fn(K) -> Seq<R>>, Ghost(rows_of): Ghost<spec_fn(W) -> Seq<R>>,
    Ghost(shows): Ghost<spec_fn(L) -> Seq<R>>,
) -> (out: Result<Vec<(K, L)>, E>)
    requires
        decides(same),
        forall|table: &K, writes: &Vec<W>| #[trigger] append.requires((table, writes)),
        forall|table: &K, writes: &Vec<W>, made: L| #[trigger] append.ensures((table, writes), Ok(made))
            ==> shows(made) == before(*table) + flat(writes@, rows_of),
    ensures
        out matches Ok(tables) ==> {
            &&& forall|i: int| 0 <= i < tables@.len() ==>
                shows((#[trigger] tables@[i]).1) == after(before, given@, rows_of, tables@[i].0)
            &&& forall|i: int, j: int| 0 <= i < j < tables@.len() ==>
                (#[trigger] tables@[i]).0 != (#[trigger] tables@[j]).0
            &&& forall|table: K| (forall|i: int| 0 <= i < tables@.len() ==> (#[trigger] tables@[i]).0 != table)
                ==> #[trigger] after(before, given@, rows_of, table) == before(table)
        },
{
    let mut group = ByTable::new();
    let mut i = 0usize;
    assert(given@.take(0) =~= Seq::<(K, W)>::empty());
    while i < given.len()
        invariant
            i <= given@.len(), decides(same), group.groups(given@.take(i as int)),
        decreases given@.len() - i,
    {
        let (table, write) = given[i];
        #[verus_spec(with Ghost(given@.take(i as int)))]
        group.put(table, write, same);
        assert(given@.take(i + 1) =~= given@.take(i as int).push((table, write)));
        i += 1;
    }
    assert(given@.take(i as int) =~= given@);
    proof { group.exact(given@); group.listed(given@); }
    let ghost builds = |table: K, writes: Seq<W>, made: L| shows(made) == before(table) + flat(writes, rows_of);
    let out = #[verus_spec(with Ghost(builds))] group.installed(append);
    proof {
        if let Ok(tables) = &out {
            assert forall|i: int| 0 <= i < tables@.len() implies
                shows((#[trigger] tables@[i]).1) == after(before, given@, rows_of, tables@[i].0) by {
                assert(builds(group.keys()[i], group.of(i), tables@[i].1));
                assert(group.of(i) == written(given@, group.keys()[i]));
            }
            assert forall|i: int, j: int| 0 <= i < j < tables@.len() implies
                (#[trigger] tables@[i]).0 != (#[trigger] tables@[j]).0 by {
                assert(group.keys()[i] != group.keys()[j]);
            }
            assert forall|table: K| (forall|i: int| 0 <= i < tables@.len() ==> (#[trigger] tables@[i]).0 != table)
                implies #[trigger] after(before, given@, rows_of, table) == before(table) by {
                assert(!names(group.keys(), table)) by {
                    if names(group.keys(), table) {
                        let k = choose|k: int| 0 <= k < group.keys().len() && #[trigger] group.keys()[k] == table;
                        assert(tables@[k].0 == table);
                    }
                }
                assert(written(given@, table) == Seq::<W>::empty());
                assert(after(before, given@, rows_of, table) =~= before(table));
            }
        }
    }
    out
}

/// The batches of one table take the row addresses from its row count on, with no hole and no overlap, so no batch hides
/// a row of another.
fn addresses_are_whole<W, B, Batch: Fn(&W) -> Option<(usize, B)>>(
    writes: &[W], first: u32, batch: Batch, Ghost(model): Ghost<spec_fn(W) -> Option<(usize, B)>>,
)
    requires
        forall|write: &W| #[trigger] batch.requires((write,)),
        forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held) ==> held == model(*write),
{
    let out = #[verus_spec(with Ghost(model))] laid(writes, first, batch);
    if let Some((runs, end)) = out {
        let ghost held = holding(writes@, model);
        assert(follows(runs@, held, first, end));
        assert(runs@.len() == held.len());
        assert forall|i: int| 0 <= i < runs@.len() - 1 implies
            #[trigger] runs@[i + 1].0 == runs@[i].0 + held[i].0 by {
            assert(held.take(i + 1).drop_last() =~= held.take(i));
            assert(held.take(i + 1).last() == held[i]);
        }
    }
}

} // verus!
