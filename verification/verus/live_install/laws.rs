//! What a live index holds once staged writes are applied, over the production functions that apply them. A row is
//! whatever `rows_of` reads out of a batch, and `shows` reads out of a table. What
//! `installed_exactly` asks of an append is what `a_group_is_appended` shows for the relation of a table. The premises
//! left are named where they are used: a joined Arrow batch holds the rows of its inputs in order, the persistent vector
//! is a sequence, and `TableRef` equality is equality of its two names.

use crate::install::{ByTable, decides, follows, holding, laid, names, rows, written};
use crate::relation::{Packing, RowsOf, Stack, add_group, follows_on, joins, locate, placed, table_rows, weighs};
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
/// `append` is `LiveTable::append_group` on the table's own state. It must show the rows the table had followed by those
/// of the batches appended to it: `a_group_is_appended`.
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

/// The rows of a write: those of its batch.
pub open spec fn write_rows<W, B>(model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>) -> spec_fn(W) -> Seq<int> {
    |write: W| match model(write) { Some(held) => rows_of(held.1), None => Seq::empty() }
}

/// A batch says how many rows it holds.
pub open spec fn counted<W, B>(model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>) -> bool {
    forall|write: W| #[trigger] model(write) matches Some(held) ==> held.0 == rows_of(held.1).len()
}

/// The rows of the batches that `laid` places are the rows of the writes, and it counts them.
proof fn held_rows<W, B>(
    writes: Seq<W>, runs: Seq<(u32, B)>, model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>,
)
    requires
        counted(model, rows_of), runs.len() == holding(writes, model).len(),
        forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).1 == holding(writes, model)[i].1,
    ensures
        table_rows(runs, rows_of) == flat(writes, write_rows(model, rows_of)),
        rows(holding(writes, model)) == table_rows(runs, rows_of).len(),
    decreases writes.len(),
{
    if writes.len() > 0 {
        let before = holding(writes.drop_last(), model);
        let held = holding(writes, model);
        let of = write_rows(model, rows_of);
        let last = model(writes.last());
        if last is Some && last->Some_0.0 > 0 {
            assert(held == before.push(last->Some_0));
            assert(held.drop_last() =~= before);
            assert forall|i: int| 0 <= i < runs.drop_last().len() implies
                (#[trigger] runs.drop_last()[i]).1 == before[i].1 by {
                assert(runs.drop_last()[i] == runs[i]);
                assert(held[i] == before[i]);
            }
            held_rows(writes.drop_last(), runs.drop_last(), model, rows_of);
            assert(runs.last().1 == held[runs.len() - 1].1);
            assert(of(writes.last()) == rows_of(runs.last().1));
        } else {
            assert(held == before);
            held_rows(writes.drop_last(), runs, model, rows_of);
            assert(of(writes.last()) =~= Seq::<int>::empty());
            assert(flat(writes, of) =~= flat(writes.drop_last(), of));
        }
    }
}

/// Every placed batch starts where the rows before it end.
proof fn laid_follows_on<W, B>(
    writes: Seq<W>, runs: Seq<(u32, B)>, first: u32, end: u32, model: spec_fn(W) -> Option<(usize, B)>,
    rows_of: RowsOf<B>,
)
    requires counted(model, rows_of), follows(runs, holding(writes, model), first, end),
    ensures follows_on(runs, first as int, rows_of),
{
    assert forall|i: int| 0 <= i < runs.len() implies
        (#[trigger] runs[i]).0 == first + table_rows(runs.take(i), rows_of).len() by {
        prefix_rows(writes, runs, i, model, rows_of);
    }
}

proof fn prefix_rows<W, B>(
    writes: Seq<W>, runs: Seq<(u32, B)>, count: int, model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>,
)
    requires
        counted(model, rows_of), runs.len() == holding(writes, model).len(), 0 <= count <= runs.len(),
        forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).1 == holding(writes, model)[i].1,
    ensures rows(holding(writes, model).take(count)) == table_rows(runs.take(count), rows_of).len(),
    decreases writes.len(),
{
    let held = holding(writes, model);
    if count == runs.len() {
        assert(held.take(count) =~= held);
        assert(runs.take(count) =~= runs);
        held_rows(writes, runs, model, rows_of);
    } else {
        let before = holding(writes.drop_last(), model);
        let last = model(writes.last());
        if last is Some && last->Some_0.0 > 0 {
            assert(held == before.push(last->Some_0));
            let shorter = runs.drop_last();
            assert forall|i: int| 0 <= i < shorter.len() implies (#[trigger] shorter[i]).1 == before[i].1 by {
                assert(shorter[i] == runs[i]);
                assert(held[i] == before[i]);
            }
            prefix_rows(writes.drop_last(), shorter, count, model, rows_of);
            assert(shorter.take(count) =~= runs.take(count));
            assert(before.take(count) =~= held.take(count));
        } else {
            assert(held == before);
            prefix_rows(writes.drop_last(), runs, count, model, rows_of);
        }
    }
}

/// The relation of a table after a group: the rows it had, at the addresses they had, and then every row of the writes in
/// order. `None` when the addresses run out, before any edit. These are the calls of `LiveTable::append_group`. The
/// one-batch path, `append_relation_batch`, is `add_group` alone.
fn a_group_is_appended<
    W, B, T: Stack<(u32, B)>, S: Stack<u32>, Batch: Fn(&W) -> Option<(usize, B)>, Weigh: Copy + Fn(&B) -> (usize, u8),
    Join: Copy + Fn(&T, usize) -> Option<B>, Run: Copy + Fn(&[(u32, B)], usize) -> Option<(usize, B)>,
    Share: Copy + Fn(&B) -> B,
>(
    writes: &[W], row_count: u32, batch: Batch, batches: &mut T, starts: &mut S, pack: bool,
    packing: Packing<Weigh, Join, Run, Share>,
    Ghost(model): Ghost<spec_fn(W) -> Option<(usize, B)>>, Ghost(rows_of): Ghost<RowsOf<B>>,
) -> (out: Option<u32>)
    requires
        counted(model, rows_of),
        placed(old(batches).contents(), old(starts).contents(), rows_of),
        row_count == table_rows(old(batches).contents(), rows_of).len(),
        forall|write: &W| #[trigger] batch.requires((write,)),
        forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held) ==> held == model(*write),
        weighs(packing.weigh, rows_of), joins(packing.join, rows_of),
        forall|new: &[(u32, B)], from: usize| from < new@.len() ==> #[trigger] packing.run.requires((new, from)),
        forall|new: &[(u32, B)], from: usize, end: usize, joined: B|
            #[trigger] packing.run.ensures((new, from), Some((end, joined))) && from < new@.len() ==>
                from < end <= new@.len()
                    && rows_of(joined) == table_rows(new@.subrange(from as int, end as int), rows_of),
        forall|one: &B| #[trigger] packing.share.requires((one,)),
        forall|one: &B, other: B| #[trigger] packing.share.ensures((one,), other) ==> rows_of(other) == rows_of(*one),
    ensures
        placed(final(batches).contents(), final(starts).contents(), rows_of),
        match out {
            Some(end) => {
                let before = table_rows(old(batches).contents(), rows_of);
                let after = table_rows(final(batches).contents(), rows_of);
                &&& after == before + flat(writes@, write_rows(model, rows_of))
                &&& end == after.len()
                &&& forall|row: int| 0 <= row < before.len() ==> #[trigger] after[row] == before[row]
            },
            None => final(batches).contents() == old(batches).contents(),
        },
{
    let placing = #[verus_spec(with Ghost(model))] laid(writes, row_count, batch);
    let Some((incoming, end)) = placing else { return None; };
    proof {
        laid_follows_on(writes@, incoming@, row_count, end, model, rows_of);
        held_rows(writes@, incoming@, model, rows_of);
    }
    #[verus_spec(with Ghost(rows_of))]
    add_group(batches, starts, incoming.as_slice(), pack, packing);
    Some(end)
}

/// The rows of one batch stand together, from its first address on.
proof fn row_at<B>(batches: Seq<(u32, B)>, index: int, offset: int, rows_of: RowsOf<B>)
    requires 0 <= index < batches.len(), 0 <= offset < rows_of(batches[index].1).len(),
    ensures
        table_rows(batches.take(index), rows_of).len() + offset < table_rows(batches, rows_of).len(),
        table_rows(batches, rows_of)[table_rows(batches.take(index), rows_of).len() + offset]
            == rows_of(batches[index].1)[offset],
{
    let upto = batches.take(index + 1);
    assert(upto =~= batches.take(index).push(batches[index]));
    crate::relation::rows_push(batches.take(index), batches[index], rows_of);
    assert(upto + batches.skip(index + 1) =~= batches);
    crate::relation::rows_join(upto, batches.skip(index + 1), rows_of);
}

/// A lookup reads the row that stands at its address, in whichever batch joining has put it.
fn a_row_is_found<B>(
    starts: &[u32], row: u32, Ghost(batches): Ghost<Seq<(u32, B)>>, Ghost(rows_of): Ghost<RowsOf<B>>,
) -> (out: Option<(usize, u32)>)
    requires placed(batches, starts@, rows_of), row < table_rows(batches, rows_of).len(),
    ensures
        out matches Some((index, offset)) && index < batches.len() && offset < rows_of(batches[index as int].1).len()
            && rows_of(batches[index as int].1)[offset as int] == table_rows(batches, rows_of)[row as int],
{
    let out = locate(starts, row);
    proof {
        assert(batches.len() > 0);
        assert(starts@[0] == batches[0].0);
        assert(batches.take(0).len() == 0);
        assert(out is Some);
        let index = out->Some_0.0 as int;
        let offset = out->Some_0.1 as int;
        assert(starts@[index] == batches[index].0);
        assert(batches.take(index + 1) =~= batches.take(index).push(batches[index]));
        crate::relation::rows_push(batches.take(index), batches[index], rows_of);
        if index + 1 < batches.len() {
            assert(starts@[index + 1] == batches[index + 1].0);
        } else {
            assert(batches.take(index + 1) =~= batches);
        }
        row_at(batches, index, offset, rows_of);
    }
    out
}

} // verus!
