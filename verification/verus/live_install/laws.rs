//! What follows for a live index from `install::install`, the one production function that adds rows to it, and from the
//! relation of a table. A row is whatever `rows_of` reads out of a batch. The premises are contracts of what the functions
//! are given: a joined Arrow batch holds the rows of its inputs in order, the persistent vector is a sequence, the
//! persistent map of tables is a map, and `TableRef` equality is equality of its two names.

use crate::install::{follows, holding, laid, written};
use crate::relation::{RowsOf, flat, locate, placed, table_rows};
use rtdb_storage_encoding::algebra::fold;
use vstd::prelude::*;

verus! {

proof fn flat_push<W, R>(writes: Seq<W>, one: W, rows_of: spec_fn(W) -> Seq<R>)
    ensures flat(writes.push(one), rows_of) == flat(writes, rows_of) + rows_of(one),
{
    reveal(flat);
    assert(writes.push(one).drop_last() =~= writes);
}

/// The rows of `table` once `given` is applied over `before`: what `install` ensures of every table.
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

spec fn writes_to<K, W>(table: K) -> spec_fn(Seq<(K, W)>) -> Seq<W> { |given: Seq<(K, W)>| written(given, table) }

spec fn write_to<K, W>(table: K) -> spec_fn((K, W)) -> Seq<W> {
    |one: (K, W)| if one.0 == table { seq![one.1] } else { Seq::empty() }
}

proof fn written_join<K, W>(first: Seq<(K, W)>, next: Seq<(K, W)>, table: K)
    ensures written(first + next, table) == written(first, table) + written(next, table),
{
    let (total, of) = (writes_to::<K, W>(table), write_to::<K, W>(table));
    assert forall|given: Seq<(K, W)>| #[trigger] fold::folds_at(total, fold::joining(), of, given) by {
        reveal(written);
        if given.len() > 0 {
            assert(written(given, table) =~= written(given.drop_last(), table) + of(given.last()));
        }
    }
    fold::joining_is_lawful::<W>();
    fold::parts_join(total, fold::joining(), of, first, next);
}

spec fn rows_in<W, R>(rows_of: spec_fn(W) -> Seq<R>) -> spec_fn(Seq<W>) -> Seq<R> { |writes: Seq<W>| flat(writes, rows_of) }

proof fn flat_join<W, R>(first: Seq<W>, next: Seq<W>, rows_of: spec_fn(W) -> Seq<R>)
    ensures flat(first + next, rows_of) == flat(first, rows_of) + flat(next, rows_of),
{
    let total = rows_in(rows_of);
    assert forall|writes: Seq<W>| #[trigger] fold::folds_at(total, fold::joining(), rows_of, writes) by {
        reveal(flat);
    }
    fold::joining_is_lawful::<R>();
    fold::parts_join(total, fold::joining(), rows_of, first, next);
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

/// The batches of one table take the row addresses from its row count on, with no hole and no overlap, so no batch hides
/// a row of another.
fn addresses_are_whole<W, B, Batch: Fn(&W) -> Option<(usize, B)>>(
    writes: &[W], first: u32, batch: Batch, Ghost(model): Ghost<spec_fn(W) -> Option<(usize, B)>>,
)
    requires
        forall|write: &W| #[trigger] batch.requires((write,)),
        forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held) ==> held == model(*write),
{
    let out = #[verus_spec(with Ghost(model))] crate::install::laid(writes, first, batch);
    if let Some((runs, end)) = out {
        let ghost held = holding(writes@, model);
        assert(follows(runs@, held, first, end));
        assert(runs@.len() == held.len());
        assert forall|i: int| 0 <= i < runs@.len() - 1 implies
            #[trigger] runs@[i + 1].0 == runs@[i].0 + held[i].0 by {
            reveal(crate::install::rows);
            assert(held.take(i + 1).drop_last() =~= held.take(i));
            assert(held.take(i + 1).last() == held[i]);
        }
    }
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
        reveal(crate::relation::follows_on);
        reveal(table_rows);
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
