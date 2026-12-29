//! An index that starts each new key and extends each known one leads from a key to exactly its rows.

use crate::row_chains::{Row, Runs};
use vstd::prelude::*;

verus! {

/// A payload updated during the build is read at its original input position after the links are discarded.
fn finish_after_update<T: Copy>(runs: Runs<T>, at: usize, item: T) -> (rows: Vec<Row<T>>)
    requires runs.sound(), at < runs.chains().count(),
    ensures
        rows@.len() == runs.chains().count(),
        rows@[at as int].value() == item,
        forall|i: int| 0 <= i < rows@.len() && i != at
            ==> #[trigger] rows@[i].value() == runs.chains().kept(i),
{
    let mut index = runs;
    index.keep(at, item);
    let chains = index.finish();
    chains.into_rows()
}

/// The rows of `key` in input order, where row `i` has the key `keys[i]`.
#[verifier::opaque]
pub open spec fn rows_of<K>(keys: Seq<K>, key: K) -> Seq<int>
    decreases keys.len(),
{
    if keys.len() == 0 {
        Seq::empty()
    } else if keys.last() == key {
        rows_of(keys.drop_last(), key).push(keys.len() - 1)
    } else {
        rows_of(keys.drop_last(), key)
    }
}

/// One row starts each key, and its walk is the rows of the key.
pub open spec fn indexed<T, K>(runs: Runs<T>, keys: Seq<K>) -> bool {
    &&& runs.sound() && runs.chains().count() == keys.len()
    &&& forall|first: int| #[trigger] runs.starts(first)
        ==> 0 <= first < keys.len() && runs.chains().from(first) == rows_of(keys, keys[first])
    &&& forall|a: int, b: int| #[trigger] runs.starts(a) && #[trigger] runs.starts(b) && keys[a] == keys[b] ==> a == b
    &&& forall|row: int| 0 <= row < keys.len()
        ==> exists|first: int| #[trigger] runs.starts(first) && keys[first] == #[trigger] keys[row]
}

/// The rows of a key are the rows that have it, each once and in input order.
pub proof fn a_key_leads_to_exactly_its_rows<K>(keys: Seq<K>, key: K)
    ensures
        forall|at: int| 0 <= at < rows_of(keys, key).len()
            ==> 0 <= #[trigger] rows_of(keys, key)[at] < keys.len() && keys[rows_of(keys, key)[at]] == key,
        forall|a: int, b: int| 0 <= a < b < rows_of(keys, key).len()
            ==> #[trigger] rows_of(keys, key)[a] < #[trigger] rows_of(keys, key)[b],
        forall|row: int| 0 <= row < keys.len() && #[trigger] keys[row] == key ==> rows_of(keys, key).contains(row),
    decreases keys.len(),
{
    reveal(rows_of);
    if keys.len() > 0 {
        let rest = keys.drop_last();
        let (before, rows) = (rows_of(rest, key), rows_of(keys, key));
        a_key_leads_to_exactly_its_rows(rest, key);
        assert forall|at: int| 0 <= at < rows.len() implies
            0 <= #[trigger] rows[at] < keys.len() && keys[rows[at]] == key by {
            if at < before.len() {
                assert(rows[at] == before[at]);
                assert(rest[before[at]] == keys[before[at]]);
            }
        }
        assert forall|a: int, b: int| 0 <= a < b < rows.len() implies #[trigger] rows[a] < #[trigger] rows[b] by {
            assert(rows[a] == before[a]);
            if b < before.len() { assert(rows[b] == before[b]); }
        }
        assert forall|row: int| 0 <= row < keys.len() && #[trigger] keys[row] == key implies rows.contains(row) by {
            if row == keys.len() - 1 {
                assert(rows[rows.len() - 1] == row);
            } else {
                assert(rest[row] == keys[row]);
                assert(before.contains(row));
                let at = choose|at: int| 0 <= at < before.len() && before[at] == row;
                assert(rows[at] == row);
            }
        }
    }
}

/// A row whose key no earlier row has.
pub fn a_new_key_starts_its_rows<T: Copy, K>(
    runs: &mut Runs<T>, item: T, keys: Ghost<Seq<K>>, key: Ghost<K>,
) -> (out: Option<usize>)
    requires indexed(*old(runs), keys@), !keys@.contains(key@),
    ensures
        out is Some <==> keys@.len() < u32::MAX,
        out is None ==> *final(runs) == *old(runs),
        out is Some ==> indexed(*final(runs), keys@.push(key@)),
{
    let out = runs.start(item);
    proof {
        if let Some(row) = out {
            reveal(rows_of);
            let more = keys@.push(key@);
            assert(more.drop_last() =~= keys@);
            a_key_leads_to_exactly_its_rows(keys@, key@);
            if rows_of(keys@, key@).len() > 0 {
                let met = rows_of(keys@, key@)[0];
                assert(keys@[met] == key@);
                assert(keys@.contains(key@));
            }
            assert(rows_of(more, key@) =~= seq![row as int]);
            assert forall|first: int| #[trigger] runs.starts(first) implies
                0 <= first < more.len() && runs.chains().from(first) == rows_of(more, more[first])
                && (first != row ==> old(runs).starts(first) && more[first] == keys@[first] && more[first] != key@) by {
                if first != row {
                    assert(old(runs).starts(first));
                    assert(more[first] == keys@[first]);
                    assert(keys@.contains(keys@[first]));
                }
            }
            assert forall|at: int| 0 <= at < more.len() implies
                exists|first: int| #[trigger] runs.starts(first) && more[first] == #[trigger] more[at] by {
                if at == row {
                    assert(runs.starts(row as int));
                } else {
                    assert(more[at] == keys@[at]);
                    let first = choose|first: int| #[trigger] old(runs).starts(first) && keys@[first] == keys@[at];
                    assert(runs.starts(first) && more[first] == keys@[first]);
                }
            }
        }
    }
    out
}

/// A row whose key the row `first` started.
pub fn a_known_key_grows_by_its_row<T: Copy, K>(
    runs: &mut Runs<T>, first: usize, item: T, keys: Ghost<Seq<K>>, key: Ghost<K>,
) -> (out: Option<usize>)
    requires indexed(*old(runs), keys@), old(runs).starts(first as int), keys@[first as int] == key@,
    ensures
        out is Some <==> keys@.len() < u32::MAX,
        out is None ==> *final(runs) == *old(runs),
        out is Some ==> indexed(*final(runs), keys@.push(key@)),
{
    let out = runs.extend(first, item);
    proof {
        if let Some(row) = out {
            reveal(rows_of);
            let more = keys@.push(key@);
            assert(more.drop_last() =~= keys@);
            assert(rows_of(more, key@) == rows_of(keys@, key@).push(row as int));
            assert forall|other: int| #[trigger] runs.starts(other) implies
                0 <= other < more.len() && runs.chains().from(other) == rows_of(more, more[other])
                && old(runs).starts(other) && more[other] == keys@[other] by {
                assert(old(runs).starts(other) && old(runs).starts(first as int));
                assert(more[other] == keys@[other]);
            }
            assert forall|at: int| 0 <= at < more.len() implies
                exists|start: int| #[trigger] runs.starts(start) && more[start] == #[trigger] more[at] by {
                if at == row {
                    assert(runs.starts(first as int) && more[first as int] == keys@[first as int]);
                } else {
                    assert(more[at] == keys@[at]);
                    let start = choose|start: int| #[trigger] old(runs).starts(start) && keys@[start] == keys@[at];
                    assert(runs.starts(start) && more[start] == keys@[start]);
                }
            }
        }
    }
    out
}

}
