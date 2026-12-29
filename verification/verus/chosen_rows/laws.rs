//! What a caller holds who chose from a list, joined two of them, grouped one, or read the page behind a row.

use crate::rows::*;
use std::{cmp::Ordering, collections::BTreeMap};
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

verus! {

pub open spec fn chosen(picks: spec_fn(int) -> bool) -> Told<int> {
    |at: int| if picks(at) { Some(at) } else { None }
}

/// CHOSEN-ROWS-1. A list that is gathered tells every chosen place, no other one, and each once and in order.
proof fn a_choice_tells_each_place_once(picks: spec_fn(int) -> bool, count: int)
    ensures
        forall|i: int, j: int| 0 <= i < j < gathered(chosen(picks), count).len()
            ==> #[trigger] gathered(chosen(picks), count)[i] < #[trigger] gathered(chosen(picks), count)[j],
        forall|at: int| #[trigger] gathered(chosen(picks), count).contains(at) <==> 0 <= at < count && picks(at),
    decreases count,
{
    reveal(gathered);
    let out = gathered(chosen(picks), count);
    if count > 0 {
        let last = count - 1;
        let before = gathered(chosen(picks), last);
        a_choice_tells_each_place_once(picks, last);
        if picks(last) {
            assert(out == before.push(last));
            assert forall|at: int| #[trigger] out.contains(at) <==> 0 <= at < count && picks(at) by {
                vstd::seq_lib::lemma_seq_contains_after_push(before, last, at);
                assert(before.contains(at) <==> 0 <= at < last && picks(at));
            }
            assert forall|i: int, j: int| 0 <= i < j < out.len() implies #[trigger] out[i] < #[trigger] out[j] by {
                assert(out[i] == before[i] && before.contains(before[i]));
                if j < before.len() { assert(out[j] == before[j]); }
            }
        } else {
            assert(out == before);
        }
    }
}

pub open spec fn kept_of<T>(rows: Seq<T>, stays: spec_fn(T) -> bool) -> Told<T> {
    |at: int| if stays(rows[at]) { Some(rows[at]) } else { None }
}

proof fn a_beginning_gathered_is_a_beginning_kept<T>(rows: Seq<T>, stays: spec_fn(T) -> bool, count: int)
    requires 0 <= count <= rows.len(),
    ensures gathered(kept_of(rows, stays), count) == rows.take(count).filter(stays),
    decreases count,
{
    reveal(gathered);
    if count > 0 {
        let last = count - 1;
        a_beginning_gathered_is_a_beginning_kept(rows, stays, last);
        assert(rows.take(count) =~= rows.take(last).push(rows[last]));
        rows.take(last).lemma_filter_push(rows[last], stays);
    } else {
        reveal(Seq::filter);
        assert(rows.take(0).filter(stays) =~= Seq::<T>::empty());
    }
}

/// CHOSEN-ROWS-2. Copies of the chosen rows are the rows that stay when the others are dropped from the list.
proof fn a_list_gathered_is_the_list_kept<T>(rows: Seq<T>, stays: spec_fn(T) -> bool)
    ensures gathered(kept_of(rows, stays), rows.len() as int) == rows.filter(stays),
{
    a_beginning_gathered_is_a_beginning_kept(rows, stays, rows.len() as int);
    assert(rows.take(rows.len() as int) =~= rows);
}

/// Both ways to choose from one list give one answer.
fn a_copy_and_a_cut_agree(rows: Vec<u64>, least: u64) -> (out: (Vec<u64>, Vec<u64>))
    ensures out.0@ == out.1@, out.0@ == rows@.filter(|row: u64| row >= least),
{
    let ghost all = rows@;
    let ghost stays = |row: u64| row >= least;
    let stays_g = Ghost(stays);
    let choose = |at: usize| -> (said: Option<u64>)
        requires at < rows@.len(),
        ensures said == kept_of(rows@, stays_g@)(at as int),
    { if rows[at] >= least { Some(rows[at]) } else { None } };
    assert(selects(choose, rows@.len() as usize, kept_of(rows@, stays)));
    let copied = gather(rows.len(), choose);
    let mut rows = rows;
    let keeps = |row: &u64| -> (said: bool)
        ensures said == (stays_g@)(*row),
    { *row >= least };
    assert(filters(keeps, stays));
    keep(&mut rows, keeps);
    proof { a_list_gathered_is_the_list_kept(all, stays); }
    (copied, rows)
}

pub open spec fn against(row: u64, probe: u64) -> Ordering {
    if row < probe { Ordering::Less } else if row == probe { Ordering::Equal } else { Ordering::Greater }
}

pub open spec fn earlier(one: (usize, usize), other: (usize, usize)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && one.1 < other.1)
}

/// CHOSEN-ROWS-3. A join of a list with an ordered one tells every pair of equal keys and no other pair, each once: the
/// left rows in their order, and for each its partners in theirs.
fn a_join_tells_every_pair_once(left: &Vec<u64>, right: &Vec<u64>, walks: bool) -> (out: Vec<(usize, usize)>)
    requires forall|i: int, j: int| 0 <= i < j < right@.len() ==> right@[i] <= right@[j],
    ensures
        forall|n: int, m: int| 0 <= n < m < out@.len() ==> earlier(#[trigger] out@[n], #[trigger] out@[m]),
        forall|a: usize, b: usize| #[trigger] out@.contains((a, b))
            <==> a < left@.len() && b < right@.len() && left@[a as int] == right@[b as int],
{
    let mut out: Vec<(usize, usize)> = Vec::new();
    let mut i: usize = 0;
    while i < left.len()
        invariant
            i <= left@.len(),
            forall|m: int, n: int| 0 <= m < n < right@.len() ==> right@[m] <= right@[n],
            forall|n: int, m: int| 0 <= n < m < out@.len() ==> earlier(#[trigger] out@[n], #[trigger] out@[m]),
            forall|a: usize, b: usize| #[trigger] out@.contains((a, b))
                <==> a < i && b < right@.len() && left@[a as int] == right@[b as int],
        decreases left@.len() - i,
    {
        let probe = left[i];
        let ghost stand = |at: int| against(right@[at], probe);
        let order = |at: usize| -> (said: Ordering)
            requires at < right@.len(),
            ensures said == stand(at as int),
        {
            let row = right[at];
            if row < probe { Ordering::Less } else if row == probe { Ordering::Equal } else { Ordering::Greater }
        };
        assert(compares(order, 0, right@.len() as usize, stand));
        let run = matching(0, right.len(), walks, order);
        proof {
            assert(ascends(stand, 0, right@.len() as int)) by {
                assert forall|m: int, n: int| 0 <= m < n < right@.len()
                    implies rank(#[trigger] stand(m)) <= rank(#[trigger] stand(n)) by {
                    assert(right@[m] <= right@[n]);
                }
            }
        }
        let mut j = run.start;
        while j < run.end
            invariant
                i < left@.len(), probe == left@[i as int],
                run.start <= j <= run.end <= right@.len(),
                stand == |at: int| against(right@[at], probe),
                forall|at: int| 0 <= at < right@.len()
                    ==> (run.start <= at < run.end) == (#[trigger] stand(at) == Ordering::Equal),
                forall|n: int, m: int| 0 <= n < m < out@.len() ==> earlier(#[trigger] out@[n], #[trigger] out@[m]),
                forall|a: usize, b: usize| #[trigger] out@.contains((a, b)) <==> {
                    ||| a < i && b < right@.len() && left@[a as int] == right@[b as int]
                    ||| a == i && run.start <= b < j
                },
            decreases run.end - j,
        {
            let ghost before = out@;
            out.push((i, j));
            proof {
                assert forall|a: usize, b: usize| #[trigger] out@.contains((a, b)) <==> {
                    ||| a < i && b < right@.len() && left@[a as int] == right@[b as int]
                    ||| a == i && run.start <= b < j + 1
                } by {
                    vstd::seq_lib::lemma_seq_contains_after_push(before, (i, j), (a, b));
                    assert(before.contains((a, b)) <==> {
                        ||| a < i && b < right@.len() && left@[a as int] == right@[b as int]
                        ||| a == i && run.start <= b < j
                    });
                }
                assert forall|n: int, m: int| 0 <= n < m < out@.len()
                    implies earlier(#[trigger] out@[n], #[trigger] out@[m]) by {
                    assert(out@[n] == before[n]);
                    if m < before.len() {
                        assert(out@[m] == before[m]);
                    } else {
                        let pair = before[n];
                        assert(before.contains((pair.0, pair.1)));
                    }
                }
            }
            j += 1;
        }
        proof {
            assert forall|a: usize, b: usize| #[trigger] out@.contains((a, b))
                <==> a < i + 1 && b < right@.len() && left@[a as int] == right@[b as int] by {
                if a == i && b < right@.len() { assert(stand(b as int) == against(right@[b as int], probe)); }
            }
        }
        i += 1;
    }
    out
}

proof fn numbers_are_keys()
    ensures obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

proof fn bytes_are_keys()
    ensures obeys_cmp::<u8>(), obeys_cmp_concrete_eq::<u8>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

pub open spec fn of_key(key: u64) -> spec_fn((u64, u64)) -> bool { |row: (u64, u64)| row.0 == key }

/// CHOSEN-ROWS-4. A list that is grouped holds under each key all rows of that key, once and in their order.
fn a_group_holds_every_row_of_its_key(rows: &Vec<(u64, u64)>) -> (out: BTreeMap<u64, Vec<(u64, u64)>>)
    ensures forall|key: u64| #[trigger] under(out@, key) == rows@.filter(of_key(key)),
{
    let mut out: BTreeMap<u64, Vec<(u64, u64)>> = BTreeMap::new();
    proof {
        numbers_are_keys();
        reveal(Seq::filter);
        assert forall|key: u64| #[trigger] under(out@, key) == rows@.take(0).filter(of_key(key)) by {
            assert(under(out@, key) =~= Seq::empty());
            assert(rows@.take(0).filter(of_key(key)) =~= Seq::empty());
        }
    }
    let mut at: usize = 0;
    while at < rows.len()
        invariant
            at <= rows@.len(), stands(&out),
            forall|key: u64| #[trigger] under(out@, key) == rows@.take(at as int).filter(of_key(key)),
        decreases rows@.len() - at,
    {
        let row = rows[at];
        let ghost before = out@;
        push_under(&mut out, row.0, row);
        proof {
            let held = rows@.take(at as int);
            assert(rows@.take(at + 1) =~= held.push(row));
            assert forall|key: u64| #[trigger] under(out@, key) == rows@.take(at + 1).filter(of_key(key)) by {
                held.lemma_filter_push(row, of_key(key));
                assert(under(before, key) == held.filter(of_key(key)));
            }
        }
        at += 1;
    }
    proof { assert(rows@.take(at as int) =~= rows@); }
    out
}

/// CHOSEN-ROWS-5. A page goes on behind the row that its cursor names. Where no row has the key of the cursor, no page is
/// told, so a reader never begins again from the first row.
fn a_page_goes_on_behind_its_cursor(keys: &Vec<u64>, cursor: u64) -> (out: Option<usize>)
    requires forall|i: int, j: int| 0 <= i < j < keys@.len() ==> keys@[i] != keys@[j],
    ensures match out {
        Some(start) => 0 < start <= keys@.len() && keys@[start - 1] == cursor,
        None => !keys@.contains(cursor),
    },
{
    let is_it = |at: usize| -> (said: bool)
        requires at < keys@.len(),
        ensures said == (keys@[at as int] == cursor),
    { keys[at] == cursor };
    let ghost told = is_it;
    match first(keys.len(), is_it) {
        Some(at) => Some(at + 1),
        None => {
            proof {
                assert forall|at: int| 0 <= at < keys@.len() implies #[trigger] keys@[at] != cursor by {
                    assert(told.ensures((at as usize,), false));
                }
            }
            None
        }
    }
}

/// CHOSEN-ROWS-6. A page of a feed is at its end only where every live range ended, the last one too.
fn a_page_is_at_its_end_only_when_every_range_is(ended: &Vec<bool>) -> (out: bool)
    ensures out <==> forall|at: int| 0 <= at < ended@.len() ==> #[trigger] ended@[at],
{
    let open = |at: usize| -> (is: bool)
        requires at < ended@.len(),
        ensures is == !ended@[at as int],
    { !ended[at] };
    let ghost told = open;
    match first(ended.len(), open) {
        Some(at) => {
            proof { assert(!ended@[at as int]); }
            false
        }
        None => {
            proof {
                assert forall|at: int| 0 <= at < ended@.len() implies #[trigger] ended@[at] by {
                    assert(told.ensures((at as usize,), false));
                }
            }
            true
        }
    }
}

}
