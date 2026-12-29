//! Why the first keys of a sort sort the rows too.

use crate::sorted_prefix::{Key, meets, sorted_by};
use vstd::prelude::*;

verus! {

/// How two rows stand by their first `to` keys: below 0 where the first row comes first. `keys` compares them by one key.
#[verifier::opaque]
spec fn compared(keys: spec_fn(int) -> int, to: nat) -> int
    decreases to,
{
    if to == 0 { 0 } else {
        let before = compared(keys, (to - 1) as nat);
        if before != 0 { before } else { keys(to - 1) }
    }
}

/// SORTED-PREFIX-1. Two rows that stand in the order of a list of keys stand in the order of each prefix of it.
proof fn sorted_by_a_prefix(keys: spec_fn(int) -> int, short: nat, long: nat)
    requires short <= long, compared(keys, long) <= 0,
    ensures compared(keys, short) <= 0,
    decreases long,
{
    reveal(compared);
    if short < long { sorted_by_a_prefix(keys, short, (long - 1) as nat); }
}

/// How two rows stand by one key. A row gives the value of each column, and `None` is a NULL.
spec fn by_key(first: spec_fn(u32) -> Option<int>, second: spec_fn(u32) -> Option<int>, key: Key) -> int {
    match (first(key.column->0), second(key.column->0)) {
        (None, None) => 0,
        (None, Some(_)) => if key.nulls_first { -1 } else { 1 },
        (Some(_), None) => if key.nulls_first { 1 } else { -1 },
        (Some(first), Some(second)) => if key.descending { second - first } else { first - second },
    }
}

spec fn by_keys(first: spec_fn(u32) -> Option<int>, second: spec_fn(u32) -> Option<int>, keys: Seq<Key>) -> spec_fn(int) -> int {
    |at: int| by_key(first, second, keys[at])
}

/// A sort by `sorted` puts the first row before the second or beside it. `stands` compares the two by one key of the sort. Of a
/// computed key it says nothing more.
spec fn in_order(
    sorted: Seq<Key>, first: spec_fn(u32) -> Option<int>, second: spec_fn(u32) -> Option<int>, stands: spec_fn(int) -> int,
) -> bool {
    &&& forall|at: int| 0 <= at < sorted.len() && (#[trigger] sorted[at]).column is Some ==> stands(at) == by_key(first, second, sorted[at])
    &&& compared(stands, sorted.len()) <= 0
}

proof fn equal_keys_compare_alike(keys: spec_fn(int) -> int, others: spec_fn(int) -> int, to: nat)
    requires forall|at: int| 0 <= at < to ==> #[trigger] keys(at) == others(at),
    ensures compared(keys, to) == compared(others, to),
    decreases to,
{
    reveal(compared);
    if to > 0 { equal_keys_compare_alike(keys, others, (to - 1) as nat); }
}

/// A row between two that are equal in the first keys of the sort is equal to them there.
proof fn a_row_between_equal_ones_is_equal(
    sorted: Seq<Key>, first: spec_fn(u32) -> Option<int>, middle: spec_fn(u32) -> Option<int>, last: spec_fn(u32) -> Option<int>,
    to_middle: spec_fn(int) -> int, to_last: spec_fn(int) -> int, to: nat,
)
    requires
        to <= sorted.len(),
        in_order(sorted, first, middle, to_middle),
        in_order(sorted, middle, last, to_last),
        forall|at: int| 0 <= at < to ==> (#[trigger] sorted[at]).column is Some && by_key(first, last, sorted[at]) == 0,
    ensures
        forall|at: int| 0 <= at < to ==> by_key(first, middle, #[trigger] sorted[at]) == 0,
        compared(to_middle, to) == 0,
        compared(to_last, to) == 0,
    decreases to,
{
    reveal(compared);
    if to > 0 {
        a_row_between_equal_ones_is_equal(sorted, first, middle, last, to_middle, to_last, (to - 1) as nat);
        sorted_by_a_prefix(to_middle, to, sorted.len());
        sorted_by_a_prefix(to_last, to, sorted.len());
        assert(sorted[to - 1].column is Some && by_key(first, last, sorted[to - 1]) == 0);
        assert(to_middle(to - 1) == by_key(first, middle, sorted[to - 1]));
        assert(to_last(to - 1) == by_key(middle, last, sorted[to - 1]));
    }
}

/// SORTED-PREFIX-2. Where `sorted_by` answers yes, two rows of one partition that stand in the order of the sort stand in the
/// order that the window asks for.
fn a_yes_orders_each_partition(
    sorted: &[Key], asked: &[Key], partition: usize,
    Ghost(first): Ghost<spec_fn(u32) -> Option<int>>, Ghost(second): Ghost<spec_fn(u32) -> Option<int>>,
    Ghost(stands): Ghost<spec_fn(int) -> int>,
) -> (out: bool)
    requires
        in_order(sorted@, first, second, stands),
        forall|at: int| 0 <= at < asked@.len() && at < partition ==> by_key(first, second, #[trigger] asked@[at]) == 0,
    ensures out ==> compared(by_keys(first, second, asked@), asked@.len()) <= 0,
{
    let out = sorted_by(sorted, asked, partition);
    proof {
        if out {
            let wants = by_keys(first, second, asked@);
            assert forall|at: int| 0 <= at < asked@.len() implies #[trigger] stands(at) == wants(at) by {
                assert(meets(sorted@[at], asked@[at], at >= partition));
                assert(stands(at) == by_key(first, second, sorted@[at]));
            }
            sorted_by_a_prefix(stands, asked@.len(), sorted@.len());
            equal_keys_compare_alike(stands, wants, asked@.len());
        }
    }
    out
}

/// SORTED-PREFIX-3. Where `sorted_by` answers yes, the rows of one partition stand together: a row between two of them is of it.
fn a_yes_keeps_each_partition_together(
    sorted: &[Key], asked: &[Key], partition: usize,
    Ghost(first): Ghost<spec_fn(u32) -> Option<int>>, Ghost(middle): Ghost<spec_fn(u32) -> Option<int>>,
    Ghost(last): Ghost<spec_fn(u32) -> Option<int>>,
    Ghost(to_middle): Ghost<spec_fn(int) -> int>, Ghost(to_last): Ghost<spec_fn(int) -> int>,
) -> (out: bool)
    requires
        partition <= asked@.len(),
        in_order(sorted@, first, middle, to_middle),
        in_order(sorted@, middle, last, to_last),
        forall|at: int| 0 <= at < partition ==> by_key(first, last, #[trigger] asked@[at]) == 0,
    ensures out ==> forall|at: int| 0 <= at < partition ==> by_key(first, middle, #[trigger] asked@[at]) == 0,
{
    let out = sorted_by(sorted, asked, partition);
    proof {
        if out {
            assert forall|at: int| 0 <= at < partition implies
                (#[trigger] sorted@[at]).column is Some && by_key(first, last, sorted@[at]) == 0 by {
                assert(meets(sorted@[at], asked@[at], at >= partition));
                assert(by_key(first, last, asked@[at]) == 0);
            }
            a_row_between_equal_ones_is_equal(sorted@, first, middle, last, to_middle, to_last, partition as nat);
            assert forall|at: int| 0 <= at < partition implies by_key(first, middle, #[trigger] asked@[at]) == 0 by {
                assert(meets(sorted@[at], asked@[at], at >= partition));
                assert(by_key(first, middle, sorted@[at]) == 0);
            }
        }
    }
    out
}

/// Two computed keys are not taken for one, since nothing here compares their expressions.
fn a_computed_key_is_no_proof(keys: &[Key], partition: usize) -> (out: bool)
    requires 0 < keys@.len(), keys@[0].column is None,
    ensures !out,
{
    let out = sorted_by(keys, keys, partition);
    proof { assert(!meets(keys@[0], keys@[0], 0 >= partition)); }
    out
}

}
