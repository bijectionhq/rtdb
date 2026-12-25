//! Offering every row of an input leaves its first `limit` rows.

use crate::algebra_heap::{Order, chained, lawful, least, no_later};
use crate::top_rows::{Offer, bounded, offer, offered};
use vstd::{multiset::Multiset, prelude::*};

verus! {

/// Every row that is gone stands no earlier than every kept row, and none is gone while a place is free.
pub open spec fn split_at_the_limit<T, K>(order: Order<T, K>, kept: Seq<T>, gone: Multiset<T>, limit: nat) -> bool {
    &&& forall|out: T, row: T| gone.count(out) > 0 && #[trigger] kept.contains(row) ==> #[trigger] no_later(order, out, row)
    &&& gone.len() > 0 ==> kept.len() == limit
}

/// The rows that are gone after an offer.
pub open spec fn gone_after<T>(gone: Multiset<T>, item: T, out: Offer<T>) -> Multiset<T> {
    match out {
        Offer::Kept => gone,
        Offer::Replaced(other) => gone.insert(other),
        Offer::Refused => gone.insert(item),
    }
}

/// An offer loses no row and keeps the split.
proof fn an_offer_keeps_the_split<T, K>(
    order: Order<T, K>, before: Seq<T>, gone: Multiset<T>, limit: nat, item: T, after: Seq<T>, out: Offer<T>,
)
    requires
        0 < limit, lawful(order), split_at_the_limit(order, before, gone, limit),
        bounded(order, before, limit), bounded(order, after, limit),
        offered(order, before, limit, item, after, out),
    ensures
        split_at_the_limit(order, after, gone_after(gone, item, out), limit),
        after.to_multiset().add(gone_after(gone, item, out)) =~= before.to_multiset().add(gone).insert(item),
{
    broadcast use vstd::multiset::group_multiset_properties;
    before.to_multiset_ensures();
    after.to_multiset_ensures();
    let now = gone_after(gone, item, out);
    match out {
        Offer::Kept => {
            assert(gone.len() == 0);
            assert forall|other: T| gone.count(other) == 0 by {
                if gone.count(other) > 0 { assert(gone.remove(other).len() + 1 == gone.len()); }
            }
        },
        Offer::Replaced(last) => {
            assert(before.to_multiset().count(last) > 0);
            assert forall|other: T, row: T| now.count(other) > 0 && #[trigger] after.contains(row)
                implies #[trigger] no_later(order, other, row) by {
                let at = choose|at: int| 0 <= at < after.len() && after[at] == row;
                assert(no_later(order, last, after[at]));
                if other != last {
                    assert(gone.count(other) > 0);
                    assert(before.contains(last));
                    assert(no_later(order, other, last));
                    chained(order, other, last, row);
                }
            }
            assert(after.len() == limit);
        },
        Offer::Refused => {
            assert forall|other: T, row: T| now.count(other) > 0 && #[trigger] after.contains(row)
                implies #[trigger] no_later(order, other, row) by {
                let at = choose|at: int| 0 <= at < before.len() && before[at] == row;
                if other == item { assert(no_later(order, item, before[at])); }
            }
        },
    }
}

spec fn later_first() -> Order<u64, u64> {
    Order { valid: |row: u64| true, key: |row: u64| row, no_later: |left: u64, right: u64| left >= right }
}

/// The rows that a selection keeps of `rows`, with the rest.
fn first_rows(rows: &Vec<u64>, limit: usize) -> (out: (Vec<u64>, Ghost<Multiset<u64>>))
    requires 0 < limit,
    ensures
        out.0@.len() == if rows@.len() < limit { rows@.len() } else { limit as nat },
        out.0@.to_multiset().add(out.1@) =~= rows@.to_multiset(),
        forall|gone: u64, row: u64| #[trigger] out.1@.count(gone) > 0 && #[trigger] out.0@.contains(row) ==> row <= gone,
{
    broadcast use vstd::multiset::group_multiset_properties;
    let mut kept: Vec<u64> = Vec::new();
    let ghost mut gone: Multiset<u64> = Multiset::empty();
    let ghost order = later_first();
    proof {
        reveal(lawful);
        kept@.to_multiset_ensures();
        rows@.take(0).to_multiset_ensures();
        assert(kept@ =~= rows@.take(0));
    }
    let mut at = 0;
    while at < rows.len()
        invariant
            0 < limit, at <= rows@.len(), order == later_first(), lawful(order),
            bounded(order, kept@, limit as nat), split_at_the_limit(order, kept@, gone, limit as nat),
            kept@.to_multiset().add(gone) =~= rows@.take(at as int).to_multiset(),
        decreases rows@.len() - at,
    {
        let item = rows[at];
        let ghost before = kept@;
        let ghost was = gone;
        let key_of = |row: u64| -> (key: u64) ensures key == row { row };
        let later = |left: u64, right: u64| -> (out: bool) ensures out == (left > right) { left > right };
        let out = crate::top_rows::offer(&mut kept, limit, item, key_of, later);
        proof {
            assert(crate::algebra_heap::matches_order(key_of, later, order));
            an_offer_keeps_the_split(order, before, was, limit as nat, item, kept@, out);
            gone = gone_after(was, item, out);
            rows@.take(at as int).to_multiset_ensures();
            assert(rows@.take(at + 1) =~= rows@.take(at as int).push(item));
        }
        at = at + 1;
    }
    proof {
        assert(rows@.take(at as int) =~= rows@);
        kept@.to_multiset_ensures();
        rows@.to_multiset_ensures();
        assert forall|other: u64, row: u64| #[trigger] gone.count(other) > 0 && #[trigger] kept@.contains(row) implies row <= other by {
            assert(no_later(order, other, row));
        }
    }
    (kept, Ghost(gone))
}

}
