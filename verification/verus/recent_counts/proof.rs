#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/recent_counts/window.rs"]
mod window;

use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

fn count_then_key(left: u64, right: u64, key_before: bool) {
    let order = window::demand_order(left, right);
    let before = match order {
        Ordering::Less => true,
        Ordering::Equal => key_before,
        Ordering::Greater => false,
    };
    assert(before == window::before_spec(left as nat, right as nat, key_before));
}

/// Overwriting a different second of this slot cannot erase a second still visible on a monotonic clock.
fn distinct_live_seconds_use_distinct_buckets(earlier: u64, later: u64, now: u64)
    requires earlier < later, window::live_spec(earlier as int, now as int), window::live_spec(later as int, now as int),
{
    let first = window::slot(earlier);
    let next = window::slot(later);
    proof {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(earlier as int, 60);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(later as int, 60);
        assert(first != next);
    }
}

/// A monotone update of the same slot forgets a count exactly when its stamp has expired.
fn replacement_preserves_all_live_demand(stamp: u64, second: u64, previous: u64, count: u64)
    requires stamp <= second,
{
    let old_slot = window::slot(stamp);
    let next_slot = window::slot(second);
    if old_slot == next_slot {
        let visible = window::live(stamp, second);
        let (reset, total) = window::advance(stamp, second, previous, count);
        proof {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(stamp as int, 60);
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(second as int, 60);
            assert(reset == !visible);
            assert(reset ==> total == count);
            assert(visible ==> total == window::add_spec(previous as int, count as int));
        }
    }
}

/// Saturation commutes with grouping the observations by second.
proof fn bucket_totals_can_be_folded_in_batches(a: u64, b: u64, c: u64)
    ensures window::add_spec(window::add_spec(a as int, b as int), c as int)
        == window::add_spec(a as int, window::add_spec(b as int, c as int)),
{
}

}

fn main() {}
