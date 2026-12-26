#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/recent_counts/window.rs"]
mod window;

use vstd::prelude::*;

verus! {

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

/// Saturation commutes with grouping the observations by second.
proof fn bucket_totals_can_be_folded_in_batches(a: u64, b: u64, c: u64)
    ensures window::add_spec(window::add_spec(a as int, b as int), c as int)
        == window::add_spec(a as int, window::add_spec(b as int, c as int)),
{
}

}

fn main() {}
