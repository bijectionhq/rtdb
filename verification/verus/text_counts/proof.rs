#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;

use vstd::prelude::*;

verus! {

/// The length written to a posting stays fixed when read back.
/// A longer document cannot be stored with a shorter length.
fn stored_lengths_are_stable(grid: &[u32], tokens: usize, longer: usize) -> (out: (u32, u32, u32))
    requires counts::ordered_grid(grid@), tokens <= longer,
    ensures out.0 == out.1, out.0 <= out.2,
{
    let stored = counts::floor_length(grid, tokens);
    let again = counts::floor_length(grid, stored as usize);
    let other = counts::floor_length(grid, longer);
    if stored > 0 {
        proof {
            let i = choose|i: int| 0 <= i < grid@.len() && grid@[i] == stored;
            assert(grid@[i] <= again);
            assert(grid@[i] <= other);
        }
    }
    (stored, again, other)
}

}

fn main() {}
