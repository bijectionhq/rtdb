#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;

use vstd::prelude::*;

verus! {

fn default_corpus_is_valid_without_a_mean() {
    let stats = counts::TextStatistics::default();
    let valid = stats.valid();
    let mean = stats.mean();
    assert(valid);
    assert(mean is None);
}

/// Clipping a requested prefix loses no candidate, including the first outsider.
fn ranking_covers_every_position<T>(rows: &[T], requested: usize) {
    let prefix = counts::retained(requested, rows.len());
    let parts = counts::rank_partition(rows, prefix);
    proof {
        match parts {
            None => { assert(requested == 0 || rows@.len() == 0); },
            Some((prior, last, outside)) => {
                assert(prior@.len() + 1 == prefix);
                assert((outside@.len() > 0) == (requested < rows@.len()));
                assert(prior@.push(*last) + outside@ =~= rows@);
                assert(outside@.len() > 0 ==> outside@[0] == rows@[requested as int]);
            },
        }
    }
}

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
