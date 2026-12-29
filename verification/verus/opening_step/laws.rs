// What a writer that opens still has to read (`rtdb_writer` `open_writer`).
use crate::opening_step::{Reached, founder, work};
use crate::cut_step::{Verdict, certify, contribution};
use vstd::prelude::*;

verus! {

/// Even if the root covers the cut, its record must witness the requested tenure.
fn root_at_cut(cut: u64, time: i64, actual: u64, requested: u64) {
    let part = contribution(cut, cut, cut);
    assert(!part.suffix);
    let epoch = if part.epoch { Some(actual) } else { None };
    let verdict = certify(cut, time, epoch, cut, time, requested);
    assert((verdict == Verdict::Exact) == (actual == requested));
    assert((verdict == Verdict::WrongEpoch) == (actual != requested));
}

/// Ledgers read with the root stand only for a founder with no log records left to apply.
fn a_writer_opens_at_the_end_of_its_log(
    opened: u64, through: u64, preloaded: bool, no_ancestors: bool, succeeds_loss: bool,
) {
    let founder = founder(no_ancestors, succeeds_loss);
    let work = work(Reached { opened, through, preloaded, founder });
    assert(!work.replay <==> opened == through);
    assert(work.masks_stand <==> opened == through && preloaded && no_ancestors && !succeeds_loss);
}

}
