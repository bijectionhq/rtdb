// What a writer that opens still has to read (`rtdb_writer` `open_writer`).
use crate::opening_step::{Reached, epoch_admitted, founder, work};
use crate::warm_prefix::{Branch, Warm, WonLog, reusable};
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

/// Only a founder at the log end can use the erase ledgers loaded with the root.
fn a_writer_opens_at_the_end_of_its_log(
    opened: u64, through: u64, preloaded: bool, no_ancestors: bool, succeeds_loss: bool,
) {
    let founder = founder(no_ancestors, succeeds_loss);
    let work = work(Reached { opened, through, preloaded, founder });
    assert(!work.replay <==> opened == through);
    assert(work.masks_stand <==> preloaded && no_ancestors && !succeeds_loss && opened == through);
}

/// Without replay, a reused prefix already ends at the won head under an admissible epoch.
fn reuse_without_replay(warm: Warm, won: WonLog, same_root: bool, branch: Option<Branch>) {
    let reused = reusable(warm, won, same_root, branch);
    let work = work(Reached { opened: won.opened, through: won.through, preloaded: false, founder: false });
    let admitted = epoch_admitted(warm.epoch, won.epoch);
    assert(reused ==> admitted);
    assert(reused && !work.replay ==> warm.head == won.through);
    assert(reused && (branch is None) ==> same_root);
}

}
