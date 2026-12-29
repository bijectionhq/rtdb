// What a writer that opens still has to read (`rtdb_writer` `open_writer`).
use crate::opening_step::{Reached, epoch_admitted, founder, preload_at_root, work};
use crate::seat_step::{at_opening_root, birth_position, fork_inherited_root_matches, preload_own_ledgers_eligible};
use crate::warm_prefix::{Branch, Warm, WonLog, reusable};
use crate::cut_step::{Verdict, certify, contribution};
use vstd::prelude::*;

verus! {

/// Cold metadata permits the read, but the installed fold must independently confirm founder status.
fn preloaded_masks_need_both_histories(
    opened: u64, through: u64, depth: u32, lost: bool, loaded: bool,
    no_ancestors: bool, succeeds_loss: bool,
) {
    let at_root = preload_at_root(through, opened);
    let eligible = preload_own_ledgers_eligible(depth, lost);
    let preloaded = at_root && eligible && loaded;
    let founder = founder(no_ancestors, succeeds_loss);
    let plan = work(Reached { opened, through, preloaded, founder });
    let ghost expected = through == opened && depth == 0 && !lost && loaded;
    assert(preloaded == expected && plan.masks_stand == (expected && no_ancestors && !succeeds_loss));
}

/// A fork without a suffix still needs its parent's exact publication.
fn unwritten_fork_needs_its_basis(
    opened: u64, through: u64, published: u64, fork_at: u64,
    frontier: u64, fork_frontier: u64, same_root: bool,
) {
    let plan = work(Reached { opened, through, preloaded: false, founder: false });
    let check_basis = at_opening_root(through, opened);
    let inherited = fork_inherited_root_matches(published, fork_at, frontier, fork_frontier, same_root);
    let ghost mismatch = published != fork_at || frontier != fork_frontier || !same_root;
    assert(check_basis == !plan.replay && (check_basis && !inherited) == (opened == through && mismatch));
}

/// When the log has room for a birth, its packet is the first position after the won tip.
fn birth_follows_the_unwritten_root(opened: u64, through: u64) {
    let unwritten = at_opening_root(through, opened);
    let packet = birth_position(through);
    assert(unwritten && through < u64::MAX ==> packet == opened + 1);
    assert(through == u64::MAX ==> packet == through);
}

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
