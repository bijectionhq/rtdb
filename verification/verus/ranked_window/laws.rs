//! What the contracts of a ranked window say of the change of one key.

use crate::production::{without, Window};
use crate::window_maps::{key_of, order, RankedKey, RefillReason};
use crate::window_step::{answers, grown};
use vstd::prelude::*;

verus! {

/// RANKED-WINDOW-3: the change of a key takes its old entry from the source and gives it the new one, whether or not the
/// window kept the old one. The window follows, and where it is then certified it answers as the source does.
fn a_changed_key_is_answered<S: Ord + Clone, K: Ord + Clone, R>(
    window: &mut Window<S, K, R>, rank: RankedKey<S, K>, row: R, bytes: Option<u64>, limit: usize,
    source: Ghost<spec_fn(RankedKey<S, K>) -> bool>,
) -> (out: bool)
    requires old(window).sound(), old(window).stands(source@),
    ensures out ==> answers(order::<S, K>(), final(window).seen(), grown(without(source@, key_of(rank)), rank), limit as int),
{
    window.retract(&rank.key);
    let ghost left = without(source@, key_of(rank));
    assert(!left(rank));
    if !window.offer(rank, row, bytes) { return false; }
    window.is_certified(limit)
}

/// RANKED-WINDOW-4: a window that gave up its entries shows none of them, and never passes for a source without entries.
fn an_ended_window_shows_nothing<S: Ord + Clone, K: Ord + Clone, R>(
    window: &mut Window<S, K, R>, reason: RefillReason, key: &K, limit: usize,
) -> (out: bool)
    ensures !out,
{
    window.end(reason);
    window.is_whole() || window.knows(key) || window.runs_past(limit)
}

}
