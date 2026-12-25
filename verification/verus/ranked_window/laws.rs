//! What the contracts of a ranked window say of the change of one key.

use crate::production::{without, Window};
use crate::comparison::comparison;
use crate::ranked_key::{ordered, RankedKey, TopKOrder};
use crate::ranked_plan::RefillReason;
use crate::window_key::{service_ranks_are_ordered, Again, FloatWord, RankWord, RankedRowKey};
use crate::window_maps::order;
use crate::window_step::{answers, grown};
use vstd::prelude::*;

verus! {

/// RANKED-WINDOW-3: the change of a key takes its old entry from the source and gives it the new one, whether or not the
/// window kept the old one. The window follows, and where it is then certified it answers as the source does.
fn a_changed_key_is_answered<S: Again, K: Again, R>(
    window: &mut Window<S, K, R>, rank: RankedKey<S, K>, row: R, bytes: Option<u64>, limit: usize,
    source: Ghost<spec_fn(RankedKey<S, K>) -> bool>,
) -> (out: bool)
    requires ordered::<S, K>(), old(window).sound(), old(window).stands(source@), rank.order == old(window).direction(),
    ensures out ==> answers(
        order::<S, K>(), final(window).seen(), grown(order::<S, K>(), without(source@, rank.key), rank), limit as int),
{
    proof { comparison::<K>(); }
    window.retract(&rank.key);
    let ghost left = without(source@, rank.key);
    assert(!left(rank));
    if !window.offer(rank, row, bytes) { return false; }
    window.is_certified(limit)
}

/// RANKED-WINDOW-4: a window that gave up its entries shows none of them, and never passes for a source without entries.
fn an_ended_window_shows_nothing<S: Again, K: Again, R>(
    window: &mut Window<S, K, R>, reason: RefillReason, key: &K, limit: usize,
) -> (out: bool)
    requires ordered::<S, K>(), old(window).sound(),
    ensures !out,
{
    window.end(reason);
    window.is_whole() || window.knows(key) || window.runs_past(limit)
}

/// RANKED-WINDOW-5: the contracts speak of every window of the service: a new one is sound, for floats and for ranks of a
/// region.
fn a_window_of_the_service_is_sound(
    order: TopKOrder, capacity: usize, bytes: u64, float: Option<RankedKey<FloatWord, RankedRowKey>>,
    cell: Option<RankedKey<RankWord, RankedRowKey>>,
) -> (out: (Window<FloatWord, RankedRowKey, u64>, Window<RankWord, RankedRowKey, u64>))
    requires 0 < capacity,
    ensures out.0.sound(), out.1.sound(),
{
    proof { service_ranks_are_ordered(); }
    (Window::new(order, capacity, bytes, float), Window::new(order, capacity, bytes, cell))
}

}
