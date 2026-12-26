//! Positions in the rolling demand window and the arithmetic shared by recording and observation.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const SECONDS: u64 = 60;
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const KEYS: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: recent_counts = RTDB.System.RecentCounts.slot
pub open spec fn slot_spec(second: nat) -> nat {
    (second % 60) as nat
}

// lean-link: recent_counts = RTDB.System.RecentCounts.live
pub open spec fn live_spec(stamp: int, now: int) -> bool {
    stamp <= now && now < stamp + 60
}

// lean-link: recent_counts = RTDB.System.RecentCounts.total
pub open spec fn add_spec(left: int, right: int) -> int {
    if left + right > 18446744073709551615 { 18446744073709551615 } else { left + right }
}

// lean-link: recent_counts = RTDB.System.RecentCounts.advance
pub open spec fn advance_spec(stamp: nat, second: nat, previous: int, count: int) -> (bool, int) {
    if stamp == second { (false, add_spec(previous, count)) } else { (true, count) }
}

// lean-link: recent_counts = RTDB.System.RecentCounts.full
pub open spec fn needs_victim_spec(keys: nat) -> bool {
    keys == 64
}

// lean-link: recent_counts = RTDB.System.RecentCounts.before
pub open spec fn before_spec(left: nat, right: nat, earlier: bool) -> bool {
    left > right || (left == right && earlier)
}

// lean-link: recent_counts = RTDB.System.RecentCounts.contribute
pub open spec fn contribute_spec(stamp: int, now: int, previous: int, demand: int) -> Option<int> {
    if live_spec(stamp, now) { Some(add_spec(previous, demand)) } else { None }
}

// lean-link: recent_counts = RTDB.System.RecentCounts.retained
pub open spec fn retain_ranked_spec(size: nat) -> nat {
    if size > 64 { 64 } else { size }
}

/// Entries arrive in key order. All earlier entries must be strictly heavier.
pub open spec fn first_minimum<K>(entries: Seq<(&K, &u64)>, end: int, at: int) -> bool {
    &&& 0 <= at < end <= entries.len()
    &&& forall|i: int| 0 <= i < end ==> {
        &&& *entries[at].1 <= *(#[trigger] entries[i]).1
        &&& i < at ==> *entries[at].1 < *entries[i].1
    }
}
}

/// Compare demand first. Only equal counts may delegate to the caller's key order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Ordering::Less) == before_spec(left as nat, right as nat, false),
    (out != Ordering::Greater) == before_spec(left as nat, right as nat, true),
    (out == Ordering::Equal) == (left == right),
))]
pub(super) fn demand_order(left: u64, right: u64) -> Ordering {
    if left > right { Ordering::Less }
    else if left < right { Ordering::Greater }
    else { Ordering::Equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == slot_spec(second as nat), out == second % 60, out < SECONDS,
))]
pub(super) fn slot(second: u64) -> usize {
    (second % SECONDS) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == live_spec(stamp as int, now as int)))]
pub(super) fn live(stamp: u64, now: u64) -> bool {
    stamp <= now && now - stamp < SECONDS
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == add_spec(left as int, right as int), out >= left, out >= right,
))]
pub(super) fn add(left: u64, right: u64) -> u64 {
    left.saturating_add(right)
}

/// A live slot contributes its entire total even if its key map lost entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (match out { Some(sum) => Some(sum as int), None => None })
        == contribute_spec(stamp as int, now as int, previous as int, demand as int),
    (out is Some) == live_spec(stamp as int, now as int),
    out matches Some(sum) ==> sum >= previous && sum >= demand,
))]
pub(super) fn contribute(stamp: u64, now: u64, previous: u64, demand: u64) -> Option<u64> {
    if live(stamp, now) { Some(add(previous, demand)) } else { None }
}

/// Keep the entire ranked prefix, including the key that wins a tie at the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(ranked)@.len() == retain_ranked_spec(old(ranked)@.len()),
    final(ranked)@.len() <= 64,
    forall|i: int| 0 <= i < final(ranked)@.len() ==> #[trigger] final(ranked)@[i] == old(ranked)@[i],
))]
pub(super) fn retain_ranked<K>(ranked: &mut Vec<(K, u64)>) {
    if ranked.len() > KEYS { ranked.truncate(KEYS); }
}

/// Whether to clear the retained keys, and the total to install before touching the new key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0, out.1 as int) == advance_spec(stamp as nat, second as nat, previous as int, count as int),
    out.1 >= count,
))]
pub(super) fn advance(stamp: u64, second: u64, previous: u64, count: u64) -> (bool, u64) {
    if stamp != second { (true, count) } else { (false, add(previous, count)) }
}

/// Whether making room for a new key requires dropping one of the retained keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == needs_victim_spec(keys as nat),
    keys <= 64 ==> 1 <= keys + 1 - (if out { 1int } else { 0int }) <= 64,
))]
pub(super) fn needs_victim(keys: usize) -> bool {
    keys == KEYS
}

/// A hit in a full bucket keeps every key. A miss displaces the first lightest key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires entries.obeys_prophetic_iter_laws(), entries.decrease() is Some,
    ensures
        (out is Some) == (!present && entries.remaining().len() > 0),
        out matches Some(key) ==> exists|at: int|
            #[trigger] first_minimum(entries.remaining(), entries.remaining().len() as int, at)
            && key == entries.remaining()[at].0,
))]
pub(super) fn victim<'a, K: 'a, I: Iterator<Item = (&'a K, &'a u64)>>(entries: I, present: bool) -> Option<&'a K> {
    if present { return None; }
    let mut rest = entries;
    let mut best: Option<(&K, &u64)> = None;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut seen: int = 0;
        let ghost mut at: int = 0;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            !present, all == entries.remaining(), 0 <= seen <= all.len(),
            IteratorSpec::remaining(&rest) == all.skip(seen),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            match best {
                None => seen == 0,
                Some(pair) => first_minimum(all, seen, at) && pair == all[at],
            },
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(next) = rest.next() else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(seen == all.len());
                if best is Some { assert(first_minimum(all, all.len() as int, at)); }
            }
            return match best { Some((key, _)) => Some(key), None => None };
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(next == all[seen]); }
        let replace = match best { None => true, Some((_, count)) => *next.1 < *count };
        if replace {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i < seen implies *next.1 < *(#[trigger] all[i]).1 by {}
                at = seen;
            }
            best = Some(next);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(first_minimum(all, seen + 1, at));
            assert(all.skip(seen).drop_first() =~= all.skip(seen + 1));
            seen = seen + 1;
        }
    }
}
