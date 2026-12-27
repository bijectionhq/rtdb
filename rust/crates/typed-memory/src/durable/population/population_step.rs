//! What a maintained population opens with, which page of its source carries it on, and what each change does to a weight.
//!
//! `verification/verus/w34_c05_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an attempt begins.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opening<T> {
    /// Nothing is held and nothing was expected, so the population is counted afresh.
    Baseline,
    /// The held population is the expected one.
    Resume(T),
    Refused,
}

/// The weight of a key after one more change.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Sum {
    Overflows,
    /// The changes cancel out.
    Emptied,
    Weighs(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A key that is not there takes the change as its weight.
pub(super) open spec fn summed_to(held: Option<i64>, change: i64) -> Sum {
    match held {
        None => Sum::Weighs(change),
        Some(weight) => if weight + change < i64::MIN || weight + change > i64::MAX {
            Sum::Overflows
        } else if weight + change == 0 {
            Sum::Emptied
        } else {
            Sum::Weighs((weight + change) as i64)
        },
    }
}

/// A smaller page still leads on from what is held.
pub(super) open spec fn shorter(next: u64, prior: u64, through: u64) -> bool {
    prior < next < through
}

/// The page ends where it was asked to end, and behind what is held.
pub(super) open spec fn leads_on(position: u64, through: u64, prior: u64) -> bool {
    prior < position && position == through
}

/// Every key may be withdrawn and as many others inserted in one turn.
pub(super) open spec fn twice(limit: int, most: int) -> int {
    if limit + limit <= most { limit + limit } else { most }
}

}

/// `expected` says that the caller names a predecessor, and `same` that the held population is that one, over the same
/// relations. A predecessor never selects a replacement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Baseline <==> (held is None && !expected),
    out is Resume <==> (held is Some && expected && same),
    out matches Opening::Resume(found) ==> held == Some(found),
))]
pub(super) fn opening<T>(held: Option<T>, expected: bool, same: bool) -> Opening<T> {
    match held {
        Some(found) => if expected && same { Opening::Resume(found) } else { Opening::Refused },
        None => if expected { Opening::Refused } else { Opening::Baseline },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == summed_to(held, change)))]
pub(super) fn summed(held: Option<i64>, change: i64) -> Sum {
    let weight = match held {
        Some(weight) => weight,
        None => return Sum::Weighs(change),
    };
    if (change > 0 && weight > i64::MAX - change) || (change < 0 && weight < i64::MIN - change) {
        return Sum::Overflows;
    }
    let sum = weight + change;
    if sum == 0 { Sum::Emptied } else { Sum::Weighs(sum) }
}

/// Whether more keys are held than the selection allows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> keys > limit))]
pub(super) fn is_over(keys: usize, limit: usize) -> bool {
    keys > limit
}

/// How many keys the changes of one turn may name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == twice(limit as int, usize::MAX as int)))]
pub(super) fn turn_limit(limit: usize) -> usize {
    if limit > usize::MAX - limit { usize::MAX } else { limit + limit }
}

/// Whether an observation stands at the head that was selected. `same` says that what it names is what was expected.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same && position == head)))]
pub(super) fn stands_at(same: bool, position: u64, head: u64) -> bool {
    same && position == head
}

/// Whether a page carries the population on. `continues` says that both of its ends are of one source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (leads_on(position, through, prior) && continues),
))]
pub(super) fn carries_on(position: u64, through: u64, prior: u64, continues: bool) -> bool {
    position == through && position > prior && continues
}

/// The end of the smaller page to ask for next, if it makes progress and is smaller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> shorter(next, prior, through),
    out matches Some(end) ==> end == next,
))]
pub(super) fn shortened(next: u64, prior: u64, through: u64) -> Option<u64> {
    if next <= prior || next >= through { None } else { Some(next) }
}

/// Whether more of the source follows the page that ends at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> through < head))]
pub(super) fn is_partial(through: u64, head: u64) -> bool {
    through < head
}

/// Whether the time of a turn is not before that of the turn ahead of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> prior <= next))]
pub(super) fn is_no_earlier(prior: u64, next: u64) -> bool {
    prior <= next
}
