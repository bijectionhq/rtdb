//! Which of two reads dates the rows of an owner, and at which of two instants the owner looks again.
//!
//! `verification/verus/w26_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A count is after no count, and after every smaller one.
pub open spec fn after(started: Option<u128>, held: Option<u128>) -> bool {
    match (started, held) {
        (Some(started), Some(held)) => started > held,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

/// The ticks decide, and the suspend counts between two reads of one tick.
pub open spec fn dated_later(ticks: Ordering, started: Option<u128>, held: Option<u128>) -> bool {
    ticks == Ordering::Greater || (ticks == Ordering::Equal && after(started, held))
}
}

/// Whether the suspend count of a read is after the held one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> after(started, held)))]
pub(crate) fn counted_after(started: Option<u128>, held: Option<u128>) -> bool {
    match started {
        None => false,
        Some(started) => match held {
            None => true,
            Some(held) => started > held,
        },
    }
}

/// Whether a read dates the rows from now on. `ticks` compares its start with the held one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> dated_later(ticks, started, held)))]
pub(crate) fn redates(ticks: Ordering, started: Option<u128>, held: Option<u128>) -> bool {
    match ticks {
        Ordering::Greater => true,
        Ordering::Equal => counted_after(started, held),
        Ordering::Less => false,
    }
}

/// Whether an owner looks at the end of its hold. `end` compares that end with the next periodic look.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> end != Ordering::Greater))]
pub(crate) fn looks_at_end(end: Ordering) -> bool {
    match end {
        Ordering::Greater => false,
        Ordering::Equal | Ordering::Less => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_read_dates_rows_as_the_pair_of_its_tick_and_count_does() {
    let counts = [None, Some(0), Some(1)];
    for (tick, held_tick) in [(0, 1), (1, 1), (1, 0)] {
        for started in counts {
            for held in counts {
                assert_eq!(redates(tick.cmp(&held_tick), started, held), (tick, started) > (held_tick, held));
            }
        }
        assert_eq!(looks_at_end(tick.cmp(&held_tick)), tick <= held_tick);
    }
}
