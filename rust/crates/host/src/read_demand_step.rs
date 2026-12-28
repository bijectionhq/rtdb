//! The minutes that a node counts its certified reads in, and how many followers they ask for.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `(minute, previous, count)` once the clock shows `now`. A clock that shows an earlier minute changes nothing.
pub open spec fn rolled(held: (u64, u64, u64), now: u64) -> (u64, u64, u64) {
    if now <= held.0 { held }
    else if now == held.0 + 1 { (now, held.2, 0u64) }
    else { (now, 0u64, 0u64) }
}

pub open spec fn whole_parts(reads: int, each: int) -> int {
    if reads % each == 0 { reads / each } else { reads / each + 1 }
}

/// At least one follower, and no more than the width can say.
pub open spec fn width(reads: int, each: int) -> int {
    let parts = whole_parts(reads, each);
    if parts < 1 { 1 } else if parts > u32::MAX { u32::MAX as int } else { parts }
}

pub open spec fn capped(n: int) -> int { if n > u64::MAX { u64::MAX as int } else { n } }

pub open spec fn full(held: usize, limit: usize, known: bool) -> bool { held == limit && !known }

}

/// The reads that one follower takes in a minute.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == per_second * 60))]
pub(super) fn minute_target(per_second: u32) -> u64 {
    per_second as u64 * 60
}

/// A node counts at least one database apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= 1, asked >= 1 ==> out == asked, asked == 0 ==> out == 1))]
pub(super) fn tracked(asked: usize) -> usize {
    if asked == 0 { 1 } else { asked }
}

/// A read that a pool member relayed was counted where it came in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !relayed))]
pub(super) fn counts_here(relayed: bool) -> bool {
    !relayed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seconds / 60))]
pub(super) fn minute_of(seconds: u64) -> u64 {
    seconds / 60
}

/// Whether a database has to go before this one is counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> full(held, limit, known)))]
pub(super) fn needs_room(held: usize, limit: usize, known: bool) -> bool {
    held == limit && !known
}

/// `(minute, previous, count)` as they stand in the minute `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rolled(held, now)))]
pub(super) fn roll(held: (u64, u64, u64), now: u64) -> (u64, u64, u64) {
    let (minute, _, count) = held;
    if now <= minute {
        held
    } else if now - minute == 1 {
        (now, count, 0)
    } else {
        (now, 0, 0)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(count + 1)))]
pub(super) fn counted(count: u64) -> u64 {
    if count == u64::MAX { u64::MAX } else { count + 1 }
}

/// The ticket behind this one. The first one follows the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ticket < u64::MAX ==> out == ticket + 1, ticket == u64::MAX ==> out == 0,
))]
pub(super) fn next_ticket(ticket: u64) -> u64 {
    if ticket == u64::MAX { 0 } else { ticket + 1 }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct ReadMinute {
    pub(super) minute: u64,
    pub(super) count: u64,
    pub(super) previous: u64,
    pub(super) ticket: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadMinute {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.minute == minute, out.count == 0, out.previous == 0, out.ticket == 0,
    ))]
    pub(super) fn starting(minute: u64) -> Self {
        Self { minute, count: 0, previous: 0, ticket: 0 }
    }

    /// Charge the read to the rolled window and issue the ticket held before the charge.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == old(self).ticket,
            out < u64::MAX ==> final(self).ticket == out + 1,
            out == u64::MAX ==> final(self).ticket == 0,
            {
                let window = rolled((old(self).minute, old(self).previous, old(self).count), now);
                &&& final(self).minute == window.0
                &&& final(self).previous == window.1
                &&& final(self).count == capped(window.2 + 1)
            },
    ))]
    pub(super) fn record(&mut self, now: u64) -> u64 {
        let (minute, previous, count) = roll((self.minute, self.previous, self.count), now);
        let ticket = self.ticket;
        *self = Self { minute, previous, count: counted(count), ticket: next_ticket(ticket) };
        ticket
    }
}

/// The reads of the busier one of two minutes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= count, out >= previous, out == count || out == previous,
))]
pub(super) fn busier(count: u64, previous: u64) -> u64 {
    if count < previous { previous } else { count }
}

/// How many followers take `reads` in a minute, where each takes `each`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires each > 0,
    ensures out == width(reads as int, each as int), out >= 1,
))]
pub(super) fn follower_width(reads: u64, each: u64) -> u32 {
    let whole = reads / each;
    if whole >= u32::MAX as u64 {
        u32::MAX
    } else if reads % each != 0 {
        whole as u32 + 1
    } else if whole == 0 {
        1
    } else {
        whole as u32
    }
}
