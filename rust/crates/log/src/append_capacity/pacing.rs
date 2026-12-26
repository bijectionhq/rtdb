//! What a seat has in flight, and how the replies to its groups move the bytes that it may have there.
//!
//! A slot and its bytes are taken by a claim and come back whole when the claim ends. The byte budget paces the seat: it
//! never falls below its floor nor passes the ceiling, and one failed round shrinks it once. Every time is in nanoseconds of
//! the node's monotonic clock. `verification/verus/append_pacing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::budget::count_admits_one;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_value::budget::count_admits_one;
#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, prelude::*};

/// Floor on the per-seat in-flight byte budget so small groups still double-buffer while
/// heavy multi-hundred-KiB batches wait once they exceed the pipe's measured BDP.
pub const MIN_INFLIGHT_BYTES: u64 = 262_144;
/// How long the least round time and the highest rate that were seen stay believed.
const BASELINE_NANOS: u64 = 10_000_000_000;

/// What one seat has in flight.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Default))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Occupied {
    pub(super) groups: usize,
    pub(super) bytes: u64,
}

/// One group in flight: what comes back when it ends, and what its reply is measured against.
#[derive(Clone, Copy)]
pub(super) struct Claim {
    /// The bytes that the claim added to the seat's count.
    pub(super) charge: u64,
    pub(super) bytes: u64,
    pub(super) sent: u64,
    /// The generation of the limits that admitted it.
    pub(super) generation: u64,
    /// The bytes acknowledged before it was sent.
    pub(super) delivered: u64,
    /// It filled the byte budget.
    pub(super) saturated: bool,
    /// Another group was in flight.
    pub(super) overlapping: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Baseline {
    pub(super) rtt: u64,
    pub(super) at: u64,
}

#[derive(Clone, Copy)]
pub(super) struct Peak {
    pub(super) rate: u64,
    pub(super) at: u64,
}

/// The limits of the node's seats for one pool, and what their next change is judged by.
pub(super) struct Pace {
    pub(super) cap: usize,
    pub(super) ceiling: u64,
    pub(super) budget: u64,
    /// One group at a time, until a round shows the time of an empty pipe again.
    pub(super) probing: bool,
    pub(super) generation: u64,
    pub(super) delivered: u64,
    pub(super) peak: Option<Peak>,
    pub(super) base: Option<Baseline>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn more(held: u64, bytes: u64) -> u64 {
    if held + bytes > u64::MAX { u64::MAX } else { (held + bytes) as u64 }
}

pub(super) open spec fn less(held: int, bytes: int) -> int { if bytes < held { held - bytes } else { 0 } }

pub(super) open spec fn next_generation(current: u64) -> u64 {
    if current == u64::MAX { 0 } else { (current + 1) as u64 }
}

pub(super) open spec fn backoff(budget: u64) -> int {
    if budget / 2 < 262_144 { 262_144 } else { budget / 2 }
}

impl Pace {
    pub(super) open spec fn within(self) -> bool { 262_144 <= self.budget <= self.ceiling }

    /// One more group beside `held` breaks no limit. The byte budget may be passed by the last group alone.
    pub(super) open spec fn admits_beside(self, held: Occupied) -> bool {
        held.groups > 0 ==> !self.probing && held.groups + 1 <= self.cap && held.bytes < self.budget
    }

    /// `next` has the limits of `self`, so a claim made under the one is current under the other.
    pub(super) open spec fn same_limits(self, next: Pace) -> bool {
        self.budget == next.budget && self.probing == next.probing && self.generation == next.generation
    }

    /// Acknowledgement invalidates outstanding claims exactly when it changes the limits.
    pub(super) open spec fn renewed(self, next: Pace) -> bool {
        next.generation == if self.probing == next.probing && self.budget == next.budget {
            self.generation
        } else {
            next_generation(self.generation)
        }
    }
}

/// The whole part of `x / n`, no higher than the largest count.
pub(super) open spec fn is_whole(out: u64, x: int, n: int) -> bool {
    out * n <= x && (out < u64::MAX ==> x < (out + 1) * n)
}

proof fn a_whole_part(x: int, n: int, out: u64)
    requires
        0 <= x, 0 < n,
        out == if x / n > u64::MAX { u64::MAX as int } else { x / n },
    ensures
        is_whole(out, x, n),
{
    lemma_fundamental_div_mod(x, n);
    lemma_mod_pos_bound(x, n);
    let q = x / n;
    let r = x % n;
    let kept = out as int;
    assert(q * n <= x) by (nonlinear_arith) requires x == n * q + r, 0 <= r;
    assert(x < (q + 1) * n) by (nonlinear_arith) requires x == n * q + r, r < n;
    assert(kept * n <= q * n) by (nonlinear_arith) requires kept <= q, 0 < n;
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n > 0,
    ensures is_whole(out, x as int, n as int),
))]
pub(super) fn whole(x: u128, n: u128) -> u64 {
    let exact = x / n;
    let out = if exact > u64::MAX as u128 { u64::MAX } else { exact as u64 };
    #[cfg(verus_keep_ghost)]
    proof! { a_whole_part(x as int, n as int, out); }
    out
}

/// Time since startup, capped at the last tick the sampling window can represent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if nanos as int > u64::MAX { u64::MAX as int } else { nanos as int },
))]
pub(super) fn tick(nanos: u128) -> u64 { whole(nanos, 1) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if a < b { b } else { a }))]
fn larger(a: u64, b: u64) -> u64 { if a < b { b } else { a } }

/// The bytes per second of a round that carried `bytes` in `nanos`, and at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nanos > 0,
    ensures
        out >= 1,
        out > 1 ==> out * nanos <= bytes * 1_000_000_000,
        out < u64::MAX ==> bytes * 1_000_000_000 < (out + 1) * nanos,
))]
fn rate(bytes: u64, nanos: u64) -> u64 {
    let exact = whole(bytes as u128 * 1_000_000_000, nanos as u128);
    let out = larger(exact, 1);
    #[cfg(verus_keep_ghost)]
    proof! { assert((exact + 1) * nanos <= (out + 1) * nanos) by (nonlinear_arith) requires exact <= out, nanos > 0; }
    out
}

/// The bytes that a pipe of this rate holds in one round, and at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1,
    out > 1 ==> out * 1_000_000_000 <= rate * nanos,
    out < u64::MAX ==> rate * nanos < (out + 1) * 1_000_000_000,
))]
fn held_by_pipe(rate: u64, nanos: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= rate * nanos <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
            requires 0 <= rate <= 0xffff_ffff_ffff_ffff, 0 <= nanos <= 0xffff_ffff_ffff_ffff;
    }
    larger(whole(rate as u128 * nanos as u128, 1_000_000_000), 1)
}

/// A quarter more than `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= bytes / 4,
    bytes <= u64::MAX / 5 ==> out == 5 * bytes / 4,
    bytes > u64::MAX / 5 ==> out == u64::MAX / 4,
))]
fn quarter_more(bytes: u64) -> u64 { bytes.saturating_mul(5) / 4 }

/// The highest rate still believed after a round of rate `seen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.rate >= seen,
    out.at + 10_000_000_000 > now,
    held matches Some(peak) ==> (peak.at + 10_000_000_000 > now ==> out.rate >= peak.rate),
    out == (Peak { rate: seen, at: now }) || held == Some(out),
))]
fn peak_after(held: Option<Peak>, seen: u64, now: u64) -> Peak {
    match held {
        Some(held) => if seen < held.rate && now.saturating_sub(held.at) < BASELINE_NANOS { held } else { Peak { rate: seen, at: now } },
        None => Peak { rate: seen, at: now },
    }
}

/// The full second of a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out * 1_000_000_000 <= nanos < (out + 1) * 1_000_000_000))]
pub(super) fn second_of(nanos: u64) -> u64 { nanos / 1_000_000_000 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Claim {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == less(now as int, self.sent as int)))]
    pub(super) fn elapsed(&self, now: u64) -> u64 { now.saturating_sub(self.sent) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Occupied {
    /// Takes a slot for `bytes`, or changes nothing. An empty seat always takes one, whatever its size.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> pace.admits_beside(*old(self)),
        out is None ==> *final(self) == *old(self),
        out matches Some(claim) ==> {
            &&& final(self).groups == old(self).groups + 1
            &&& final(self).bytes == old(self).bytes + claim.charge
            &&& final(self).bytes == more(old(self).bytes, bytes)
            &&& claim.bytes == bytes && claim.sent == now
            &&& claim.generation == pace.generation && claim.delivered == pace.delivered
            &&& claim.overlapping <==> old(self).groups > 0
            &&& claim.saturated <==> final(self).bytes >= pace.budget
        },
    ))]
    pub(super) fn claim(&mut self, pace: &Pace, bytes: u64, now: u64) -> Option<Claim> {
        if !pace.admits(self.groups, self.bytes) { return None; }
        let held = self.bytes;
        let overlapping = self.groups > 0;
        self.groups += 1;
        self.bytes = held.saturating_add(bytes);
        Some(Claim {
            charge: self.bytes - held,
            bytes,
            sent: now,
            generation: pace.generation,
            delivered: pace.delivered,
            saturated: self.bytes >= pace.budget,
            overlapping,
        })
    }

    /// Gives back the slot and the bytes of an ended claim.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).groups == less(old(self).groups as int, 1),
        final(self).bytes == less(old(self).bytes as int, claim.charge as int),
    ))]
    pub(super) fn release(&mut self, claim: &Claim) {
        self.groups = self.groups.saturating_sub(1);
        self.bytes = self.bytes.saturating_sub(claim.charge);
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Pace {
    /// The limits before any reply: `cap` groups, and the least bytes. `append` is the most that one append carries.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.within(), out.cap == cap, out.budget == 262_144, !out.probing, out.base is None, out.peak is None,
        out.generation == 0, out.delivered == 0,
    ))]
    pub(super) fn new(cap: usize, append: usize) -> Self {
        let ceiling = larger((cap as u64).saturating_mul(append as u64), MIN_INFLIGHT_BYTES);
        Self { cap, ceiling, budget: MIN_INFLIGHT_BYTES, probing: false, generation: 0, delivered: 0, peak: None, base: None }
    }

    /// Whether another group may be claimed beside `groups` in flight holding `bytes`: always the first, so an append
    /// never waits on an empty pipe; otherwise not in ProbeRTT, one more slot under the hard `cap` (Logkeeper
    /// `Budget.slots`), and room left under the byte budget. The byte budget is admitted before the group's size is
    /// known, so in-flight bytes may pass it by the last admitted group: a pacing bound, not a hard cap.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admits_beside(Occupied { groups, bytes })))]
    pub(super) fn admits(&self, groups: usize, bytes: u64) -> bool {
        groups == 0 || (!self.probing && count_admits_one(groups, self.cap) && bytes < self.budget)
    }

    /// Moves the limits. Any change makes the claims before it stale.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).probing == probing, final(self).budget == budget,
        old(self).renewed(*final(self)),
        final(self).generation == old(self).generation <==> old(self).same_limits(*final(self)),
        final(self).cap == old(self).cap, final(self).ceiling == old(self).ceiling,
        final(self).delivered == old(self).delivered, final(self).peak == old(self).peak, final(self).base == old(self).base,
    ))]
    fn set_limits(&mut self, probing: bool, budget: u64) {
        if probing != self.probing || budget != self.budget {
            self.probing = probing;
            self.budget = budget;
            self.supersede();
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).generation != old(self).generation,
        final(self).generation == next_generation(old(self).generation),
        final(self).cap == old(self).cap, final(self).ceiling == old(self).ceiling,
        final(self).budget == old(self).budget, final(self).probing == old(self).probing,
        final(self).delivered == old(self).delivered, final(self).peak == old(self).peak, final(self).base == old(self).base,
    ))]
    fn supersede(&mut self) {
        self.generation = if self.generation == u64::MAX { 0 } else { self.generation + 1 };
    }

    /// Half the budget, and never less than the floor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out >= 262_144,
        out == backoff(self.budget),
        self.within() ==> out <= self.budget,
        self.budget > 262_144 ==> out < self.budget,
    ))]
    fn halved(&self) -> u64 { larger(self.budget / 2, MIN_INFLIGHT_BYTES) }

    /// `bytes` between the floor and the ceiling.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.within() ==> 262_144 <= out <= self.ceiling,
        self.within() && 262_144 <= bytes <= self.ceiling ==> out == bytes,
    ))]
    fn bounded(&self, bytes: u64) -> u64 {
        let least = larger(bytes, MIN_INFLIGHT_BYTES);
        if least > self.ceiling { self.ceiling } else { least }
    }

    /// The outcome of a round is unknown. The rest of the round is stale after that, even at the floor, so one failed
    /// round shrinks the budget once.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        old(self).within() ==> final(self).within(),
        final(self).cap == old(self).cap,
        final(self).ceiling == old(self).ceiling, final(self).delivered == old(self).delivered,
        final(self).base == old(self).base, final(self).peak == old(self).peak,
        claim.generation != old(self).generation ==> *final(self) == *old(self),
        claim.generation == old(self).generation ==> {
            &&& final(self).generation != claim.generation
            &&& final(self).generation == next_generation(claim.generation)
            &&& final(self).budget == backoff(old(self).budget)
            &&& !final(self).probing
            &&& old(self).within() ==> final(self).budget <= old(self).budget
            &&& old(self).budget > 262_144 ==> final(self).budget < old(self).budget
        },
    ))]
    pub(super) fn unknown(&mut self, claim: &Claim) {
        if claim.generation != self.generation { return; }
        self.budget = self.halved();
        self.probing = false;
        self.supersede();
    }

    /// The least round time is `rtt` now, and the budget is what a pipe of rate `peak` holds in it, and a quarter more.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        old(self).within() ==> final(self).within(),
        final(self).cap == old(self).cap, final(self).ceiling == old(self).ceiling,
        final(self).delivered == old(self).delivered,
        final(self).base == Some(Baseline { rtt, at: now }),
        !final(self).probing,
        old(self).renewed(*final(self)),
        final(self).generation == old(self).generation <==> old(self).same_limits(*final(self)),
    ))]
    fn adopt(&mut self, rtt: u64, now: u64, peak: u64) {
        self.base = Some(Baseline { rtt, at: now });
        let budget = self.bounded(quarter_more(held_by_pipe(peak, rtt)));
        self.set_limits(false, budget);
    }

    /// A quorum holds the group of `claim`, after `elapsed`. A claim of older limits moves none. A round of twice the
    /// least time shrinks the budget, and only a round that filled the budget raises it.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        old(self).within() ==> final(self).within(),
        final(self).cap == old(self).cap, final(self).ceiling == old(self).ceiling,
        final(self).delivered == more(old(self).delivered, claim.bytes),
        old(self).renewed(*final(self)),
        elapsed == 0 || claim.generation != old(self).generation ==>
            old(self).same_limits(*final(self)) && final(self).base == old(self).base,
        final(self).generation == old(self).generation <==> old(self).same_limits(*final(self)),
        elapsed > 0 && claim.generation == old(self).generation && old(self).probing ==>
            !final(self).probing && final(self).base == Some(Baseline { rtt: elapsed, at: now }),
        final(self).probing && !old(self).probing ==>
            old(self).cap != 1 && old(self).base is Some && elapsed > old(self).base->0.rtt
                && now - old(self).base->0.at >= 10_000_000_000,
        old(self).within() && !old(self).probing && old(self).base is Some && final(self).budget > old(self).budget ==>
            claim.saturated,
        old(self).within() && !old(self).probing && old(self).base is Some && elapsed >= 2 * old(self).base->0.rtt
            && now - old(self).base->0.at < 10_000_000_000 ==> final(self).budget <= old(self).budget,
    ))]
    pub(super) fn acknowledge(&mut self, claim: &Claim, elapsed: u64, now: u64) {
        self.delivered = self.delivered.saturating_add(claim.bytes);
        if elapsed == 0 { return; }
        let carried = larger(self.delivered.saturating_sub(claim.delivered), claim.bytes);
        let peak = peak_after(self.peak, rate(carried, elapsed), now);
        self.peak = Some(peak);
        if claim.generation != self.generation { return; }
        let base = match self.base {
            Some(base) => base,
            None => { self.adopt(elapsed, now, peak.rate); return; }
        };
        if self.probing { self.adopt(elapsed, now, peak.rate); return; }
        let aged = now.saturating_sub(base.at) >= BASELINE_NANOS;
        if elapsed > base.rtt && aged && self.cap != 1 {
            let budget = if elapsed as u128 >= 2 * base.rtt as u128 { self.halved() } else { self.budget };
            self.set_limits(true, budget);
            return;
        }
        let kept = if elapsed <= base.rtt || aged { Baseline { rtt: elapsed, at: now } } else { base };
        self.base = Some(kept);
        if elapsed as u128 >= 2 * kept.rtt as u128 {
            let budget = self.halved();
            self.set_limits(false, budget);
        } else if claim.saturated && 2 * elapsed as u128 <= 3 * kept.rtt as u128 {
            let target = quarter_more(held_by_pipe(peak.rate, kept.rtt));
            let budget = self.bounded(larger(target, quarter_more(self.budget)));
            self.set_limits(false, budget);
        }
    }
}
