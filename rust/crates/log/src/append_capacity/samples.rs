//! The acknowledged groups of the last minute, and the append rate that they show.
//!
//! Every second has one bucket, which the same second of the next minute takes over, so a sample counts for sixty seconds
//! and then no longer. `verification/verus/append_pacing` mounts this file.

#![allow(unexpected_cfgs)]

use crate::append_capacity_step::{duration_seconds, timed_sample};
use super::pacing::whole;
#[cfg(verus_keep_ghost)]
use super::pacing::{is_whole, less, more};
#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, prelude::*};

/// Cumulative acknowledged groups. Times are in nanoseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Default))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Totals {
    pub(super) groups: u64,
    pub(super) overlapping_groups: u64,
    pub(super) submit_groups: u64,
    pub(super) submits: u64,
    pub(super) elapsed: u64,
}

/// The groups acknowledged in one second.
#[derive(Clone, Copy)]
pub(super) struct Bucket {
    pub(super) second: u64,
    pub(super) count: u64,
    pub(super) bytes: u64,
    pub(super) elapsed: u64,
    pub(super) submit_batches: u64,
    pub(super) submits: u64,
}

pub(super) struct Window {
    pub(super) buckets: [Bucket; 60],
}

/// What the live buckets hold together.
pub(super) struct Sum {
    pub(super) newest: Option<u64>,
    pub(super) newest_submits: Option<u64>,
    pub(super) count: u128,
    pub(super) bytes: u128,
    pub(super) elapsed: u128,
    pub(super) submit_batches: u128,
    pub(super) submits: u128,
}

pub(super) struct Shown {
    pub(super) appends_per_second: u64,
    /// The nanoseconds until the newest sample leaves the window.
    pub(super) valid_for: u64,
    pub(super) grouping: Option<ShownGrouping>,
}

pub(super) struct ShownGrouping {
    pub(super) submits_per_batch_milli: u64,
    pub(super) valid_for: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Which number of a bucket is added up.
pub(super) enum Part { Count, Bytes, Elapsed, Batches, Submits }

pub(super) open spec fn part_of(bucket: Bucket, part: Part) -> u64 {
    match part {
        Part::Count => bucket.count,
        Part::Bytes => bucket.bytes,
        Part::Elapsed => bucket.elapsed,
        Part::Batches => bucket.submit_batches,
        Part::Submits => bucket.submits,
    }
}

/// The bucket has a sample that is younger than a minute at `second`.
pub(super) open spec fn live(bucket: Bucket, second: u64) -> bool { bucket.count > 0 && second - bucket.second < 60 }

/// `part` of the live ones among the first `to` buckets.
pub(super) open spec fn summed(buckets: Seq<Bucket>, second: u64, part: Part, to: nat) -> int
    decreases to,
{
    if to == 0 {
        0
    } else {
        summed(buckets, second, part, (to - 1) as nat)
            + if live(buckets[to - 1], second) { part_of(buckets[to - 1], part) as int } else { 0 }
    }
}

/// The bucket is live and, where `batches` asks for it, had an append of submits.
pub(super) open spec fn counted(bucket: Bucket, second: u64, batches: bool) -> bool {
    live(bucket, second) && (batches ==> bucket.submit_batches > 0)
}

/// `newest` is the latest second of the first `to` buckets that count.
pub(super) open spec fn is_newest(newest: Option<u64>, buckets: Seq<Bucket>, second: u64, batches: bool, to: int) -> bool {
    match newest {
        None => forall|i: int| 0 <= i < to ==> !#[trigger] counted(buckets[i], second, batches),
        Some(latest) => {
            &&& exists|i: int| 0 <= i < to && #[trigger] counted(buckets[i], second, batches) && buckets[i].second == latest
            &&& forall|i: int| 0 <= i < to && #[trigger] counted(buckets[i], second, batches) ==> buckets[i].second <= latest
        },
    }
}

pub(super) open spec fn later_of(newest: Option<u64>, second: u64) -> Option<u64> {
    match newest {
        Some(latest) => if second <= latest { newest } else { Some(second) },
        None => Some(second),
    }
}

proof fn the_newest_of_one_more(newest: Option<u64>, buckets: Seq<Bucket>, second: u64, batches: bool, at: int)
    requires
        0 <= at < buckets.len(),
        is_newest(newest, buckets, second, batches, at),
    ensures
        is_newest(
            if counted(buckets[at], second, batches) { later_of(newest, buckets[at].second) } else { newest },
            buckets, second, batches, at + 1,
        ),
{
    assert(counted(buckets[at], second, batches) == counted(buckets[at], second, batches));
    match newest {
        Some(latest) => {
            let i = choose|i: int| 0 <= i < at && #[trigger] counted(buckets[i], second, batches) && buckets[i].second == latest;
            assert(counted(buckets[i], second, batches));
        },
        None => {},
    }
}

/// Every sample lies in the bucket of its second, so a second finds what was recorded in it.
pub(super) open spec fn placed(buckets: Seq<Bucket>) -> bool {
    forall|i: int| 0 <= i < buckets.len() && (#[trigger] buckets[i]).count > 0 ==> buckets[i].second % 60 == i
}

/// The bucket of `second` with one more group. What it held of an earlier second is gone.
pub(super) open spec fn with_group(held: Bucket, second: u64, bytes: u64, elapsed: u64, submits: Option<usize>) -> Bucket {
    let own = held.second == second;
    let batches = if own { held.submit_batches } else { 0 };
    let earlier = if own { held.submits } else { 0 };
    Bucket {
        second,
        count: more(if own { held.count } else { 0 }, 1),
        bytes: more(if own { held.bytes } else { 0 }, bytes),
        elapsed: more(if own { held.elapsed } else { 0 }, elapsed),
        submit_batches: if submits is Some { more(batches, 1) } else { batches },
        submits: match submits { Some(n) => more(earlier, n as u64), None => earlier },
    }
}

/// When the samples of `second` leave the window, or the last time there is.
pub(super) open spec fn end_of(second: u64) -> int {
    if (second + 60) * 1_000_000_000 > u64::MAX { u64::MAX as int } else { (second + 60) * 1_000_000_000 }
}

pub(super) open spec fn mean_part(bytes: u128) -> u128 { if bytes == 0 { 1 } else { bytes } }

pub(super) open spec fn wanted_bytes(budget: u64, count: u128) -> int {
    if budget * count > u128::MAX { u128::MAX as int } else { budget * count }
}

}

/// How many of `count` groups with `bytes` in all fill `budget` at once: rounded up, at least one, and no more than `cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1,
    out > 1 ==> out <= cap,
    out < cap ==> wanted_bytes(budget, count) <= out * mean_part(bytes),
    out > 1 && out < cap ==> (out - 1) * mean_part(bytes) < wanted_bytes(budget, count),
))]
fn beside(budget: u64, count: u128, bytes: u128, cap: usize) -> u64 {
    let part = if bytes == 0 { 1 } else { bytes };
    let wanted = (budget as u128).saturating_mul(count);
    let exact = wanted / part;
    let rest = wanted % part;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(wanted as int, part as int);
        lemma_mod_pos_bound(wanted as int, part as int);
        assert(exact * part == part * exact) by (nonlinear_arith);
    }
    if exact >= cap as u128 { return if cap == 0 { 1 } else { cap as u64 }; }
    let out = if rest != 0 { exact as u64 + 1 } else if exact == 0 { 1 } else { exact as u64 };
    #[cfg(verus_keep_ghost)]
    proof! {
        if rest != 0 {
            assert(out * part == exact * part + part) by (nonlinear_arith) requires out == exact + 1;
            assert((out - 1) * part == exact * part) by (nonlinear_arith) requires out == exact + 1;
        } else {
            assert(exact * part <= out * part) by (nonlinear_arith) requires exact <= out, part > 0;
            if out > 1 {
                assert((out - 1) * part == exact * part - part) by (nonlinear_arith) requires out == exact;
            }
        }
    }
    out
}

/// How long the samples of `second` still count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == less(end_of(second), now as int)))]
fn left_of(second: u64, now: u64) -> u64 {
    second.saturating_add(60).saturating_mul(1_000_000_000).saturating_sub(now)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later_of(newest, second)))]
fn later(newest: Option<u64>, second: u64) -> Option<u64> {
    match newest {
        Some(latest) => if second <= latest { newest } else { Some(second) },
        None => Some(second),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Totals {
    /// Counts one acknowledged group, also one that took no time.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).groups == more(old(self).groups, 1),
        final(self).overlapping_groups == if overlapping { more(old(self).overlapping_groups, 1) } else { old(self).overlapping_groups },
        final(self).submit_groups == if submits is Some { more(old(self).submit_groups, 1) } else { old(self).submit_groups },
        final(self).submits == match submits { Some(n) => more(old(self).submits, n as u64), None => old(self).submits },
        final(self).elapsed == more(old(self).elapsed, elapsed),
    ))]
    pub(super) fn add(&mut self, overlapping: bool, elapsed: u64, submits: Option<usize>) {
        self.groups = self.groups.saturating_add(1);
        if overlapping { self.overlapping_groups = self.overlapping_groups.saturating_add(1); }
        self.elapsed = self.elapsed.saturating_add(elapsed);
        if let Some(n) = submits {
            self.submit_groups = self.submit_groups.saturating_add(1);
            self.submits = self.submits.saturating_add(n as u64);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Window {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        placed(out.buckets@), forall|i: int| 0 <= i < 60 ==> (#[trigger] out.buckets@[i]).count == 0,
    ))]
    pub(super) fn empty() -> Self {
        let none = Bucket { second: 0, count: 0, bytes: 0, elapsed: 0, submit_batches: 0, submits: 0 };
        Self { buckets: [none; 60] }
    }

    /// Counts one acknowledged group in the second of `now`. One that took no time shows no rate and is left out.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        placed(old(self).buckets@) ==> placed(final(self).buckets@),
        elapsed == 0 ==> final(self).buckets@ == old(self).buckets@,
        elapsed > 0 ==> ({
            let second = (now / 1_000_000_000) as u64;
            let at = second % 60;
            final(self).buckets@ == old(self).buckets@.update(
                at as int, with_group(old(self).buckets@[at as int], second, bytes, elapsed, submits))
        }),
    ))]
    pub(super) fn record(&mut self, now: u64, bytes: u64, elapsed: u64, submits: Option<usize>) {
        if !timed_sample(elapsed) { return; }
        let second = duration_seconds(now);
        let at = (second % 60) as usize;
        let held = self.buckets[at];
        let mut next = if held.second == second {
            held
        } else {
            Bucket { second, count: 0, bytes: 0, elapsed: 0, submit_batches: 0, submits: 0 }
        };
        next.count = next.count.saturating_add(1);
        next.bytes = next.bytes.saturating_add(bytes);
        next.elapsed = next.elapsed.saturating_add(elapsed);
        if let Some(n) = submits {
            next.submit_batches = next.submit_batches.saturating_add(1);
            next.submits = next.submits.saturating_add(n as u64);
        }
        self.buckets[at] = next;
    }

    /// Adds up the samples that are younger than a minute at `second`, and leaves out all others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.count == summed(self.buckets@, second, Part::Count, 60),
        out.bytes == summed(self.buckets@, second, Part::Bytes, 60),
        out.elapsed == summed(self.buckets@, second, Part::Elapsed, 60),
        out.submit_batches == summed(self.buckets@, second, Part::Batches, 60),
        out.submits == summed(self.buckets@, second, Part::Submits, 60),
        is_newest(out.newest, self.buckets@, second, false, 60),
        is_newest(out.newest_submits, self.buckets@, second, true, 60),
        out.count <= 60 * 0xffff_ffff_ffff_ffff, out.submits <= 60 * 0xffff_ffff_ffff_ffff,
    ))]
    fn sum(&self, second: u64) -> Sum {
        let mut sum = Sum { newest: None, newest_submits: None, count: 0, bytes: 0, elapsed: 0, submit_batches: 0, submits: 0 };
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= 60,
                self.buckets@.len() == 60,
                sum.count == summed(self.buckets@, second, Part::Count, at as nat),
                sum.bytes == summed(self.buckets@, second, Part::Bytes, at as nat),
                sum.elapsed == summed(self.buckets@, second, Part::Elapsed, at as nat),
                sum.submit_batches == summed(self.buckets@, second, Part::Batches, at as nat),
                sum.submits == summed(self.buckets@, second, Part::Submits, at as nat),
                sum.count <= at * 0xffff_ffff_ffff_ffff,
                sum.bytes <= at * 0xffff_ffff_ffff_ffff,
                sum.elapsed <= at * 0xffff_ffff_ffff_ffff,
                sum.submit_batches <= at * 0xffff_ffff_ffff_ffff,
                sum.submits <= at * 0xffff_ffff_ffff_ffff,
                is_newest(sum.newest, self.buckets@, second, false, at as int),
                is_newest(sum.newest_submits, self.buckets@, second, true, at as int),
            decreases 60 - at,
        ))]
        while at < 60 {
            let bucket = self.buckets[at];
            #[cfg(verus_keep_ghost)]
            proof! {
                the_newest_of_one_more(sum.newest, self.buckets@, second, false, at as int);
                the_newest_of_one_more(sum.newest_submits, self.buckets@, second, true, at as int);
            }
            if bucket.count > 0 && second.saturating_sub(bucket.second) < 60 {
                sum.newest = later(sum.newest, bucket.second);
                sum.count += bucket.count as u128;
                sum.bytes += bucket.bytes as u128;
                sum.elapsed += bucket.elapsed as u128;
                sum.submit_batches += bucket.submit_batches as u128;
                sum.submits += bucket.submits as u128;
                if bucket.submit_batches > 0 { sum.newest_submits = later(sum.newest_submits, bucket.second); }
            }
            at += 1;
        }
        sum
    }

    /// The appends per second that the last minute shows for a seat with this budget and `cap`, or nothing without a
    /// sample. The rate is never above that of `cap` groups in flight, and never below that of one at a time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let second = (now / 1_000_000_000) as u64;
            let count = summed(self.buckets@, second, Part::Count, 60);
            let elapsed = summed(self.buckets@, second, Part::Elapsed, 60);
            &&& out is None <==> elapsed == 0
                || forall|i: int| 0 <= i < 60 ==> !#[trigger] counted(self.buckets@[i], second, false)
            &&& out matches Some(shown) ==> {
                &&& shown.appends_per_second * elapsed <= count * (if cap == 0 { 1 } else { cap as int }) * 1_000_000_000
                &&& shown.appends_per_second < u64::MAX ==> count * 1_000_000_000 < (shown.appends_per_second + 1) * elapsed
                &&& exists|newest: u64| #[trigger] is_newest(Some(newest), self.buckets@, second, false, 60)
                    && shown.valid_for == less(end_of(newest), now as int)
                &&& shown.grouping matches Some(grouping) ==> is_whole(
                    grouping.submits_per_batch_milli,
                    summed(self.buckets@, second, Part::Submits, 60) * 1_000,
                    summed(self.buckets@, second, Part::Batches, 60),
                )
            }
        }),
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    pub(super) fn estimate(&self, now: u64, budget: u64, cap: usize) -> Option<Shown> {
        let sum = self.sum(duration_seconds(now));
        let newest = match sum.newest { Some(newest) => newest, None => return None };
        if sum.elapsed == 0 { return None; }
        let groups = beside(budget, sum.count, sum.bytes, cap);
        let in_flight = sum.count.saturating_mul(groups as u128);
        let appends = in_flight.saturating_mul(1_000_000_000);
        let appends_per_second = whole(appends, sum.elapsed);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (n, g) = (sum.count as int, groups as int);
            let most = if cap == 0 { 1 } else { cap as int };
            assert(n <= n * g <= n * most) by (nonlinear_arith) requires 0 <= n, 1 <= g <= most;
            assert(n * 1_000_000_000 <= appends <= n * most * 1_000_000_000);
        }
        let grouping = match sum.newest_submits {
            Some(latest) if sum.submit_batches > 0 => Some(ShownGrouping {
                submits_per_batch_milli: whole(sum.submits * 1_000, sum.submit_batches),
                valid_for: left_of(latest, now),
            }),
            _ => None,
        };
        let shown = Shown { appends_per_second, valid_for: left_of(newest, now), grouping };
        #[cfg(verus_keep_ghost)]
        proof! {
            let second = (now / 1_000_000_000) as u64;
            assert(is_newest(Some(newest), self.buckets@, second, false, 60)
                && shown.valid_for == less(end_of(newest), now as int));
            assert(shown.appends_per_second * sum.elapsed <= sum.count * (if cap == 0 { 1 } else { cap as int }) * 1_000_000_000);
            assert(shown.appends_per_second < u64::MAX ==> sum.count * 1_000_000_000 < (shown.appends_per_second + 1) * sum.elapsed);
        }
        Some(shown)
    }
}
