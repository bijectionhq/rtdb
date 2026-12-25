//! When a process renews its certificate, what it may do with its holdings meanwhile, and how long it waits after a failure.
//!
//! All instants are microseconds since the Unix epoch. The Verus area `renewal_step` proves this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The instants of one certificate's life.
#[derive(Clone, Copy)]
pub(crate) struct Times {
    /// Renewal starts.
    pub(crate) renew_at: i64,
    /// A renewal that still fails is alarmed.
    pub(crate) alarm_at: i64,
    /// The holdings are handed off.
    pub(crate) expiring_at: i64,
}

/// Where a certificate stands in its life.
#[derive(Clone, Copy)]
pub(crate) enum Stage {
    Serving,
    Overdue,
    Expiring,
    Expired,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A third of the time between two instants, and nothing where they stand the wrong way round.
pub open spec fn third_of(not_before: int, not_after: int) -> int {
    if not_before < not_after { (not_after - not_before) / 3 } else { 0 }
}

/// `pause` doubled `times` times, and never above `ceiling`.
pub open spec fn doubled(pause: int, ceiling: int, times: nat) -> int
    decreases times,
{
    if times == 0 { pause } else { doubled(if 2 * pause <= ceiling { 2 * pause } else { ceiling }, ceiling, (times - 1) as nat) }
}

}

/// A third of a certificate's life.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == third_of(not_before as int, not_after as int)))]
pub(crate) fn third_long(not_before: i64, not_after: i64) -> u64 {
    if not_before < not_after { ((not_after as i128 - not_before as i128) / 3) as u64 } else { 0 }
}

/// The instants of a certificate that is valid from `not_before` to `not_after`. Renewal starts a third of the way in and
/// at most a twelfth later (`jitter`), the alarm stands at two thirds, and the hand-off `lead` before the end but not before
/// the alarm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let part = third_of(not_before as int, not_after as int);
            &&& not_before + part <= out.renew_at <= not_before + part + part / 4
            &&& out.alarm_at == not_before + 2 * part
            &&& out.renew_at <= out.alarm_at <= out.expiring_at
            &&& out.expiring_at == if not_after - lead >= out.alarm_at { not_after - lead } else { out.alarm_at as int }
        }),
))]
pub(crate) fn instants(not_before: i64, not_after: i64, lead: u64, jitter: u64) -> Times {
    let part = third_long(not_before, not_after) as i128;
    let later = if (jitter as i128) < part / 4 { jitter as i128 } else { part / 4 };
    let start = not_before as i128;
    let alarm = start + 2 * part;
    let led = not_after as i128 - lead as i128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(3 * part <= if not_before < not_after { not_after - not_before } else { 0int });
        assert(start + part + later <= alarm);
    }
    Times {
        renew_at: (start + part + later) as i64,
        alarm_at: alarm as i64,
        expiring_at: (if led >= alarm { led } else { alarm }) as i64,
    }
}

/// Where a certificate that ends at `not_after` stands at `now`, given whether its renewal fails.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Expired <==> now >= not_after,
        out is Expiring <==> times.expiring_at <= now < not_after,
        out is Overdue <==> now < not_after && now < times.expiring_at && failing && now >= times.alarm_at,
))]
pub(crate) fn stage(now: i64, times: Times, not_after: i64, failing: bool) -> Stage {
    if now >= not_after {
        Stage::Expired
    } else if now >= times.expiring_at {
        Stage::Expiring
    } else if failing && now >= times.alarm_at {
        Stage::Overdue
    } else {
        Stage::Serving
    }
}

/// Whether a process at this stage may hold a database or claim one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (reached is Serving || reached is Overdue)))]
pub(crate) fn may_hold(reached: Stage) -> bool {
    matches!(reached, Stage::Serving | Stage::Overdue)
}

/// Whether a renewal is due. One that leaves the next renewal due has gained nothing and counts as failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now >= renew_at)))]
pub(crate) fn is_due(now: i64, renew_at: i64) -> bool { now >= renew_at }

/// The longest pause after the `failures`-th failure in a row: `floor`, doubled for each failure after the first up to 16
/// times, and never above `ceiling`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let first = if floor <= ceiling { floor as int } else { ceiling as int };
            let after = if failures == 0 { 0int } else { failures - 1 };
            &&& out == doubled(first, ceiling as int, (if after <= 16 { after } else { 16 }) as nat)
            &&& first <= out <= ceiling
        }),
))]
pub(crate) fn longest_pause(floor: u64, ceiling: u64, failures: u32) -> u64 {
    let first = if floor <= ceiling { floor } else { ceiling };
    let after = if failures == 0 { 0 } else { failures - 1 };
    let rounds = if after <= 16 { after } else { 16 };
    let mut wait = first;
    let mut left = rounds;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= wait <= ceiling,
            doubled(wait as int, ceiling as int, left as nat) == doubled(first as int, ceiling as int, rounds as nat),
        decreases left,
    ))]
    while left > 0 {
        wait = if wait <= ceiling / 2 { wait * 2 } else { ceiling };
        left -= 1;
    }
    wait
}

/// The pause itself: `longest` less the jitter, which takes at most half of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures longest - longest / 2 <= out <= longest)))]
pub(crate) fn shortened(longest: u64, jitter: u64) -> u64 {
    let half = longest / 2;
    longest - if jitter < half { jitter } else { half }
}
