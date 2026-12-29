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
#[verifier::opaque]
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
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = if 2 * wait <= ceiling { 2 * wait } else { ceiling as int };
            assert(doubled(wait as int, ceiling as int, left as nat)
                == doubled(next, ceiling as int, (left - 1) as nat)) by { reveal(doubled); }
        }
        wait = if wait <= ceiling / 2 { wait * 2 } else { ceiling };
        left -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(doubled(wait as int, ceiling as int, 0) == wait) by { reveal(doubled); } }
    wait
}

/// The pause itself: `longest` less the jitter, which takes at most half of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures longest - longest / 2 <= out <= longest))]
pub(crate) fn shortened(longest: u64, jitter: u64) -> u64 {
    let half = longest / 2;
    longest - if jitter < half { jitter } else { half }
}

/// The validity of one certificate chain.
#[derive(Clone, Copy)]
pub(crate) struct Life {
    pub(crate) not_before: i64,
    pub(crate) not_after: i64,
}

/// What a turn of the renewal does.
#[derive(Clone, Copy)]
pub(crate) enum Act {
    /// Nothing until this instant.
    Wait(i64),
    /// It asks the issuer for a chain and installs it.
    Ask,
    /// It installs the chain that the process holds already and that a consumer has not taken yet.
    Install,
}

/// When to look again: at `wanted`, or at the hand-off or the end of the chain where one of them comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= wanted,
        now < wanted ==> now < out,
        now < times.expiring_at ==> out <= times.expiring_at,
        now < not_after ==> out <= not_after,
        out == wanted || out == times.expiring_at || out == not_after,
))]
pub(crate) fn wake_at(now: i64, wanted: i64, times: Times, not_after: i64) -> i64 {
    let mut at = wanted;
    if now < times.expiring_at && times.expiring_at < at {
        at = times.expiring_at;
    }
    if now < not_after && not_after < at {
        at = not_after;
    }
    at
}

/// What a turn at `now` does, given the chain that every consumer presents, with its instants, and the one that the process
/// holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Wait <==> now < times.renew_at,
        out is Ask <==> now >= times.renew_at && presented == holds,
        out matches Act::Wait(until) ==> {
            &&& now < until <= times.renew_at
            &&& now < times.expiring_at ==> until <= times.expiring_at
            &&& now < presented.not_after ==> until <= presented.not_after
        },
))]
pub(crate) fn act(now: i64, times: Times, presented: Life, holds: Life) -> Act {
    if !is_due(now, times.renew_at) {
        Act::Wait(wake_at(now, times.renew_at, times, presented.not_after))
    } else if presented.not_before == holds.not_before && presented.not_after == holds.not_after {
        Act::Ask
    } else {
        Act::Install
    }
}

/// The failures in a row after a turn that asked or installed. Only a chain that every consumer took and that is not due
/// again already ends the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == 0 <==> installed && now < renew_at,
        out != 0 ==> out == if failures < u32::MAX { failures + 1 } else { u32::MAX as int },
))]
pub(crate) fn failures_after(failures: u32, installed: bool, now: i64, renew_at: i64) -> u32 {
    if installed && !is_due(now, renew_at) {
        0
    } else if failures < u32::MAX {
        failures + 1
    } else {
        failures
    }
}

/// When a failed turn is tried again, as far as the pause goes. A sum past the greatest time is that time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if now + wait <= i64::MAX { now + wait } else { i64::MAX as int },
))]
pub(crate) fn retry_at(now: i64, wait: u64) -> i64 {
    let at = now as i128 + wait as i128;
    if at <= i64::MAX as i128 { at as i64 } else { i64::MAX }
}
