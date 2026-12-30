#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const INITIAL_US: u64 = 10_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const CAP_US: u64 = 500_000;

/// One call's exclusive deadline, usable distance and next backoff.
/// Once no time remains, how far the clock overshot is unobservable.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Budget {
    end: Timestamp,
    remaining: u64,
    backoff_us: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Budget {
    pub(super) closed spec fn deadline(self) -> i64 { self.end.0 }
    pub(super) closed spec fn available(self) -> u64 { self.remaining }
    pub(super) closed spec fn next(self) -> u64 { self.backoff_us }
    pub(super) open spec fn spent(self, elapsed_ns: u128, floor_ns: u128) -> int {
        let observed = if elapsed_ns < floor_ns { floor_ns } else { elapsed_ns };
        let rounded = (observed + 999) / 1000;
        if rounded < self.next() { self.next() as int } else { rounded }
    }
}
}

/// Zero disables the statement timeout. A nonzero fractional
/// microsecond still bounds the call, rounded toward the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.deadline() == if timeout_ns == 0 || horizon.0 <= now.0 + timeout_ns / 1000 {
        horizon.0 as int
    } else { now.0 + timeout_ns / 1000 },
    out.available() == if now.0 < out.deadline() { out.deadline() - now.0 } else { 0 },
    out.next() == 10000,
))]
pub(super) fn start(now: Timestamp, horizon: Timestamp, timeout_ns: u128) -> Budget {
    let remaining = now.micros_until(horizon);
    let micros = timeout_ns / 1000;
    if timeout_ns != 0 && micros < remaining as u128 {
        let end = Timestamp((now.0 as i128 + micros as i128) as i64);
        Budget { end, remaining: micros as u64, backoff_us: INITIAL_US }
    } else {
        Budget { end: horizon, remaining, backoff_us: INITIAL_US }
    }
}

impl Budget {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.deadline()))]
    pub(super) fn end(self) -> Timestamp { self.end }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.next()))]
    pub(super) fn backoff(self) -> u64 { self.backoff_us }

    /// Keep the chosen duration intact, including a fractional hint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match floor {
            Some((ns, value)) if ns > self.next() * 1000 => (ns, value),
            _ => ((self.next() * 1000) as u128, backoff),
        },
    ))]
    pub(super) fn delay<T>(self, backoff: T, floor: Option<(u128, T)>) -> (u128, T) {
        let normal = self.backoff_us as u128 * 1000;
        match floor {
            Some((ns, value)) if ns > normal => (ns, value),
            _ => (normal, backoff),
        }
    }

    /// Test the exact delay we will sleep, including any fractional retry hint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).deadline() == old(self).deadline(),
        final(self).next() == old(self).next(),
        final(self).available() == if wall.0 >= old(self).deadline() { 0 }
            else if old(self).deadline() - wall.0 < old(self).available() {
                old(self).deadline() - wall.0
            } else { old(self).available() as int },
        match hint {
            Some((ns, value)) if ns > old(self).next() * 1000 =>
                out.1 == value && out.0 == (ns < final(self).available() * 1000),
            _ => out.1 == backoff && out.0 == (old(self).next() < final(self).available()),
        },
    ))]
    pub(super) fn planned_delay<T>(&mut self, wall: Timestamp, backoff: T, hint: Option<(u128, T)>) -> (bool, T) {
        let (ns, wait) = self.delay(backoff, hint);
        (self.allows(wall, ns), wait)
    }

    /// Wall time can only reduce the remaining distance.
    /// Admission is the same comparison with a zero wait.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).deadline() == old(self).deadline(),
        final(self).next() == old(self).next(),
        final(self).available() == if wall.0 >= old(self).deadline() { 0 }
            else if old(self).deadline() - wall.0 < old(self).available() {
                old(self).deadline() - wall.0
            } else { old(self).available() as int },
        out == (wait_ns < final(self).available() * 1000),
    ))]
    pub(super) fn allows(&mut self, wall: Timestamp, wait_ns: u128) -> bool {
        let distance = wall.micros_until(self.end);
        if distance < self.remaining { self.remaining = distance; }
        wait_ns < self.remaining as u128 * 1000
    }

    /// Charge disjoint monotonic intervals outwards. A fractional
    /// microsecond cannot buy another send at an exclusive deadline.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).deadline() == old(self).deadline(),
        final(self).next() == old(self).next(),
        final(self).available() == if (elapsed_ns + 999) / 1000 < old(self).available() {
            old(self).available() - (elapsed_ns + 999) / 1000
        } else { 0 },
    ))]
    pub(super) fn charge(&mut self, elapsed_ns: u128) {
        let spent = if elapsed_ns == 0 { 0 } else { (elapsed_ns - 1) / 1000 + 1 };
        self.remaining = if spent < self.remaining as u128 { self.remaining - spent as u64 } else { 0 };
    }

    /// A repeated tick still spends the requested wait. An oversleep
    /// spends the measured interval once. Only completion doubles backoff.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).deadline() == old(self).deadline(),
        final(self).next() == if old(self).next() * 2 < 500000 { old(self).next() * 2 } else { 500000 },
        final(self).available() == if old(self).spent(elapsed_ns, floor_ns) < old(self).available() {
            old(self).available() - old(self).spent(elapsed_ns, floor_ns)
        } else { 0 },
    ))]
    pub(super) fn complete(&mut self, elapsed_ns: u128, floor_ns: u128) {
        let observed = if elapsed_ns < floor_ns { floor_ns } else { elapsed_ns };
        let (spent, ()) = self.delay((), Some((observed, ())));
        self.charge(spent);
        self.backoff_us = if self.backoff_us < CAP_US / 2 { self.backoff_us * 2 } else { CAP_US };
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum SendGate {
    Cancelled,
    Lapsed,
    Send,
}

impl Budget {
    /// Cancellation takes precedence and leaves the wall-time sample uncharged.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Cancelled <==> cancelled,
        out is Send <==> !cancelled && old(self).available() > 0 && wall.0 < old(self).deadline(),
        out is Lapsed <==> !cancelled && (old(self).available() == 0 || wall.0 >= old(self).deadline()),
        cancelled ==> *final(self) == *old(self),
        final(self).deadline() == old(self).deadline(),
        final(self).next() == old(self).next(),
        !cancelled ==> final(self).available() == if wall.0 >= old(self).deadline() { 0 }
            else if old(self).deadline() - wall.0 < old(self).available() {
                old(self).deadline() - wall.0
            } else { old(self).available() as int },
    ))]
    pub(super) fn send_gate(&mut self, wall: Timestamp, cancelled: bool) -> SendGate {
        if cancelled { SendGate::Cancelled }
        else if self.allows(wall, 0) { SendGate::Send }
        else { SendGate::Lapsed }
    }
}
