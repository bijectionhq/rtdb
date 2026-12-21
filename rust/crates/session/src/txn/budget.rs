#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One call's exclusive deadline and the distance still usable before it.
/// Once no time remains, how far the clock overshot is unobservable.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) struct Budget {
    end: Timestamp,
    remaining: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Budget {
    pub(super) closed spec fn deadline(self) -> i64 { self.end.0 }
    pub(super) closed spec fn available(self) -> u64 { self.remaining }
}
}

/// Zero disables the statement timeout. A nonzero fractional
/// microsecond still bounds the call, rounded toward the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.deadline() == if timeout_ns == 0 || horizon.0 <= now.0 + timeout_ns / 1000 {
        horizon.0 as int
    } else { now.0 + timeout_ns / 1000 },
    out.available() == if now.0 < out.deadline() { out.deadline() - now.0 } else { 0 },
))]
pub(super) fn start(now: Timestamp, horizon: Timestamp, timeout_ns: u128) -> Budget {
    let remaining = now.micros_until(horizon);
    let micros = timeout_ns / 1000;
    if timeout_ns != 0 && micros < remaining as u128 {
        let end = Timestamp((now.0 as i128 + micros as i128) as i64);
        Budget { end, remaining: micros as u64 }
    } else {
        Budget { end: horizon, remaining }
    }
}

impl Budget {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.deadline()))]
    pub(super) fn end(self) -> Timestamp { self.end }

    /// Wall time can only reduce the remaining distance.
    /// Admission is the same comparison with a zero wait.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).deadline() == old(self).deadline(),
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
        final(self).available() == if (elapsed_ns + 999) / 1000 < old(self).available() {
            old(self).available() - (elapsed_ns + 999) / 1000
        } else { 0 },
    ))]
    pub(super) fn charge(&mut self, elapsed_ns: u128) {
        let spent = if elapsed_ns == 0 { 0 } else { (elapsed_ns - 1) / 1000 + 1 };
        self.remaining = if spent < self.remaining as u128 { self.remaining - spent as u64 } else { 0 };
    }
}
