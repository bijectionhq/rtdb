#![allow(unexpected_cfgs)]

//! The X-7 clock envelope every handle of one pool's log shares: the per-answer policy floor the cell requires, widened
//! only, and the bounds observed from authenticated keeper rounds, joined only. Checked by Verus (dependency area
//! `packet_cover`).

#[cfg(not(verus_keep_ghost))]
use logkeeper_contract::ClockBounds;
#[cfg(verus_keep_ghost)]
use crate::clock_bounds::ClockBounds;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The least bounds as wide as both, component by component.
pub open spec fn joined(a: ClockBounds, b: ClockBounds) -> ClockBounds {
    ClockBounds {
        max_behind_us: if a.max_behind_us >= b.max_behind_us { a.max_behind_us } else { b.max_behind_us },
        max_ahead_us: if a.max_ahead_us >= b.max_ahead_us { a.max_ahead_us } else { b.max_ahead_us },
        max_rate_ppm: if a.max_rate_ppm >= b.max_rate_ppm { a.max_rate_ppm } else { b.max_rate_ppm },
    }
}

/// `wide` is at least as wide as `narrow` in every component.
pub open spec fn covers(wide: ClockBounds, narrow: ClockBounds) -> bool {
    wide.max_behind_us >= narrow.max_behind_us && wide.max_ahead_us >= narrow.max_ahead_us
        && wide.max_rate_ppm >= narrow.max_rate_ppm
}

/// `joined` is the least upper bound, and joins valid bounds into valid bounds.
pub proof fn joined_least(a: ClockBounds, b: ClockBounds, c: ClockBounds)
    ensures
        covers(joined(a, b), a), covers(joined(a, b), b),
        covers(c, a) && covers(c, b) ==> covers(c, joined(a, b)),
        a.valid() && b.valid() ==> joined(a, b).valid(),
{
}

impl ClockEnvelope {
    /// The envelope lease waits, rate inflation and restorable-floor margins use: the floor joined with what was observed.
    pub(crate) open spec fn fleet(self) -> ClockBounds {
        match self.observed { Some(observed) => joined(self.floor, observed), None => self.floor }
    }
}
}

/// [`joined`]: the least bounds as wide as both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(a, b)))]
pub fn join(a: ClockBounds, b: ClockBounds) -> ClockBounds {
    ClockBounds {
        max_behind_us: if a.max_behind_us >= b.max_behind_us { a.max_behind_us } else { b.max_behind_us },
        max_ahead_us: if a.max_ahead_us >= b.max_ahead_us { a.max_ahead_us } else { b.max_ahead_us },
        max_rate_ppm: if a.max_rate_ppm >= b.max_rate_ppm { a.max_rate_ppm } else { b.max_rate_ppm },
    }
}

/// The policy floor and the observed bounds of one pool's log. A single keeper's wider signed bounds widen the fleet
/// envelope and never the policy floor; invalid bounds change nothing.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct ClockEnvelope {
    pub(crate) floor: ClockBounds,
    pub(crate) observed: Option<ClockBounds>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClockEnvelope {
    /// The envelope of a pool configured with `configured`: the floor is the configuration, nothing observed yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.floor == configured, out.observed is None))]
    pub(crate) fn new(configured: ClockBounds) -> Self {
        Self { floor: configured, observed: None }
    }

    /// Widens the policy floor to cover `required` when it is valid; returns the floor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).floor == (if required.valid() { joined(old(self).floor, required) } else { old(self).floor }),
        final(self).observed == old(self).observed,
        out == final(self).floor,
    ))]
    pub(crate) fn widen(&mut self, required: ClockBounds) -> ClockBounds {
        if required.is_valid() {
            self.floor = join(self.floor, required);
        }
        self.floor
    }

    /// Records authenticated keeper-signed bounds when they are valid, joining them into what was observed, and leaves the
    /// floor; returns the fleet envelope.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).floor == old(self).floor,
        final(self).observed == (if observed.valid() {
            Some(match old(self).observed { Some(current) => joined(current, observed), None => observed })
        } else {
            old(self).observed
        }),
        out == final(self).fleet(),
    ))]
    pub(crate) fn observe(&mut self, observed: ClockBounds) -> ClockBounds {
        if observed.is_valid() {
            self.observed = Some(match self.observed {
                Some(current) => join(current, observed),
                None => observed,
            });
        }
        self.fleet_bounds()
    }

    /// The fleet envelope: the floor joined with what was observed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.fleet()))]
    pub(crate) fn fleet_bounds(&self) -> ClockBounds {
        match self.observed {
            Some(observed) => join(self.floor, observed),
            None => self.floor,
        }
    }

    /// The fleet envelope once an authenticated keeper reading was observed, `None` before.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (match self.observed { Some(observed) => Some(joined(self.floor, observed)), None => None }),
    ))]
    pub(crate) fn authenticated(&self) -> Option<ClockBounds> {
        match self.observed {
            Some(observed) => Some(join(self.floor, observed)),
            None => None,
        }
    }
}
