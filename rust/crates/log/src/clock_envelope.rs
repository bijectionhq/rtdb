#![allow(unexpected_cfgs)]

//! The X-7 clock envelope every handle of one pool's log shares: the per-answer policy floor the cell requires, widened
//! only, and the bounds observed from authenticated keeper rounds, joined only. Checked by Verus (dependency area
//! `packet_cover`).

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use logkeeper_contract::ClockBounds;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::clock_bounds::ClockBounds;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::algebra::join;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

/// Bounds under [`covers`] and [`joined`].
pub open spec fn widths() -> join::Join<ClockBounds> {
    join::Join {
        covers: |wide: ClockBounds, narrow: ClockBounds| covers(wide, narrow),
        join: |a: ClockBounds, b: ClockBounds| joined(a, b),
    }
}

/// `joined` is the least upper bound.
pub proof fn widths_are_lawful()
    ensures join::lawful(widths()),
{
    reveal(join::lawful);
}

pub proof fn joined_stays_valid(a: ClockBounds, b: ClockBounds)
    requires a.valid(), b.valid(),
    ensures joined(a, b).valid(),
{
}

/// Two handles that observed the same bounds hold one envelope, whatever order the keepers answered in.
pub proof fn an_envelope_forgets_the_order(start: ClockBounds, first: Seq<ClockBounds>, second: Seq<ClockBounds>)
    requires
        forall|i: int| 0 <= i < first.len() ==> second.contains(#[trigger] first[i]),
        forall|i: int| 0 <= i < second.len() ==> first.contains(#[trigger] second[i]),
    ensures join::raised_by(widths(), start, first) == join::raised_by(widths(), start, second),
{
    widths_are_lawful();
    join::order_is_irrelevant(widths(), start, first, second);
    let (a, b) = (join::raised_by(widths(), start, first), join::raised_by(widths(), start, second));
    assert(join::covers(widths(), a, b) && join::covers(widths(), b, a));
    assert(covers(a, b) && covers(b, a));
}

impl ClockEnvelope {
    /// The envelope lease waits, rate inflation and restorable-floor margins use: the floor joined with what was observed.
    pub(crate) open spec fn fleet(self) -> ClockBounds {
        match self.observed { Some(observed) => joined(self.floor, observed), None => self.floor }
    }
}
}

/// [`joined`]: the least bounds as wide as both.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == joined(a, b)))]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) struct ClockEnvelope {
    pub(crate) floor: ClockBounds,
    pub(crate) observed: Option<ClockBounds>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ClockEnvelope {
    /// The envelope of a pool configured with `configured`: the floor is the configuration, nothing observed yet.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.floor == configured, out.observed is None))]
    pub(crate) fn new(configured: ClockBounds) -> Self {
        Self { floor: configured, observed: None }
    }

    /// Widens the policy floor to cover `required` when it is valid; returns the floor.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.fleet()))]
    pub(crate) fn fleet_bounds(&self) -> ClockBounds {
        match self.observed {
            Some(observed) => join(self.floor, observed),
            None => self.floor,
        }
    }

    /// The fleet envelope once an authenticated keeper reading was observed, `None` before.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == (match self.observed { Some(observed) => Some(joined(self.floor, observed)), None => None }),
    ))]
    pub(crate) fn authenticated(&self) -> Option<ClockBounds> {
        match self.observed {
            Some(observed) => Some(join(self.floor, observed)),
            None => None,
        }
    }
}
