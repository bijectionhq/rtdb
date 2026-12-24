//! The bytes one account holds against its limit.
//!
//! A charge is judged before it is held, so a caller that must also ask a parent account changes nothing on a refusal.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a charge fits.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Charge {
    Fits,
    /// The charge passes the ceiling of a speculative step.
    OverCeiling,
    /// The charge passes the limit of the account, or no count can hold it.
    Exhausted,
}

/// A limit, the bytes held under it and the most held so far.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Meter {
    limit: u64,
    held: u64,
    peak: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The verdict on `bytes` more beside `held`. The ceiling is told before the limit.
pub open spec fn verdict(held: u64, bytes: u64, ceiling: Option<u64>, limit: u64) -> Charge {
    if held + bytes > u64::MAX {
        Charge::Exhausted
    } else if (ceiling matches Some(cap) && held + bytes > cap) {
        Charge::OverCeiling
    } else if held + bytes > limit {
        Charge::Exhausted
    } else {
        Charge::Fits
    }
}

pub open spec fn least(a: u64, b: u64) -> u64 { if a < b { a } else { b } }

/// What `whole` has beyond `part`.
pub open spec fn beyond(whole: u64, part: u64) -> u64 { if part < whole { (whole - part) as u64 } else { 0 } }

impl Meter {
    pub closed spec fn most(self) -> u64 { self.limit }
    pub closed spec fn bytes(self) -> u64 { self.held }
    pub closed spec fn highest(self) -> u64 { self.peak }
}

/// The room that a meter reports is exactly what one more charge may take.
pub proof fn the_room_is_what_still_fits(held: u64, bytes: u64, limit: u64)
    requires held <= limit,
    ensures (verdict(held, bytes, None, limit) == Charge::Fits) == (bytes <= beyond(limit, held)),
{
}

}

/// Judges `bytes` more beside `held`, under a ceiling and a limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(held, bytes, ceiling, limit)))]
pub fn judge(held: u64, bytes: u64, ceiling: Option<u64>, limit: u64) -> Charge {
    let next = match held.checked_add(bytes) {
        Some(next) => next,
        None => return Charge::Exhausted,
    };
    let over = match ceiling {
        Some(cap) => next > cap,
        None => false,
    };
    if over { Charge::OverCeiling } else if next > limit { Charge::Exhausted } else { Charge::Fits }
}

/// Admits a charge that fits, and refuses another with the cause that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(over_ceiling, ()), call_requires(exhausted, ()),
    ensures match charge {
        Charge::Fits => out is Ok,
        Charge::OverCeiling => out matches Err(refusal) && call_ensures(over_ceiling, (), refusal),
        Charge::Exhausted => out matches Err(refusal) && call_ensures(exhausted, (), refusal),
    },
))]
pub fn settled<E>(charge: Charge, over_ceiling: impl FnOnce() -> E, exhausted: impl FnOnce() -> E) -> Result<(), E> {
    match charge {
        Charge::Fits => Ok(()),
        Charge::OverCeiling => Err(over_ceiling()),
        Charge::Exhausted => Err(exhausted()),
    }
}

/// The part of `asked` that `held` has. A release never returns more than is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least(asked, held)))]
pub fn part(asked: u64, held: u64) -> u64 { if asked < held { asked } else { held } }

/// The room left where a ceiling caps the bytes `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match ceiling { Some(cap) => least(room, beyond(cap, held)), None => room },
))]
pub fn capped(room: u64, ceiling: Option<u64>, held: u64) -> u64 {
    match ceiling {
        Some(cap) => part(room, cap.saturating_sub(held)),
        None => room,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Meter {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.most() == limit, out.bytes() == 0, out.highest() == 0))]
    pub fn new(limit: u64) -> Self { Self { limit, held: 0, peak: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.most()))]
    pub fn limit(&self) -> u64 { self.limit }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.bytes()))]
    pub fn held(&self) -> u64 { self.held }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.highest()))]
    pub fn peak(&self) -> u64 { self.peak }

    /// The bytes that still fit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == beyond(self.most(), self.bytes())))]
    pub fn room(&self) -> u64 { self.limit.saturating_sub(self.held) }

    /// The bytes held past the limit, once the limit has fallen.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == beyond(self.bytes(), self.most())))]
    pub fn excess(&self) -> u64 { self.held.saturating_sub(self.limit) }

    /// Moves the limit. The bytes held stay held.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).most() == limit,
        final(self).bytes() == old(self).bytes(),
        final(self).highest() == old(self).highest(),
    ))]
    pub fn set_limit(&mut self, limit: u64) { self.limit = limit; }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(self.bytes(), bytes, ceiling, self.most())))]
    pub fn judge(&self, bytes: u64, ceiling: Option<u64>) -> Charge { judge(self.held, bytes, ceiling, self.limit) }

    /// Holds `bytes` more, which [`Meter::judge`] found to fit.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).bytes() + bytes <= old(self).most(),
        ensures
            final(self).bytes() == old(self).bytes() + bytes,
            final(self).most() == old(self).most(),
            final(self).highest() >= final(self).bytes(),
            final(self).highest() == old(self).highest() || final(self).highest() == final(self).bytes(),
            final(self).highest() >= old(self).highest(),
    ))]
    pub fn hold(&mut self, bytes: u64) {
        self.held += bytes;
        if self.peak < self.held { self.peak = self.held; }
    }

    /// Returns `bytes`, or all that is held where that is less, and says how many it returned.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == least(bytes, old(self).bytes()),
            final(self).bytes() + out == old(self).bytes(),
            final(self).most() == old(self).most(),
            final(self).highest() == old(self).highest(),
    ))]
    pub fn release(&mut self, bytes: u64) -> u64 {
        let released = part(bytes, self.held);
        self.held -= released;
        released
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_charge_is_told_its_ceiling_before_its_limit_and_overflow_before_both() {
        assert_eq!(judge(4, 4, None, 8), Charge::Fits);
        assert_eq!(judge(4, 5, None, 8), Charge::Exhausted);
        assert_eq!(judge(4, 5, Some(8), 8), Charge::OverCeiling);
        assert_eq!(judge(u64::MAX, 1, Some(0), u64::MAX), Charge::Exhausted);
    }
}
