//! The policy that a signed reading is widened under, and the widened floors that a log keeps.
//!
//! A reading becomes evidence once, by [`RawSignedLower::widen_once`]. Every later step keeps the greatest floor that was
//! proven and the loosest policy that proved one, and widens nothing again.
//!
//! `verification/verus/clock_policy` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::big_endian::{encode, encode32, split, word32};
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::witnessed::WitnessedLower;

/// The largest rate error of a clock that a policy may state, in parts per million.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_CLOCK_RATE_PPM: u32 = 5_000;

/// The furthest that a policy may let a clock run ahead, in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec)]
const MAX_POLICY_AHEAD_US: u64 = 600_000_000;

/// RTDB policy on raw signed readings. A public trusted-time observation is already widened.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ClockBounds {
    pub max_behind_us: u64,
    pub max_ahead_us: u64,
    pub max_rate_ppm: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn later(a: i64, b: i64) -> i64 {
    if a >= b { a } else { b }
}

impl ClockBounds {
    /// The fields are public, so a policy written out by hand may not stand.
    pub open spec fn stands(self) -> bool {
        self.max_behind_us <= self.max_ahead_us <= 600_000_000 && self.max_rate_ppm <= 5_000
    }

    /// Every clock that `other` admits is admitted here.
    pub open spec fn admits(self, other: Self) -> bool {
        self.max_behind_us >= other.max_behind_us && self.max_ahead_us >= other.max_ahead_us
            && self.max_rate_ppm >= other.max_rate_ppm
    }

    pub open spec fn joined(self, other: Self) -> Self {
        ClockBounds {
            max_behind_us: if self.max_behind_us >= other.max_behind_us { self.max_behind_us } else { other.max_behind_us },
            max_ahead_us: if self.max_ahead_us >= other.max_ahead_us { self.max_ahead_us } else { other.max_ahead_us },
            max_rate_ppm: if self.max_rate_ppm >= other.max_rate_ppm { self.max_rate_ppm } else { other.max_rate_ppm },
        }
    }

    /// The two margins and then the rate, each with its most significant byte first.
    pub open spec fn wire(self) -> Seq<u8> {
        big_endian::bytes(self.max_behind_us)
            + (big_endian::bytes(self.max_ahead_us) + big_endian::bytes32(self.max_rate_ppm))
    }
}

/// Twenty bytes spell one policy.
pub proof fn a_wire_spells_one_policy(a: ClockBounds, b: ClockBounds)
    requires a.wire() == b.wire(),
    ensures a == b,
{
    let rest_a = big_endian::bytes(a.max_ahead_us) + big_endian::bytes32(a.max_rate_ppm);
    let rest_b = big_endian::bytes(b.max_ahead_us) + big_endian::bytes32(b.max_rate_ppm);
    big_endian::ends(a.max_behind_us, b.max_behind_us, rest_a, rest_b);
    big_endian::ends(a.max_ahead_us, b.max_ahead_us, big_endian::bytes32(a.max_rate_ppm), big_endian::bytes32(b.max_rate_ppm));
    big_endian::value_bytes32(a.max_rate_ppm);
    big_endian::value_bytes32(b.max_rate_ppm);
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClockBounds {
    /// The policy of a clock that is never wrong.
    #[cfg_attr(verus_keep_ghost, verus_spec)]
    pub const EXACT: Self = Self { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 0 };

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (max_behind_us <= max_ahead_us <= 600_000_000 && max_rate_ppm <= 5_000),
            out matches Some(bounds) ==> bounds == (ClockBounds { max_behind_us, max_ahead_us, max_rate_ppm }),
    ))]
    pub const fn new(max_behind_us: u64, max_ahead_us: u64, max_rate_ppm: u32) -> Option<Self> {
        let bounds = Self { max_behind_us, max_ahead_us, max_rate_ppm };
        if bounds.is_valid() { Some(bounds) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.stands()))]
    pub const fn is_valid(self) -> bool {
        self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_POLICY_AHEAD_US && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admits(other)))]
    pub const fn covers(self, other: Self) -> bool {
        self.max_ahead_us >= other.max_ahead_us && self.max_behind_us >= other.max_behind_us && self.max_rate_ppm >= other.max_rate_ppm
    }

    /// The tightest policy that admits every clock of both.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == self.joined(other),
            out.admits(self) && out.admits(other),
            forall|wider: ClockBounds| wider.admits(self) && wider.admits(other) ==> #[trigger] wider.admits(out),
            self.stands() && other.stands() ==> out.stands(),
    ))]
    pub const fn join(self, other: Self) -> Self {
        Self {
            max_behind_us: if self.max_behind_us > other.max_behind_us { self.max_behind_us } else { other.max_behind_us },
            max_ahead_us: if self.max_ahead_us > other.max_ahead_us { self.max_ahead_us } else { other.max_ahead_us },
            max_rate_ppm: if self.max_rate_ppm > other.max_rate_ppm { self.max_rate_ppm } else { other.max_rate_ppm },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (self.stands() && other.stands()),
            out matches Some(both) ==> both == self.joined(other) && both.stands(),
    ))]
    pub const fn union(self, other: Self) -> Option<Self> {
        if self.is_valid() && other.is_valid() { Some(self.join(other)) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= self.wire()))]
    pub fn to_be_bytes(self) -> [u8; 20] {
        let (behind, ahead, rate) = (encode(self.max_behind_us), encode(self.max_ahead_us), encode32(self.max_rate_ppm));
        [
            behind[0], behind[1], behind[2], behind[3], behind[4], behind[5], behind[6], behind[7],
            ahead[0], ahead[1], ahead[2], ahead[3], ahead[4], ahead[5], ahead[6], ahead[7],
            rate[0], rate[1], rate[2], rate[3],
        ]
    }

    /// The policy that the bytes spell. Bytes of one that does not stand spell none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(bounds) ==> bounds.stands() && bounds.wire() == bytes@,
            forall|bounds: ClockBounds| bounds.stands() && #[trigger] bounds.wire() == bytes@ ==> out == Some(bounds),
    ))]
    pub fn from_be_bytes(bytes: [u8; 20]) -> Option<Self> {
        let (max_behind_us, rest) = split(bytes.as_slice())?;
        let (max_ahead_us, _) = split(rest)?;
        let rate = [bytes[16], bytes[17], bytes[18], bytes[19]];
        let max_rate_ppm = word32(rate);
        #[cfg(verus_keep_ghost)]
        proof! {
            let read = ClockBounds { max_behind_us, max_ahead_us, max_rate_ppm };
            big_endian::bytes_value32(rate@);
            assert(rate@.take(4) =~= rate@);
            assert(rest@.skip(8) =~= rate@);
            assert(read.wire() =~= bytes@);
            assert forall|bounds: ClockBounds| #[trigger] bounds.wire() == bytes@ implies bounds == read by {
                a_wire_spells_one_policy(bounds, read);
            }
        }
        Self::new(max_behind_us, max_ahead_us, max_rate_ppm)
    }
}

/// A true-time floor, and the policy that it was widened under.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SafeLowerBound {
    at_us: i64,
    bounds: ClockBounds,
}

#[cfg(verus_keep_ghost)]
verus! {

impl SafeLowerBound {
    pub closed spec fn floor(self) -> i64 { self.at_us }

    pub closed spec fn policy(self) -> ClockBounds { self.bounds }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SafeLowerBound {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == bounds.stands(),
            out matches Some(lower) ==> lower.floor() == at_us && lower.policy() == bounds,
    ))]
    pub const fn from_widened(at_us: i64, bounds: ClockBounds) -> Option<Self> {
        if bounds.is_valid() { Some(Self { at_us, bounds }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.floor()))]
    pub const fn as_micros(self) -> i64 { self.at_us }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.policy()))]
    pub const fn clock_bounds(self) -> ClockBounds { self.bounds }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.floor() == later(self.floor(), other.floor()),
            out.policy() == self.policy().joined(other.policy()),
    ))]
    pub fn max_floor(self, other: Self) -> Self {
        let at_us = if self.at_us >= other.at_us { self.at_us } else { other.at_us };
        Self { at_us, bounds: self.bounds.join(other.bounds) }
    }
}

/// A persisted observation cannot acquire a later floor through a policy change.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DurableTimeFact {
    lower: SafeLowerBound,
    upper: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl DurableTimeFact {
    pub closed spec fn floor(self) -> i64 { self.lower.floor() }

    pub closed spec fn ceiling(self) -> Option<i64> { self.upper }

    pub closed spec fn policy(self) -> ClockBounds { self.lower.policy() }

    /// No ceiling lies below the floor.
    pub open spec fn in_order(self) -> bool {
        self.ceiling() matches Some(hi) ==> self.floor() <= hi
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DurableTimeFact {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (bounds.stands() && !(upper matches Some(hi) && hi < lo)),
            out matches Some(fact) ==> fact.floor() == lo && fact.ceiling() == upper && fact.policy() == bounds
                && fact.in_order(),
    ))]
    pub fn from_persisted(lo: i64, upper: Option<i64>, bounds: ClockBounds) -> Option<Self> {
        match upper {
            Some(hi) if hi < lo => return None,
            _ => {}
        }
        Some(Self { lower: SafeLowerBound::from_widened(lo, bounds)?, upper })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.floor()))]
    pub const fn safe_lower_us(self) -> i64 { self.lower.as_micros() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ceiling()))]
    pub const fn safe_upper_us(self) -> Option<i64> { self.upper }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.policy()))]
    pub const fn widened_under(self) -> ClockBounds { self.lower.clock_bounds() }

    /// The later floor under both policies. The ceiling is that of `next`, or else the one that stood, and is raised to the
    /// floor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.floor() == later(self.floor(), next.floor()),
            out.policy() == self.policy().joined(next.policy()),
            out.in_order(),
            out.ceiling() == match (next.ceiling(), self.ceiling()) {
                (Some(hi), _) => Some(later(hi, out.floor())),
                (None, Some(hi)) => Some(later(hi, out.floor())),
                (None, None) => None,
            },
    ))]
    pub fn max_floor(self, next: Self) -> Self {
        let lower = self.lower.max_floor(next.lower);
        let told = match next.upper {
            Some(hi) => Some(hi),
            None => self.upper,
        };
        let upper = match told {
            Some(hi) if hi >= lower.at_us => Some(hi),
            Some(_) => Some(lower.at_us),
            None => None,
        };
        Self { lower, upper }
    }
}

/// Tier 1 (RTDB adapter): a raw, unmargined keeper lower-bound timestamp.
///
/// Cannot be passed to [`super::lapsed`] without widening ONCE via
/// [`Self::widen_once`] into a [`WitnessedLower`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RawSignedLower(Timestamp);

#[cfg(verus_keep_ghost)]
verus! {

impl RawSignedLower {
    pub closed spec fn reading(self) -> i64 { self.0.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RawSignedLower {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.reading() == raw.0))]
    pub const fn from_raw(raw: Timestamp) -> Self {
        Self(raw)
    }

    /// Single one-way widening under validated X-7 [`ClockBounds`]: subtracts
    /// `bounds.max_ahead_us` once. A floor that the range does not hold is no evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (bounds.stands() && self.reading() - bounds.max_ahead_us >= i64::MIN),
            out matches Some(lower) ==> lower.at().0 == self.reading() - bounds.max_ahead_us,
    ))]
    pub const fn widen_once(self, bounds: ClockBounds) -> Option<WitnessedLower> {
        if !bounds.is_valid() { return None; }
        match self.0.0.checked_sub_unsigned(bounds.max_ahead_us) {
            Some(lo) => Some(WitnessedLower::from_persisted_widened(Timestamp(lo))),
            None => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessedLower {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at().0 == bound.floor()))]
    pub const fn from_safe_lower(bound: SafeLowerBound) -> Self {
        Self::from_persisted_widened(Timestamp(bound.as_micros()))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at().0 == fact.floor()))]
    pub const fn from_durable_fact(fact: DurableTimeFact) -> Self {
        Self::from_persisted_widened(Timestamp(fact.safe_lower_us()))
    }
}
