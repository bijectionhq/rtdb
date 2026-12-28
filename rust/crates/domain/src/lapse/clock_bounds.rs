//! The policy that a signed reading is widened under, and the widened floors that a log keeps.
//!
//! A reading becomes evidence once, by [`RawSignedLower::widen_once`]. Every later step keeps the greatest floor that was
//! proven and the loosest policy that proved one, and widens nothing again.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

use super::witnessed::WitnessedLower;

pub const MAX_CLOCK_RATE_PPM: u32 = 5_000;

/// RTDB policy on raw signed readings. A public trusted-time observation is already widened.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ClockBounds {
    pub max_behind_us: u64,
    pub max_ahead_us: u64,
    pub max_rate_ppm: u32,
}

impl ClockBounds {
    pub const fn new(max_behind_us: u64, max_ahead_us: u64, max_rate_ppm: u32) -> Option<Self> {
        let bounds = Self { max_behind_us, max_ahead_us, max_rate_ppm };
        if bounds.is_valid() { Some(bounds) } else { None }
    }

    pub const fn is_valid(self) -> bool {
        self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= 600_000_000 && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
    }

    pub const fn covers(self, other: Self) -> bool {
        self.max_ahead_us >= other.max_ahead_us && self.max_behind_us >= other.max_behind_us && self.max_rate_ppm >= other.max_rate_ppm
    }

    pub const fn join(self, other: Self) -> Self {
        Self {
            max_behind_us: if self.max_behind_us > other.max_behind_us { self.max_behind_us } else { other.max_behind_us },
            max_ahead_us: if self.max_ahead_us > other.max_ahead_us { self.max_ahead_us } else { other.max_ahead_us },
            max_rate_ppm: if self.max_rate_ppm > other.max_rate_ppm { self.max_rate_ppm } else { other.max_rate_ppm },
        }
    }

    pub const fn union(self, other: Self) -> Option<Self> {
        if self.is_valid() && other.is_valid() { Some(self.join(other)) } else { None }
    }

    pub fn to_be_bytes(self) -> [u8; 20] {
        let mut bytes = [0; 20];
        bytes[..8].copy_from_slice(&self.max_behind_us.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.max_ahead_us.to_be_bytes());
        bytes[16..].copy_from_slice(&self.max_rate_ppm.to_be_bytes());
        bytes
    }

    pub fn from_be_bytes(bytes: [u8; 20]) -> Option<Self> {
        Self::new(
            u64::from_be_bytes(bytes[..8].try_into().ok()?),
            u64::from_be_bytes(bytes[8..16].try_into().ok()?),
            u32::from_be_bytes(bytes[16..].try_into().ok()?),
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SafeLowerBound {
    at_us: i64,
    bounds: ClockBounds,
}

impl SafeLowerBound {
    pub const fn from_widened(at_us: i64, bounds: ClockBounds) -> Option<Self> {
        if bounds.is_valid() { Some(Self { at_us, bounds }) } else { None }
    }

    pub const fn as_micros(self) -> i64 { self.at_us }
    pub const fn clock_bounds(self) -> ClockBounds { self.bounds }

    pub fn max_floor(self, other: Self) -> Self {
        Self { at_us: self.at_us.max(other.at_us), bounds: self.bounds.join(other.bounds) }
    }
}

/// A persisted observation cannot acquire a later floor through a policy change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableTimeFact {
    lower: SafeLowerBound,
    upper: Option<i64>,
}

impl DurableTimeFact {
    pub fn from_persisted(lo: i64, upper: Option<i64>, bounds: ClockBounds) -> Option<Self> {
        if upper.is_some_and(|hi| hi < lo) { return None; }
        Some(Self { lower: SafeLowerBound::from_widened(lo, bounds)?, upper })
    }

    pub const fn safe_lower_us(self) -> i64 { self.lower.as_micros() }
    pub const fn safe_upper_us(self) -> Option<i64> { self.upper }
    pub const fn widened_under(self) -> ClockBounds { self.lower.clock_bounds() }

    pub fn max_floor(self, next: Self) -> Self {
        let lower = self.lower.max_floor(next.lower);
        let upper = next.upper.or(self.upper).map(|hi| hi.max(lower.as_micros()));
        Self { lower, upper }
    }
}

/// Tier 1 (RTDB adapter): a raw, unmargined keeper lower-bound timestamp.
///
/// Cannot be passed to [`lapsed`] without widening ONCE via
/// [`Self::widen_once`] into a [`WitnessedLower`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RawSignedLower(Timestamp);

impl RawSignedLower {
    pub const fn from_raw(raw: Timestamp) -> Self {
        Self(raw)
    }

    /// Single one-way widening under validated X-7 [`ClockBounds`]: subtracts
    /// `bounds.max_ahead_us` once.
    pub const fn widen_once(self, bounds: ClockBounds) -> Option<WitnessedLower> {
        if !bounds.is_valid() { return None; }
        match self.0.0.checked_sub_unsigned(bounds.max_ahead_us) {
            Some(lo) => Some(WitnessedLower(Timestamp(lo))),
            None => None,
        }
    }
}

impl WitnessedLower {
    pub const fn from_safe_lower(bound: SafeLowerBound) -> Self {
        Self(Timestamp(bound.as_micros()))
    }

    pub const fn from_durable_fact(fact: DurableTimeFact) -> Self {
        Self(Timestamp(fact.safe_lower_us()))
    }
}
