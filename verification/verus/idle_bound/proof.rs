#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;

/// Logkeeper's votes and bounds, each with the contract that Logkeeper proves of it.
mod votes {
    use vstd::prelude::*;

    verus! {
    pub const MAX_CLOCK_BOUND_US: u64 = 600_000_000;
    pub const MAX_CLOCK_RATE_PPM: u32 = 5_000;
    pub const ZERO_NONCE: [u8; 32] = [
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];

    #[derive(Clone, Copy)]
    pub struct Lsn(pub u64);

    #[derive(Clone, Copy)]
    pub struct SegmentId(pub u128);

    pub enum PositionState { Open, Fenced }

    #[derive(Clone, Copy)]
    pub struct ClockBounds { pub max_behind_us: u64, pub max_ahead_us: u64, pub max_rate_ppm: u32 }

    impl ClockBounds {
        pub open spec fn valid(self) -> bool {
            self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_CLOCK_BOUND_US
                && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
        }

        pub open spec fn merged(self, next: Self) -> Self {
            Self {
                max_behind_us: if self.max_behind_us >= next.max_behind_us { self.max_behind_us } else { next.max_behind_us },
                max_ahead_us: if self.max_ahead_us >= next.max_ahead_us { self.max_ahead_us } else { next.max_ahead_us },
                max_rate_ppm: if self.max_rate_ppm >= next.max_rate_ppm { self.max_rate_ppm } else { next.max_rate_ppm },
            }
        }

        pub fn is_valid(self) -> (out: bool)
            ensures out == self.valid(),
        {
            self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_CLOCK_BOUND_US
                && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
        }

        pub fn union(self, other: Self) -> (out: Option<Self>)
            ensures
                (out is Some) == (self.valid() && other.valid()),
                out matches Some(both) ==> both.valid() && both == self.merged(other),
        {
            if !self.is_valid() || !other.is_valid() { return None; }
            Some(Self {
                max_behind_us: if self.max_behind_us >= other.max_behind_us { self.max_behind_us } else { other.max_behind_us },
                max_ahead_us: if self.max_ahead_us >= other.max_ahead_us { self.max_ahead_us } else { other.max_ahead_us },
                max_rate_ppm: if self.max_rate_ppm >= other.max_rate_ppm { self.max_rate_ppm } else { other.max_rate_ppm },
            })
        }
    }

    #[derive(Clone, Copy)]
    pub struct SafeLowerBound { at_us: i64, bounds: ClockBounds }

    impl SafeLowerBound {
        pub closed spec fn at(self) -> i64 { self.at_us }
        pub closed spec fn under(self) -> ClockBounds { self.bounds }

        pub fn from_widened(at_us: i64, bounds: ClockBounds) -> (out: Option<Self>)
            ensures
                (out is Some) == bounds.valid(),
                out matches Some(lower) ==> lower.at() == at_us && lower.under() == bounds,
        {
            if bounds.is_valid() { Some(Self { at_us, bounds }) } else { None }
        }

        pub fn as_micros(self) -> (out: i64)
            ensures out == self.at(),
        { self.at_us }

        pub fn clock_bounds(self) -> (out: ClockBounds)
            ensures out == self.under(),
        { self.bounds }
    }

    pub struct SignedPosition {
        pub state: PositionState,
        pub accepted: Lsn,
        pub chain: [u8; 32],
        pub clock_bounds: ClockBounds,
        pub nonce: [u8; 32],
    }

    pub struct Stamps { pub segment: SegmentId, pub nonce: Option<[u8; 32]>, pub stamps: Vec<SignedPosition> }

    pub struct IdleRound { pub through: Lsn, pub stamps: Stamps }
    }
}
pub use votes::{ClockBounds, Lsn, PositionState, SafeLowerBound, SegmentId, SignedPosition, ZERO_NONCE};
mod idle { pub use crate::votes::IdleRound; }

#[path = "../../../rust/crates/frame-evidence/src/frame_header/idle_bound.rs"]
mod idle_bound;

mod laws;

fn main() {}
