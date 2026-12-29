#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as logkeeper_law;
extern crate self as rtdb_domain;

/// Logkeeper's votes and RTDB's clock policy, each with the contract that its own crate proves of it.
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
        pub open spec fn stands(self) -> bool {
            self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_CLOCK_BOUND_US
                && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
        }

        pub open spec fn joined(self, next: Self) -> Self {
            Self {
                max_behind_us: if self.max_behind_us >= next.max_behind_us { self.max_behind_us } else { next.max_behind_us },
                max_ahead_us: if self.max_ahead_us >= next.max_ahead_us { self.max_ahead_us } else { next.max_ahead_us },
                max_rate_ppm: if self.max_rate_ppm >= next.max_rate_ppm { self.max_rate_ppm } else { next.max_rate_ppm },
            }
        }

        pub fn is_valid(self) -> (out: bool)
            ensures out == self.stands(),
        {
            self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_CLOCK_BOUND_US
                && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
        }

        pub fn union(self, other: Self) -> (out: Option<Self>)
            ensures
                (out is Some) == (self.stands() && other.stands()),
                out matches Some(both) ==> both.stands() && both == self.joined(other),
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
        pub closed spec fn floor(self) -> i64 { self.at_us }
        pub closed spec fn policy(self) -> ClockBounds { self.bounds }

        pub fn from_widened(at_us: i64, bounds: ClockBounds) -> (out: Option<Self>)
            ensures
                (out is Some) == bounds.stands(),
                out matches Some(lower) ==> lower.floor() == at_us && lower.policy() == bounds,
        {
            if bounds.is_valid() { Some(Self { at_us, bounds }) } else { None }
        }

        pub fn as_micros(self) -> (out: i64)
            ensures out == self.floor(),
        { self.at_us }

        pub fn clock_bounds(self) -> (out: ClockBounds)
            ensures out == self.policy(),
        { self.bounds }
    }

    /// The bounds as Logkeeper's own type.
    #[derive(Clone, Copy)]
    pub struct KeeperBounds { pub max_behind_us: u64, pub max_ahead_us: u64, pub max_rate_ppm: u32 }

    pub struct SignedPosition {
        pub state: PositionState,
        pub accepted: Lsn,
        pub chain: [u8; 32],
        pub clock_bounds: KeeperBounds,
        pub nonce: [u8; 32],
    }

    pub struct Stamps { pub segment: SegmentId, pub nonce: Option<[u8; 32]>, pub stamps: Vec<SignedPosition> }

    pub struct IdleRound { pub through: Lsn, pub stamps: Stamps }
    }
}
pub use votes::{KeeperBounds as ClockBounds, Lsn, PositionState, SegmentId, SignedPosition, ZERO_NONCE};
pub mod lapse { pub use crate::votes::{ClockBounds, SafeLowerBound}; }
mod idle { pub use crate::votes::IdleRound; }

#[path = "../../../rust/crates/frame-evidence/src/frame_header/idle_bound.rs"]
mod idle_bound;

mod laws;

fn main() {}
