//! What one authenticated observation of keeper time says: a floor, a ceiling, and on which side of a deadline both lie.
//!
//! `verification/verus/clock_policy` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The skew has already been deducted from the reading.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TrustedTime {
    bound_us: i64,
    skew_us: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl TrustedTime {
    pub closed spec fn floor(self) -> i64 { self.bound_us }

    pub closed spec fn skew(self) -> u64 { self.skew_us }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TrustedTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.floor()))]
    pub fn bound_us(self) -> i64 { self.bound_us }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.skew()))]
    pub fn skew_us(self) -> u64 { self.skew_us }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.floor()))]
    pub fn timestamp(self) -> Timestamp { Timestamp(self.bound_us) }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TimeWindow {
    lower: TrustedTime,
    upper: Timestamp,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeadlineVerdict {
    Past,
    NotYet,
    Undetermined,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DeadlineVerdict {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if lower matches Some(lo) && lo >= deadline { Self::Past }
            else if upper matches Some(hi) && hi < deadline { Self::NotYet }
            else { Self::Undetermined }
    ))]
    pub fn at(lower: Option<i64>, upper: Option<i64>, deadline: i64) -> Self {
        match lower {
            Some(lo) if lo >= deadline => Self::Past,
            _ => match upper {
                Some(hi) if hi < deadline => Self::NotYet,
                _ => Self::Undetermined,
            },
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl TimeWindow {
    pub closed spec fn floor(self) -> i64 { self.lower.floor() }

    pub closed spec fn skew(self) -> u64 { self.lower.skew() }

    pub closed spec fn ceiling(self) -> i64 { self.upper.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimeWindow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Past <==> deadline.0 <= self.floor(),
            out is NotYet <==> self.floor() < deadline.0 && self.ceiling() < deadline.0,
    ))]
    pub fn judge(self, deadline: Timestamp) -> DeadlineVerdict {
        DeadlineVerdict::at(Some(self.lower.bound_us()), Some(self.upper.0), deadline.0)
    }

    /// Logkeeper already applied the clock allowances to this bound. The last instant is no ceiling, since it stands for
    /// no end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (bound_us + skew_us < i64::MAX),
            out matches Some(window) ==> window.floor() == bound_us && window.skew() == skew_us
                && window.ceiling() == bound_us + skew_us,
    ))]
    pub fn from_bound(bound_us: u64, skew_us: u64) -> Option<Self> {
        if bound_us > i64::MAX as u64 { return None; }
        let bound_us = bound_us as i64;
        let upper = Timestamp(bound_us.checked_add_unsigned(skew_us)?);
        if upper.0 == i64::MAX { return None; }
        Some(Self { lower: TrustedTime { bound_us, skew_us }, upper })
    }

    /// Two readings of one round, each moved outward by its margin once. Neither end may reach the end of the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (lo <= hi && i64::MIN < lo - ahead_us && hi + behind_us < i64::MAX),
            out matches Some(window) ==> window.floor() == lo - ahead_us && window.skew() == ahead_us
                && window.ceiling() == hi + behind_us,
    ))]
    pub fn from_readings(lo: i64, hi: i64, ahead_us: u64, behind_us: u64) -> Option<Self> {
        if lo > hi { return None; }
        let bound_us = lo.checked_sub_unsigned(ahead_us)?;
        let upper = Timestamp(hi.checked_add_unsigned(behind_us)?);
        if bound_us == i64::MIN || upper.0 == i64::MAX { return None; }
        Some(Self { lower: TrustedTime { bound_us, skew_us: ahead_us }, upper })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.floor() == self.floor() && out.skew() == self.skew()))]
    pub fn lower(self) -> TrustedTime { self.lower }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.ceiling()))]
    pub fn upper(self) -> Timestamp { self.upper }
}
