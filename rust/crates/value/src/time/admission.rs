//! Checked interval and certified cutoff construction.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{error::{Anomaly, Result}, timestamp::Timestamp};
use super::{interval::Interval, log_cutoff::{self, TimedLogCutoff}};

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimedLogCutoff {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (before.0 > 0 && log_cutoff::names_a_certificate(certificate_sha256@)),
        out matches Ok(cutoff) ==> cutoff.parts() == (before.0, certificate_sha256@),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::TIMED_LOG_CUTOFF),
    ))]
    pub fn new(before: Timestamp, certificate_sha256: [u8; 32]) -> Result<Self> {
        Self::certified(before, certificate_sha256, uncertified_cutoff)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::TIMED_LOG_CUTOFF)))]
fn uncertified_cutoff() -> Anomaly {
    Anomaly::from_code(crate::errors::TIMED_LOG_CUTOFF, "A timed log cutoff needs a positive time and exact certificate digest")
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Interval {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower.0 <= upper.0 ==> (out matches Ok(range) && range.ends() == (lower.0, upper.0)),
        lower.0 > upper.0 ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)),
    ))]
    pub fn new(lower: Timestamp, upper: Timestamp) -> Result<Self> { Self::ordered(lower, upper, reversed_range) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower <= upper ==> (out matches Ok(range) && range.ends() == (lower, upper)),
        lower > upper ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)),
    ))]
    pub fn from_micros(lower: i64, upper: i64) -> Result<Self> { Self::new(Timestamp(lower), Timestamp(upper)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        at.0 < i64::MAX ==> (out matches Ok(range) && range.ends().0 == at.0 && range.ends().1 == at.0 + 1),
        at.0 == i64::MAX ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::TIME_OVERFLOW)),
    ))]
    pub fn at(at: Timestamp) -> Result<Self> {
        match at.next() {
            Ok(end) => Self::new(at, end),
            Err(refusal) => Err(refusal),
        }
    }

    /// The times from `lower` through `inclusive_upper`. The last timestamp is the unbounded end, so it stays the bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let end = if inclusive_upper.0 < i64::MAX { inclusive_upper.0 + 1 } else { i64::MAX as int };
        &&& lower.0 <= end ==> (out matches Ok(range) && range.ends().0 == lower.0 && range.ends().1 == end)
        &&& lower.0 > end ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE))
    })))]
    pub fn between(lower: Timestamp, inclusive_upper: Timestamp) -> Result<Self> {
        Self::new(lower, inclusive_upper.following_or_last())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)))]
fn reversed_range() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_TEMPORAL_RANGE, "Temporal range must have lower <= upper")
}
