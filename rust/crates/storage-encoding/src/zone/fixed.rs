//! The signed offset accepted by a zone or a timestamp.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(rtdb_value::errors::INVALID_TIMEZONE)))]
pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(rtdb_value::errors::INVALID_TIMEZONE, message) }
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(rtdb_value::errors::ZONE_TIME_OVERFLOW)))]
pub(crate) fn overflow() -> Anomaly { Anomaly::from_code(rtdb_value::errors::ZONE_TIME_OVERFLOW, "Temporal value exceeds its calendar representation") }

/// An integral UTC offset in the inclusive range −18 through +18 hours.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FixedOffset(pub(super) i32);

#[cfg(verus_keep_ghost)]
verus! {

impl FixedOffset {
    /// Seconds east of UTC.
    pub closed spec fn east(self) -> int { self.0 as int }
}

}

impl FixedOffset {
    pub const UTC: Self = Self(0);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FixedOffset {
    /// Validates seconds east of UTC.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        -64_800 <= seconds <= 64_800 ==> (out matches Ok(offset) && offset.east() == seconds),
        !(-64_800 <= seconds <= 64_800) ==> (out matches Err(refusal) && refusal.raised_by(rtdb_value::errors::INVALID_TIMEZONE)),
    ))]
    pub fn from_seconds(seconds: i32) -> Result<Self> {
        if seconds < -64_800 || 64_800 < seconds { return Err(invalid("Zone offset not in valid range: -18:00 to +18:00")); }
        Ok(Self(seconds))
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.east()))]
    pub fn seconds(self) -> i32 { self.0 }
}
