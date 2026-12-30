//! An instant to the nanosecond, and whether a microsecond of the log is at or after it. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::timestamp::Timestamp;

/// Seconds since the Unix epoch and the nanoseconds within that second.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "InstantParts", into = "InstantParts"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Instant { pub(super) seconds: i64, pub(super) nanos: u32 }

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) struct InstantParts { pub(super) seconds: i64, pub(super) nanos: u32 }

#[cfg(verus_keep_ghost)]
verus! {
impl InstantParts {
    pub closed spec fn seconds_spec(self) -> i64 { self.seconds }
    pub closed spec fn nanos_spec(self) -> u32 { self.nanos }
}

impl vstd::std_specs::convert::FromSpecImpl<Instant> for InstantParts {
    open spec fn obeys_from_spec() -> bool { true }
    closed spec fn from_spec(source: Instant) -> Self {
        Self { seconds: source.second(), nanos: source.nano() }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl From<Instant> for InstantParts {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.seconds_spec() == value.second(),
        out.nanos_spec() == value.nano(),
    ))]
    fn from(value: Instant) -> Self { Self { seconds: value.seconds, nanos: value.nanos } }
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default instant.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Instant {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.second() == 0, out.nano() == 0))]
    fn default() -> Self { Self::whole(0) }
}

#[cfg(verus_keep_ghost)]
verus! {

impl Instant {
    /// Nanoseconds since the Unix epoch.
    pub closed spec fn since_epoch(self) -> int { self.seconds * 1_000_000_000 + self.nanos }

    pub closed spec fn second(self) -> i64 { self.seconds }

    pub closed spec fn nano(self) -> u32 { self.nanos }

    pub proof fn counts_its_nanoseconds(self)
        ensures self.since_epoch() == self.second() * 1_000_000_000 + self.nano(),
    {
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Instant {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.second()))]
    pub fn seconds(self) -> i64 { self.seconds }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.nano()))]
    pub fn nanos(self) -> u32 { self.nanos }

    /// The same part of a second, at the second `seconds`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.second() == seconds, out.nano() == self.nano()))]
    pub(crate) fn at_second(self, seconds: i64) -> Self { Self { seconds, nanos: self.nanos } }

    /// The start of a second.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.second() == seconds, out.nano() == 0))]
    pub(crate) fn whole(seconds: i64) -> Self { Self { seconds, nanos: 0 } }

    /// Whether this instant is `time` or before it, to the nanosecond.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.since_epoch() <= time.0 * 1_000)))]
    pub fn at_or_before(self, time: Timestamp) -> bool {
        let nanos = (self.seconds as i128) * 1_000_000_000 + (self.nanos as i128);
        nanos <= (time.0 as i128) * 1_000
    }
}
