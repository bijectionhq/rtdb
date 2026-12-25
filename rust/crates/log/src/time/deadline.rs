//! The persisted lease deadline and its judgement on an already widened
//! keeper interval. Only the parent module can supply those bounds.

#![allow(unexpected_cfgs)]

use logkeeper_contract::DeadlineVerdict;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A persisted deadline judged only against keeper-witnessed time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(transparent))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct WitnessedDeadline(pub(super) Timestamp);

#[cfg(verus_keep_ghost)]
verus! {
impl WitnessedDeadline {
    pub closed spec fn exact(instant: Timestamp) -> Self { Self(instant) }
    pub closed spec fn instant(self) -> Timestamp { self.0 }
    pub proof fn from_instant(self)
        ensures Self::exact(self.instant()) == self,
    {}
    pub proof fn exact_instant(t: Timestamp)
        ensures Self::exact(t).instant() == t,
    {}
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessedDeadline {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::exact(timestamp), out.instant() == timestamp,))]
    pub const fn at(timestamp: Timestamp) -> Self {
        Self(timestamp)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == Self::exact(Timestamp(micros)), out.instant().0 == micros,
    ))]
    pub const fn from_micros(micros: i64) -> Self {
        Self(Timestamp(micros))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.instant(),))]
    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.instant().0,))]
    pub const fn as_micros(self) -> i64 {
        self.0.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Past) == (self.instant().0 <= lower.0),
        (out is NotYet) == (lower.0 < self.instant().0 && upper.0 < self.instant().0),
        (out is Undetermined) == (lower.0 < self.instant().0 <= upper.0),
    ))]
    pub(super) fn judge_interval(self, lower: Timestamp, upper: Timestamp) -> DeadlineVerdict {
        logkeeper_contract::judge_witness(Some(lower.0), Some(upper.0), self.0.0)
    }
}
