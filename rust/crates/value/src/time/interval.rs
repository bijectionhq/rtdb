//! Half-open intervals of time, and the rectangle of valid and system time that a read asks for.
//!
//! `verification/verus/event_time` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{interval_step, timestamp::Timestamp};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A half-open interval in microseconds; equal bounds denote an empty range.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "IntervalParts", into = "IntervalParts"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Interval { pub(super) lower: Timestamp, pub(super) upper: Timestamp }

/// An interval as it is stored, before its bounds are compared.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) struct IntervalParts { pub(super) lower: Timestamp, pub(super) upper: Timestamp }

/// The valid and system time that a read asks for, or that one version of a row covers.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TemporalBounds { pub valid_time: Interval, pub system_time: Interval }

#[cfg(verus_keep_ghost)]
verus! {

impl Interval {
    /// The bounds, in microseconds.
    pub closed spec fn ends(self) -> (i64, i64) { (self.lower.0, self.upper.0) }

    pub open spec fn holds(self, time: int) -> bool { self.ends().0 <= time < self.ends().1 }

    /// Whether some time lies in both.
    pub open spec fn meets(self, other: Self) -> bool {
        interval_step::expected_intersection(self.ends(), other.ends()) is Some
    }
}

}

impl Interval {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Self::ALL.ends() == (i64::MIN, i64::MAX)))]
    pub const ALL: Self = Self { lower: Timestamp::MIN, upper: Timestamp::MAX };
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Interval {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.ends() == (i64::MIN, i64::MAX)))]
    fn default() -> Self { Self::ALL }
}

#[allow(clippy::derivable_impls, reason = "Verus needs the initial bounds on both time axes.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for TemporalBounds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.valid_time.ends() == (i64::MIN, i64::MAX),
        out.system_time.ends() == (i64::MIN, i64::MAX),
    ))]
    fn default() -> Self {
        Self { valid_time: Interval::default(), system_time: Interval::default() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Interval {
    /// `[lower, upper)`, or what `refuse` says of bounds in the wrong order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(refuse, ()),
        ensures
            lower.0 <= upper.0 ==> (out matches Ok(range) && range.ends() == (lower.0, upper.0)),
            lower.0 > upper.0 ==> (out matches Err(refusal) && call_ensures(refuse, (), refusal)),
    ))]
    pub(super) fn ordered<E, F: FnOnce() -> E>(lower: Timestamp, upper: Timestamp, refuse: F) -> Result<Self, E> {
        if lower.0 > upper.0 { return Err(refuse()); }
        Ok(Self { lower, upper })
    }

    /// `[lower, upper)`, or none for bounds in the wrong order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower.0 <= upper.0 ==> (out matches Some(range) && range.ends() == (lower.0, upper.0)),
        lower.0 > upper.0 ==> out is None,
    ))]
    pub fn ascending(lower: Timestamp, upper: Timestamp) -> Option<Self> {
        if lower.0 <= upper.0 { Some(Self { lower, upper }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.ends().0))]
    pub fn lower(self) -> Timestamp { self.lower }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.ends().1))]
    pub fn upper(self) -> Timestamp { self.upper }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.ends().0 == self.ends().1)))]
    pub fn is_empty(self) -> bool { self.lower.0 == self.upper.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(time.0 as int)))]
    #[allow(clippy::manual_range_contains)] // Verus proves the two comparisons.
    pub fn contains(self, time: Timestamp) -> bool { self.lower.0 <= time.0 && time.0 < self.upper.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.ends().0 + 1 == self.ends().1)))]
    pub fn is_point(self) -> bool { self.lower.0 < i64::MAX && self.lower.0 + 1 == self.upper.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.meets(other)))]
    pub fn intersects(self, other: Self) -> bool {
        self.intersection(other).is_some()
    }

    /// Every time that lies in both, or none when no time does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == self.meets(other),
        out matches Some(both) ==> interval_step::expected_intersection(self.ends(), other.ends()) == Some(both.ends()),
        out matches Some(both) ==> forall|time: int| #[trigger] both.holds(time) == (self.holds(time) && other.holds(time)),
    ))]
    pub fn intersection(self, other: Self) -> Option<Self> {
        let (lower, upper) = interval_step::intersect((self.lower.0, self.upper.0), (other.lower.0, other.upper.0))?;
        Some(Self { lower: Timestamp(lower), upper: Timestamp(upper) })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TemporalBounds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.valid_time.meets(other.valid_time) && self.system_time.meets(other.system_time)),
    ))]
    pub fn intersects(self, other: Self) -> bool {
        self.valid_time.intersects(other.valid_time) && self.system_time.intersects(other.system_time)
    }

    /// Admits a history fragment that overlaps both requested axes, optionally clipping its valid time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (fragment.valid_time.meets(self.valid_time) && fragment.system_time.meets(self.system_time)),
        out matches Some(kept) ==> {
            &&& kept.system_time == fragment.system_time
            &&& !clamp_valid ==> kept.valid_time.ends() == fragment.valid_time.ends()
            &&& clamp_valid ==> forall|time: int| #[trigger] kept.valid_time.holds(time)
                == (fragment.valid_time.holds(time) && self.valid_time.holds(time))
        },
    ))]
    pub fn admit_fragment(self, fragment: Self, clamp_valid: bool) -> Option<Self> {
        let (lower, upper) = interval_step::admit_fragment(
            (fragment.valid_time.lower.0, fragment.valid_time.upper.0),
            (fragment.system_time.lower.0, fragment.system_time.upper.0),
            (self.valid_time.lower.0, self.valid_time.upper.0),
            (self.system_time.lower.0, self.system_time.upper.0), clamp_valid,
        )?;
        Some(Self { valid_time: Interval { lower: Timestamp(lower), upper: Timestamp(upper) }, system_time: fragment.system_time })
    }
}
