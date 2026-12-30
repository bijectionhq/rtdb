//! Lossless representations of a calendar date in Arrow.

use super::civil_date::CivilDate;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MILLIS_PER_DAY: i64 = 86_400_000;

/// The Arrow date unit selected for a calendar object's eventual vector admission.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DateUnit { Day, Millisecond }

/// A validated calendar object retaining its requested date unit before physical vector admission.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct CalendarDate { date: CivilDate, unit: DateUnit }

#[cfg(verus_keep_ghost)]
verus! {
impl CalendarDate {
    pub closed spec fn civil(self) -> CivilDate { self.date }
    pub closed spec fn requested(self) -> DateUnit { self.unit }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CalendarDate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.civil() == date, out.requested() == unit))]
    pub fn new(date: CivilDate, unit: DateUnit) -> Self { Self { date, unit } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.civil()))]
    pub fn date(self) -> CivilDate { self.date }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.requested()))]
    pub fn unit(self) -> DateUnit { self.unit }
}

#[cfg(feature = "owned")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PhysicalDate {
    Day(i32),
    Millisecond(i64),
}

/// Preserve the requested unit or leave the date in its wider calendar form.
#[cfg(feature = "owned")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match unit {
        DateUnit::Day => {
            &&& (out is Some) == (i32::MIN <= days <= i32::MAX)
            &&& out matches Some(value) ==> value == PhysicalDate::Day(days as i32)
        },
        DateUnit::Millisecond => {
            &&& (out is Some) == (i64::MIN <= days * 86_400_000 <= i64::MAX)
            &&& out matches Some(value) ==> value == PhysicalDate::Millisecond((days * 86_400_000) as i64)
        },
    },
))]
pub(crate) fn encode(days: i64, unit: DateUnit) -> Option<PhysicalDate> {
    match unit {
        DateUnit::Day => {
            if days < i32::MIN as i64 || days > i32::MAX as i64 { return None; }
            Some(PhysicalDate::Day(days as i32))
        }
        DateUnit::Millisecond => {
            let millis = days.checked_mul(MILLIS_PER_DAY)?;
            Some(PhysicalDate::Millisecond(millis))
        }
    }
}
