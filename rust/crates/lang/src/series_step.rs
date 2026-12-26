//! Type admission, calendar work and list reservation for GENERATE_SERIES.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::series_members::growth;

#[cfg(verus_keep_ghost)]
use crate::series_members::growth_slots;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start_signed && end_signed && stride_signed),
))]
pub(crate) fn signed_series(start_signed: bool, end_signed: bool, stride_signed: bool) -> bool {
    start_signed && end_signed && stride_signed
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ZoneChoice { Keep, Utc, Incompatible }

/// Local and zoned instants cannot share a series.
/// Two distinct named zones use UTC instead of privileging either endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Incompatible <==> (start_zoned != end_zoned),
    out is Utc <==> (start_zoned && end_zoned && !same),
    out is Keep <==> (start_zoned == end_zoned && (!start_zoned || same)),
))]
pub(crate) fn series_zone(start_zoned: bool, end_zoned: bool, same: bool) -> ZoneChoice {
    if start_zoned != end_zoned { ZoneChoice::Incompatible }
    else if start_zoned && !same { ZoneChoice::Utc }
    else { ZoneChoice::Keep }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == millis * 1_000_000))]
pub(crate) fn millis_to_nanos(millis: i32) -> i64 {
    millis as i64 * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (months != 0 || days != 0)))]
pub(crate) fn move_calendar(months: i32, days: i32) -> bool {
    months != 0 || days != 0
}

/// Poll cancellation before the first append and at every subsequent block boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> appended % 1024 == 0))]
pub(crate) fn check_due(appended: usize) -> bool {
    appended % 1024 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if used == capacity { growth_slots(used) } else { 0 },
    used < 0x7fff_ffff && used == capacity ==> (0 < out && used + out <= 0x7fff_ffff),
))]
pub(crate) fn additional_slots(used: usize, capacity: usize) -> usize {
    if used == capacity { growth(used) } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> slots * width <= usize::MAX,
    out matches Some(bytes) ==> bytes == slots * width,
))]
pub(crate) fn reservation_bytes(slots: usize, width: usize) -> Option<usize> {
    slots.checked_mul(width)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn endpoint_kinds_and_zones_must_be_compatible() {
        assert!(signed_series(true, true, true));
        assert!(!signed_series(true, true, false));
        assert!(!signed_series(false, true, true));
        assert!(!signed_series(true, false, true));
        assert_eq!(series_zone(false, false, true), ZoneChoice::Keep);
        assert_eq!(series_zone(true, true, true), ZoneChoice::Keep);
        assert_eq!(series_zone(true, true, false), ZoneChoice::Utc);
        assert_eq!(series_zone(false, true, false), ZoneChoice::Incompatible);
        assert_eq!(series_zone(true, false, false), ZoneChoice::Incompatible);
    }

    #[test]
    fn calendar_work_is_independent_of_elapsed_milliseconds() {
        assert!(!move_calendar(0, 0));
        assert!(move_calendar(0, -1));
        assert!(move_calendar(1, 0));
        assert_eq!(millis_to_nanos(i32::MIN), -2_147_483_648_000_000);
        assert_eq!(millis_to_nanos(i32::MAX), 2_147_483_647_000_000);
    }

    #[test]
    fn list_growth_and_cancellation_follow_the_number_already_appended() {
        assert!(check_due(0));
        assert!(!check_due(1023));
        assert!(check_due(1024));
        assert_eq!(additional_slots(0, 0), 16);
        assert_eq!(additional_slots(15, 16), 0);
        assert_eq!(additional_slots(16, 16), 16);
        let last = i32::MAX as usize - 1;
        assert_eq!(additional_slots(last, last), 1);
        assert_eq!(reservation_bytes(16, 48), Some(768));
        assert_eq!(reservation_bytes(usize::MAX, 1), Some(usize::MAX));
        assert_eq!(reservation_bytes(usize::MAX, 2), None);
    }
}
