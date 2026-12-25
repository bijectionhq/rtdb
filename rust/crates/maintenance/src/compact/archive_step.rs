//! When a historical run is old enough for the cold form and the archive, and which times its archive entry covers.
//!
//! A read of the archive skips a run by these times and never opens it, so a span that is too narrow hides rows. Verus area
//! `archive_spans`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn aged(ceiling: int, now: int, warm: int) -> bool { warm >= 0 && ceiling + warm < now }

/// The bounds of the file say something: the lower one is not above the upper one.
pub(crate) open spec fn told(known: Option<(i64, i64)>) -> bool { known matches Some((lower, upper)) && lower <= upper }

}

/// Whether a run whose rows all ended by `ceiling` lies wholly before the warm window that ends at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == aged(ceiling as int, now as int, warm as int)))]
pub(crate) fn cold_eligible(ceiling: i64, now: i64, warm: i64) -> bool {
    warm >= 0 && (ceiling as i128) < now as i128 - warm as i128
}

/// The times that the archive records of a run. Its newest end is the ceiling of its date.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Spans {
    /// The system times at which its versions began.
    pub(crate) begun: (i64, i64),
    /// No version of it ended before.
    pub(crate) first_end: i64,
}

/// The entry of a run of `level` for the archive, or `None` while it stays. `ceiling` is of the date of the run, and `known` has
/// the bounds that the file records of the system times of its rows. Without them, the entry covers every time up to the ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> level > 0 && ceiling is Some && aged(ceiling->Some_0 as int, now as int, warm as int),
        out matches Some(spans) ==> {
            &&& told(known) ==> spans.begun == known->Some_0
            &&& !told(known) ==> spans.begun.0 == 0 && spans.begun.1 == ceiling->Some_0
            &&& spans.first_end <= spans.begun.0 && spans.first_end <= ceiling->Some_0
        },
))]
pub(crate) fn archived(level: i64, ceiling: Option<i64>, now: i64, warm: i64, known: Option<(i64, i64)>) -> Option<Spans> {
    if level <= 0 { return None; }
    let Some(ceiling) = ceiling else { return None };
    if !cold_eligible(ceiling, now, warm) { return None; }
    let begun = match known {
        Some((lower, upper)) if lower <= upper => (lower, upper),
        _ => (0, ceiling),
    };
    Some(Spans { begun, first_end: if begun.0 < ceiling { begun.0 } else { ceiling } })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_is_old_only_strictly_before_the_warm_window() {
        assert!(cold_eligible(9, 20, 10) && !cold_eligible(10, 20, 10) && !cold_eligible(9, 20, -1));
        assert!(!cold_eligible(i64::MIN, i64::MIN, 1) && cold_eligible(i64::MIN, i64::MAX, 1));
    }

    #[test]
    fn an_entry_covers_what_the_file_records_and_everything_where_it_records_nothing() {
        assert_eq!(archived(1, Some(9), 20, 10, Some((3, 5))), Some(Spans { begun: (3, 5), first_end: 3 }));
        for unknown in [None, Some((5, 3))] {
            assert_eq!(archived(1, Some(9), 20, 10, unknown), Some(Spans { begun: (0, 9), first_end: 0 }));
        }
        assert!(archived(0, Some(9), 20, 10, None).is_none() && archived(1, None, 20, 10, None).is_none());
        assert!(archived(1, Some(10), 20, 10, None).is_none());
    }
}
