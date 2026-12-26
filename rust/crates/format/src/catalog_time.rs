//! Valid times as a catalog, a log record or any other place no erase punctures may hold them.
//!
//! Valid time is supplied by the writer, so an exact bound on it outside a sealed unit would confirm a guess at an
//! erased version's valid time. Such a bound is widened outward to a multiple of the longest history window: what it
//! reveals of an erased version is then no finer than what the database's own history already keeps, and a bound that
//! was sound before widening, for pruning or for supersession, is sound after it.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grain;

pub use grain::{ceil, floor, is_coarse};

use crate::row_times::{row_times, row_times_message, RowTimes};
use crate::trie::proto::TemporalMetadata;

/// `times` with its valid-time bounds widened to `grain`. System times are the log's, which no writer supplies,
/// and stay exact.
pub fn coarsened(times: RowTimes, grain: i64) -> TemporalMetadata {
    row_times_message(grain::coarsen(times, grain))
}

/// Whether `temporal` holds its valid-time bounds no finer than `grain`.
pub fn is_coarsened(temporal: &TemporalMetadata, grain: i64) -> bool {
    grain::all_coarse(row_times(temporal), grain)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::row_times::Extremes;

    const TEST_GRAIN_MICROS: i64 = 35 * 86_400_000_000;

    #[test]
    fn a_partial_catalog_summary_keeps_absences_and_exact_system_time() {
        let times = RowTimes {
            valid_from: Extremes { least: None, most: Some(-1) },
            valid_to: Extremes { least: Some(11), most: None },
            system_from: Extremes { least: Some(3), most: Some(19) },
        };
        let mut wire = coarsened(times, 10);
        assert_eq!(row_times(&wire), RowTimes {
            valid_from: Extremes { least: None, most: Some(0) },
            valid_to: Extremes { least: Some(10), most: None },
            system_from: times.system_from,
        });
        assert!(is_coarsened(&wire, 10));
        wire.max_valid_to = Some(21);
        assert!(!is_coarsened(&wire, 10));
    }

    #[test]
    fn a_bound_widens_outward_to_the_grain_and_the_ends_of_time_stay() {
        for grain in [TEST_GRAIN_MICROS, 1_000] {
            assert_eq!((floor(grain + 1, grain), ceil(grain + 1, grain)), (grain, 2 * grain));
            assert_eq!((floor(-1, grain), ceil(-1, grain)), (-grain, 0));
            assert_eq!((floor(grain, grain), ceil(grain, grain)), (grain, grain));
            assert_eq!((floor(i64::MIN, grain), ceil(i64::MIN, grain)), (i64::MIN, i64::MIN));
            assert_eq!((floor(i64::MAX, grain), ceil(i64::MAX, grain)), (i64::MAX, i64::MAX));
            assert!(is_coarse(i64::MIN, grain) && is_coarse(i64::MAX, grain) && is_coarse(3 * grain, grain) && !is_coarse(3 * grain + 7, grain));
        }
    }

    #[test]
    fn a_bound_near_an_end_of_time_and_one_without_a_grain_widen_to_the_ends() {
        assert_eq!((floor(i64::MIN + 1, TEST_GRAIN_MICROS), ceil(i64::MAX - 1, TEST_GRAIN_MICROS)), (i64::MIN, i64::MAX));
        for grain in [0, -1, i64::MIN] {
            assert_eq!((floor(7, grain), ceil(7, grain), is_coarse(7, grain)), (i64::MIN, i64::MAX, false));
        }
    }

    #[test]
    fn two_versions_within_one_grain_record_the_same_catalog_bounds() {
        let day = 86_400_000_000;
        let temporal = |valid_from: i64| coarsened(RowTimes {
            valid_from: Extremes { least: Some(valid_from), most: Some(valid_from) },
            valid_to: Extremes { least: Some(i64::MAX), most: Some(i64::MAX) },
            system_from: Extremes { least: Some(5), most: Some(5) },
        }, TEST_GRAIN_MICROS);
        assert_eq!(temporal(36 * day + 3), temporal(40 * day), "the catalog confirms no guess at an erased valid time");
        assert!(is_coarsened(&temporal(36 * day + 3), TEST_GRAIN_MICROS));
        assert_eq!(temporal(36 * day).min_system_from, Some(5));
    }
}
