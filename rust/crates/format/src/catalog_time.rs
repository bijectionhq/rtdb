//! Valid times as a catalog, a log record or any other place no erase punctures may hold them.
//!
//! Valid time is supplied by the writer, so an exact bound on it outside a sealed unit would confirm a guess at an
//! erased version's valid time. Such a bound is widened outward to a multiple of the longest history window: what it
//! reveals of an erased version is then no finer than what the database's own history already keeps, and a bound that
//! was sound before widening, for pruning or for supersession, is sound after it.

use crate::log::proto::TemporalMetadata;

/// The grain of a valid time held outside a sealed unit: the longest history window, 35 days.
pub const VALID_TIME_GRAIN_MICROS: i64 = 35 * 86_400_000_000;

/// The greatest multiple of the grain at or below `micros`; an end of time stays.
pub fn floor(micros: i64) -> i64 {
    if is_coarse(micros) { return micros; }
    micros.checked_sub(micros.rem_euclid(VALID_TIME_GRAIN_MICROS)).unwrap_or(i64::MIN)
}

/// The least multiple of the grain at or above `micros`, `i64::MAX` past the last; an end of time stays.
pub fn ceil(micros: i64) -> i64 {
    if is_coarse(micros) { return micros; }
    micros.checked_add(VALID_TIME_GRAIN_MICROS - micros.rem_euclid(VALID_TIME_GRAIN_MICROS)).unwrap_or(i64::MAX)
}

/// Whether `micros` is as a catalog may hold it: a multiple of the grain, or an end of time.
pub fn is_coarse(micros: i64) -> bool {
    micros == i64::MIN || micros == i64::MAX || micros.rem_euclid(VALID_TIME_GRAIN_MICROS) == 0
}

/// `temporal` with its valid-time bounds widened to the grain. System times are the log's, which no writer supplies,
/// and stay exact.
pub fn coarsened(temporal: TemporalMetadata) -> TemporalMetadata {
    TemporalMetadata {
        min_valid_from: temporal.min_valid_from.map(floor),
        max_valid_from: temporal.max_valid_from.map(ceil),
        min_valid_to: temporal.min_valid_to.map(floor),
        max_valid_to: temporal.max_valid_to.map(ceil),
        ..temporal
    }
}

/// Whether `temporal` holds its valid-time bounds no finer than the grain.
pub fn is_coarsened(temporal: &TemporalMetadata) -> bool {
    [temporal.min_valid_from, temporal.max_valid_from, temporal.min_valid_to, temporal.max_valid_to]
        .into_iter().flatten().all(is_coarse)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bound_widens_outward_to_the_grain_and_the_ends_of_time_stay() {
        let grain = VALID_TIME_GRAIN_MICROS;
        assert_eq!((floor(grain + 1), ceil(grain + 1)), (grain, 2 * grain));
        assert_eq!((floor(-1), ceil(-1)), (-grain, 0));
        assert_eq!((floor(grain), ceil(grain)), (grain, grain));
        assert_eq!((floor(i64::MIN), ceil(i64::MIN)), (i64::MIN, i64::MIN));
        assert_eq!((floor(i64::MAX), ceil(i64::MAX)), (i64::MAX, i64::MAX));
        assert!(is_coarse(i64::MIN) && is_coarse(i64::MAX) && is_coarse(3 * grain) && !is_coarse(3 * grain + 7));
    }

    #[test]
    fn two_versions_within_one_grain_record_the_same_catalog_bounds() {
        let day = 86_400_000_000;
        let temporal = |valid_from: i64| coarsened(TemporalMetadata {
            min_valid_from: Some(valid_from), max_valid_from: Some(valid_from), min_valid_to: Some(i64::MAX), max_valid_to: Some(i64::MAX),
            min_system_from: Some(5), max_system_from: Some(5),
        });
        assert_eq!(temporal(36 * day + 3), temporal(40 * day), "the catalog confirms no guess at an erased valid time");
        assert!(is_coarsened(&temporal(36 * day + 3)));
        assert_eq!(temporal(36 * day).min_system_from, Some(5));
    }
}
