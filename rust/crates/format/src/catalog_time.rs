//! Valid times as a catalog, a log record or any other place no erase punctures may hold them.
//!
//! Valid time is supplied by the writer, so an exact bound on it outside a sealed unit would confirm a guess at an
//! erased version's valid time. Such a bound is widened outward to a multiple of the longest history window: what it
//! reveals of an erased version is then no finer than what the database's own history already keeps, and a bound that
//! was sound before widening, for pruning or for supersession, is sound after it.

use crate::trie::proto::TemporalMetadata;

/// The greatest multiple of `grain` at or below `micros`; an end of time stays.
pub fn floor(micros: i64, grain: i64) -> i64 {
    assert!(grain > 0, "valid-time grain must be positive");
    if is_coarse(micros, grain) { return micros; }
    micros.checked_sub(micros.rem_euclid(grain)).unwrap_or(i64::MIN)
}

/// The least multiple of `grain` at or above `micros`, `i64::MAX` past the last; an end of time stays.
pub fn ceil(micros: i64, grain: i64) -> i64 {
    assert!(grain > 0, "valid-time grain must be positive");
    if is_coarse(micros, grain) { return micros; }
    micros.checked_add(grain - micros.rem_euclid(grain)).unwrap_or(i64::MAX)
}

/// Whether `micros` is as a catalog may hold it: a multiple of `grain`, or an end of time.
pub fn is_coarse(micros: i64, grain: i64) -> bool {
    assert!(grain > 0, "valid-time grain must be positive");
    micros == i64::MIN || micros == i64::MAX || micros.rem_euclid(grain) == 0
}

/// `temporal` with its valid-time bounds widened to `grain`. System times are the log's, which no writer supplies,
/// and stay exact.
pub fn coarsened(temporal: TemporalMetadata, grain: i64) -> TemporalMetadata {
    assert!(grain > 0, "valid-time grain must be positive");
    TemporalMetadata {
        min_valid_from: temporal.min_valid_from.map(|micros| floor(micros, grain)),
        max_valid_from: temporal.max_valid_from.map(|micros| ceil(micros, grain)),
        min_valid_to: temporal.min_valid_to.map(|micros| floor(micros, grain)),
        max_valid_to: temporal.max_valid_to.map(|micros| ceil(micros, grain)),
        ..temporal
    }
}

/// Whether `temporal` holds its valid-time bounds no finer than `grain`.
pub fn is_coarsened(temporal: &TemporalMetadata, grain: i64) -> bool {
    assert!(grain > 0, "valid-time grain must be positive");
    [temporal.min_valid_from, temporal.max_valid_from, temporal.min_valid_to, temporal.max_valid_to]
        .into_iter().flatten().all(|micros| is_coarse(micros, grain))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_GRAIN_MICROS: i64 = 35 * 86_400_000_000;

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
    fn two_versions_within_one_grain_record_the_same_catalog_bounds() {
        let day = 86_400_000_000;
        let temporal = |valid_from: i64| coarsened(TemporalMetadata {
            min_valid_from: Some(valid_from), max_valid_from: Some(valid_from), min_valid_to: Some(i64::MAX), max_valid_to: Some(i64::MAX),
            min_system_from: Some(5), max_system_from: Some(5),
        }, TEST_GRAIN_MICROS);
        assert_eq!(temporal(36 * day + 3), temporal(40 * day), "the catalog confirms no guess at an erased valid time");
        assert!(is_coarsened(&temporal(36 * day + 3), TEST_GRAIN_MICROS));
        assert_eq!(temporal(36 * day).min_system_from, Some(5));
    }
}
