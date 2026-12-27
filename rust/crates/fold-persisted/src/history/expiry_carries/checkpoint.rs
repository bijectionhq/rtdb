//! The count, origin and measure width recorded for each grouped expiry contribution.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A read includes an admission at the cut itself, breaking system-time ties by log version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> at.0 < cut.0 || (at.0 == cut.0 && at.1 <= cut.1),
))]
pub(super) fn included(at: (i64, u64), cut: (i64, u64)) -> bool {
    if at.0 == cut.0 { at.1 <= cut.1 } else { at.0 < cut.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nonempty && all_included))]
pub(super) fn admits_checkpoint(nonempty: bool, all_included: bool) -> bool {
    nonempty && all_included
}

/// A live erase has its own valid-time boundary, even below the compaction floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !live_erase && admitted < floor))]
pub(super) fn folds(live_erase: bool, admitted: i64, floor: i64) -> bool {
    !live_erase && admitted < floor
}

/// The caller groups only foldable admissions in order.
/// A run with at least two entries keeps the last coordinate and replaces the whole earlier prefix.
#[allow(clippy::indexing_slicing, reason = "The length check and the Verus contract bound both slices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> keys@.len() >= 2,
    out matches Some((older, newest)) ==> {
        &&& keys@.len() >= 2
        &&& older@ == keys@.subrange(0, keys@.len() - 1)
        &&& *newest == keys@.last()
    },
))]
pub(super) fn fold_run<T>(keys: &[T]) -> Option<(&[T], &T)> {
    if keys.len() < 2 { return None; }
    let last = keys.len() - 1;
    Some((&keys[..last], &keys[last]))
}

/// A contribution at the exclusive end is the next boundary, outside the sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted < valid_until))]
pub(super) fn contributes(admitted: i64, valid_until: i64) -> bool {
    admitted < valid_until
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= next,
    match held {
        None => out == next,
        Some(previous) => out <= previous && (out == previous || out == next),
    },
))]
pub(super) fn boundary(held: Option<i64>, next: i64) -> i64 {
    match held {
        Some(previous) if previous < next => previous,
        _ => next,
    }
}

/// The accumulator is wide but a checkpoint count must fit a positive signed word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 < rows <= i64::MAX,
    out matches Some(count) ==> count == rows,
))]
pub(super) fn write_rows(rows: i128) -> Option<u64> {
    if rows <= 0 || rows > i64::MAX as i128 { None } else { Some(rows as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 < count <= i64::MAX,
    out matches Some(rows) ==> rows == count,
))]
pub(super) fn read_rows(count: u64) -> Option<i64> {
    if count == 0 || count > i64::MAX as u64 { None } else { Some(count as i64) }
}

/// The giver and the Place version name an absorbed contribution together.
/// A local contribution carries neither field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match origin {
        None => (None, None),
        Some((giver, version)) => (Some(giver), Some(version)),
    },
))]
pub(super) fn write_origin(origin: Option<(u32, u64)>) -> (Option<u32>, Option<u64>) {
    match origin {
        None => (None, None),
        Some((shard, place)) => (Some(shard), Some(place)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(None) <==> shard is None && place is None,
    out is Err <==> (shard is Some) != (place is Some),
    out matches Ok(Some((giver, version))) ==> shard == Some(giver) && place == Some(version),
))]
pub(super) fn read_origin(shard: Option<u32>, place: Option<u64>) -> Result<Option<(u32, u64)>, ()> {
    match (shard, place) {
        (None, None) => Ok(None),
        (Some(giver), Some(version)) => Ok(Some((giver, version))),
        _ => Err(()),
    }
}

/// A section can have no measures at all but its width is fixed by the first admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> previous is None || previous == Some(width),
))]
pub(super) fn consistent_width(previous: Option<usize>, width: usize) -> bool {
    match previous { None => true, Some(first) => first == width }
}

/// The signed coefficient is stored as all 32 bytes, including any leading sign extension.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
pub(super) fn write_coefficient(bytes: [u8; 32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(&bytes);
    out
}

/// The caller compares the wide coefficient with the extrema for the decoded row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if below || above { None } else { Some(value) },
))]
pub(super) fn coefficient<T>(value: T, below: bool, above: bool) -> Option<T> {
    if below || above { None } else { Some(value) }
}

pub(super) enum SlotFault { Width, Origin }

/// All groups in a section share one width.
/// Both giver and place version must be present for an absorbed admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Err(SlotFault::Width) => previous is Some && previous != Some(width),
        Err(SlotFault::Origin) => (previous is None || previous == Some(width)) && ((shard is Some) != (place is Some)),
        Ok(key) => {
            &&& (previous is None || previous == Some(width))
            &&& (key.0, key.1, key.2, key.3) == admission
            &&& match key.4 {
                Some((giver, version)) => shard == Some(giver) && place == Some(version),
                None => shard is None && place is None,
            }
        },
    },
))]
pub(super) fn read_slot<S, G, C>(
    admission: (S, G, C, bool), previous: Option<usize>, width: usize, shard: Option<u32>, place: Option<u64>,
) -> Result<(S, G, C, bool, Option<(u32, u64)>), SlotFault> {
    if !consistent_width(previous, width) { return Err(SlotFault::Width); }
    let origin = match read_origin(shard, place) {
        Ok(origin) => origin,
        Err(()) => return Err(SlotFault::Origin),
    };
    let (section, group, at, live) = admission;
    Ok((section, group, at, live, origin))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_checkpoint_needs_at_least_one_admission_and_all_must_fit() {
        assert!(admits_checkpoint(true, true));
        assert!(!admits_checkpoint(false, true));
        assert!(!admits_checkpoint(true, false));
    }

    #[test]
    fn live_erases_and_the_floor_keep_their_own_boundaries() {
        assert!(!folds(true, -1, 0));
        assert!(folds(false, -1, 0));
        assert!(!folds(false, 0, 0));
        assert!(contributes(-1, 0));
        assert!(!contributes(0, 0));
        assert_eq!(boundary(None, i64::MAX), i64::MAX);
        assert_eq!(boundary(Some(0), 1), 0);
        assert_eq!(boundary(Some(1), 0), 0);
    }

    #[test]
    fn log_version_breaks_only_system_time_ties() {
        assert!(included((-1, u64::MAX), (0, 0)));
        assert!(included((0, 0), (0, 0)));
        assert!(!included((0, 1), (0, 0)));
        assert!(!included((1, 0), (0, u64::MAX)));
    }

    #[test]
    fn both_sides_refuse_counts_outside_the_positive_signed_range() {
        for rows in [1, i64::MAX] {
            assert_eq!(write_rows(i128::from(rows)).and_then(read_rows), Some(rows));
        }
        for rows in [i128::MIN, -1, 0, i128::from(i64::MAX) + 1, i128::MAX] {
            assert_eq!(write_rows(rows), None);
        }
        for count in [0, i64::MAX as u64 + 1, u64::MAX] {
            assert_eq!(read_rows(count), None);
        }
    }

    #[test]
    fn zero_coordinates_are_distinct_from_missing_coordinates() {
        for origin in [None, Some((0, 0)), Some((u32::MAX, u64::MAX))] {
            let (shard, place) = write_origin(origin);
            assert_eq!(read_origin(shard, place), Ok(origin));
        }
        assert!(read_origin(Some(0), None).is_err());
        assert!(read_origin(None, Some(0)).is_err());
        assert!(consistent_width(None, 0) && consistent_width(Some(0), 0));
        assert!(!consistent_width(Some(0), 1) && !consistent_width(Some(1), 0));
    }
}
