//! Which part of a predicate a page's summary can test, and what its flags, counts and times say to that test.
//!
//! `verification/verus/w17_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum LikeProbe<'a> { Exact, Prefix(&'a [u8]), Unbounded }

/// A missing wildcard and a wildcard at byte zero require different probes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Exact) <==> (run is None),
        run matches Some(bytes) ==> out == if bytes.len() == 0 {
            LikeProbe::Unbounded
        } else {
            LikeProbe::Prefix(bytes)
        },
))]
pub(super) fn like_probe(run: Option<&[u8]>) -> LikeProbe<'_> {
    match run {
        None => LikeProbe::Exact,
        Some(bytes) => if bytes.is_empty() { LikeProbe::Unbounded } else { LikeProbe::Prefix(bytes) },
    }
}

/// On which side of a comparison the tested column stands.
#[derive(Clone, Copy)]
pub(super) enum Side {
    Left,
    Right,
    /// The summary tests no such comparison.
    Neither,
}

/// How a kind of stored value tells a time.
#[derive(Clone, Copy)]
pub(super) enum Clock {
    /// As an instant.
    Zoned,
    /// As a reading that becomes an instant in the zone of the session.
    Local,
    /// Not at all.
    Timeless,
}

/// The bounds of the times of a page, in microseconds.
#[derive(Clone, Copy)]
pub(super) struct Times {
    pub(super) least_valid: i64,
    pub(super) greatest_valid: i64,
    pub(super) least_system: i64,
    pub(super) greatest_system: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each time of `inner` lies within the bounds of `outer`.
pub(super) open spec fn spans(outer: Times, inner: Times) -> bool {
    &&& outer.least_valid <= inner.least_valid && inner.greatest_valid <= outer.greatest_valid
    &&& outer.least_system <= inner.least_system && inner.greatest_system <= outer.greatest_system
}

/// The lesser and the greater of two times.
pub(super) open spec fn least(one: i64, other: i64) -> i64 { if one <= other { one } else { other } }

pub(super) open spec fn greatest(one: i64, other: i64) -> i64 { if one >= other { one } else { other } }

/// The column stands alone on its side, against a constant.
pub(super) open spec fn alone(column: bool, other_column: bool, constant: bool) -> bool {
    column && !other_column && constant
}

}

/// Whether a comparison of constants leaves the rows to the filter: it is true, or it failed, which a table without rows
/// never notices.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> truth == Some(false)))]
pub(super) fn leaves_rows(truth: Option<bool>) -> bool {
    match truth { Some(holds) => holds, None => true }
}

/// Which side of a comparison is a column that the other side compares with a constant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Left <==> alone(left_column, right_column, right_constant),
        out is Right <==> alone(right_column, left_column, left_constant),
))]
pub(super) fn tested_side(left_column: bool, right_column: bool, left_constant: bool, right_constant: bool) -> Side {
    if left_column && !right_column && right_constant {
        Side::Left
    } else if right_column && !left_column && left_constant {
        Side::Right
    } else {
        Side::Neither
    }
}

/// Whether the counts of a page speak of the nulls of a column. A system column is filled in by the reader, so they do not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> reserved || recency))]
pub(super) fn counts_nulls(reserved: bool, recency: bool) -> bool { !reserved && !recency }

/// Whether the zone of the session moves a stored time against a constant that is an instant (`zoned`) or a reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (clock is Zoned && !zoned) || (clock is Local && zoned),
))]
pub(super) fn crosses_zone(clock: Clock, zoned: bool) -> bool {
    match clock {
        Clock::Zoned => !zoned,
        Clock::Local => zoned,
        Clock::Timeless => false,
    }
}

/// Whether a bound needs room for the offset of a zone: a date or time is compared across zones, and the session has an offset.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !dates || !crosses || utc))]
pub(super) fn needs_zone_room(dates: bool, crosses: bool, utc: bool) -> bool { dates && crosses && !utc }

/// Whether the lower bound of a page can stand above its least day: an older writer rounded days before the epoch up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !legacy || !dates || !before_epoch))]
pub(super) fn rounded_up(legacy: bool, dates: bool, before_epoch: bool) -> bool { legacy && dates && before_epoch }

/// Only binary elements of the erasure-unit column supply unit digests.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !units || !binary))]
pub(super) fn digest_element(units: bool, binary: bool) -> bool { units && binary }

/// A digest for another column cannot exclude a page using the erasure-unit summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures units ==> out == digest, !units ==> out is None,
))]
pub(super) fn unit_probe<T>(units: bool, digest: Option<T>) -> Option<T> {
    if units { digest } else { None }
}

/// Whether a summary may be of the column of a table, and not of a part of its value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> root == Some(false)))]
pub(super) fn may_be_root(root: Option<bool>) -> bool {
    match root { Some(root) => root, None => true }
}

/// Whether a summary says that a column holds no value: it is known to be of the column itself, and counts none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> root == Some(true) && count == Some(0i64)))]
pub(super) fn holds_nothing(root: Option<bool>, count: Option<i64>) -> bool {
    match (root, count) {
        (Some(root), Some(count)) => root && count == 0,
        _ => false,
    }
}

/// The bounds of a page after the times of one more event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        spans(out, held), spans(out, event),
        out.least_valid == least(held.least_valid, event.least_valid),
        out.greatest_valid == greatest(held.greatest_valid, event.greatest_valid),
        out.least_system == least(held.least_system, event.least_system),
        out.greatest_system == greatest(held.greatest_system, event.greatest_system),
))]
pub(super) fn widened(held: Times, event: Times) -> Times {
    Times {
        least_valid: if held.least_valid <= event.least_valid { held.least_valid } else { event.least_valid },
        greatest_valid: if held.greatest_valid >= event.greatest_valid { held.greatest_valid } else { event.greatest_valid },
        least_system: if held.least_system <= event.least_system { held.least_system } else { event.least_system },
        greatest_system: if held.greatest_system >= event.greatest_system { held.greatest_system } else { event.greatest_system },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        result matches Ok(truth) ==> out == Some(truth),
        result is Err ==> out is None,
))]
pub(super) fn known_truth<E>(result: Result<bool, E>) -> Option<bool> {
    match result {
        Ok(truth) => Some(truth),
        Err(_deferred) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordered && left && right,
))]
pub(super) fn constant_order(ordered: bool, left: bool, right: bool) -> bool {
    ordered && left && right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (first is Some && !ambiguous),
        !ambiguous ==> out == first,
))]
pub(super) fn unique<T>(first: Option<T>, ambiguous: bool) -> Option<T> {
    if ambiguous { None } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordering && other,
))]
pub(super) fn numeric_beside(ordering: bool, other: bool) -> bool {
    ordering && other
}

#[cfg(test)]
#[test]
fn only_a_pattern_without_wildcards_probes_equality() {
    assert!(matches!(like_probe(None), LikeProbe::Exact));
    assert!(matches!(like_probe(Some(b"")), LikeProbe::Unbounded));
    assert!(matches!(like_probe(Some(b"abc")), LikeProbe::Prefix(bytes) if bytes == b"abc"));
}

#[cfg(test)]
#[test]
fn ambiguity_and_deferred_errors_cannot_exclude_a_page() {
    assert!(unique(Some(1), true).is_none());
    assert_eq!(unique(Some(1), false), Some(1));
    assert!(leaves_rows(known_truth(Err(1))));
    assert!(!constant_order(true, true, false));
    assert!(numeric_beside(true, true));
    assert!(!numeric_beside(false, true));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (hit != Some(false)),
))]
pub(crate) fn bloom_admits(hit: Option<bool>) -> bool {
    match hit { Some(found) => found, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if uri { None } else { bytes },
))]
pub(crate) fn choice_bytes<T>(bytes: Option<T>, uri: bool) -> Option<T> {
    if uri { None } else { bytes }
}

#[cfg(test)]
#[test]
fn uri_choices_use_equality_and_missing_blooms_cannot_prune() {
    assert_eq!(choice_bytes(Some(b"path"), true), None);
    assert_eq!(choice_bytes(Some(b"path"), false), Some(b"path"));
    assert!(bloom_admits(None));
    assert!(bloom_admits(Some(true)));
    assert!(!bloom_admits(Some(false)));
}
