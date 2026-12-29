//! How a record goes into one log payload, and what a released position is.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a record can be carried by one payload.
pub(super) enum Carriage {
    /// It fits as it is.
    Whole,
    /// It fits only where compression makes it small enough.
    Compressed,
    /// It is longer than any record that a reader decodes.
    Never,
}

/// `stored` is the room of a payload, and `decoded` that of a record before compression.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Whole <==> length <= stored,
    out is Never <==> length > stored && length > decoded,
    out is Compressed <==> stored < length <= decoded,
))]
pub(super) fn carriage(length: usize, stored: usize, decoded: usize) -> Carriage {
    if length <= stored {
        Carriage::Whole
    } else if length > decoded {
        Carriage::Never
    } else {
        Carriage::Compressed
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if beside <= limit { limit - beside } else { 0 }))]
pub(super) fn remaining_bytes(limit: usize, beside: usize) -> usize {
    if beside < limit { limit - beside } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes >= limit / 2))]
pub(super) fn try_compression(bytes: usize, limit: usize) -> bool {
    bytes >= limit / 2
}

/// Whether an installed root that covers `through` lets the record at `at` go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < at <= through))]
pub(super) fn released(at: u64, through: u64) -> bool {
    at != 0 && at <= through
}

/// The keeper charges at least one byte even for an empty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if len == 0 { 1 } else { len as u64 }))]
pub(super) fn retained_charge(len: usize) -> u64 {
    if len == 0 { 1 } else { len as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (lower <= upper),
))]
pub(super) fn ordered_window(lower: i64, upper: i64) -> bool {
    upper >= lower
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_database && 0 < at <= through),
))]
pub(super) fn releases_record(same_database: bool, at: u64, through: u64) -> bool {
    same_database && released(at, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bytes <= room),
))]
pub(super) fn within_room(bytes: usize, room: usize) -> bool {
    bytes <= room
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (record == logged),
))]
pub(super) fn writer_matches(record: u64, logged: u64) -> bool {
    record == logged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if frame { Some(frame_kind) } else if record { Some(record_kind) } else { None },
))]
pub(super) fn extension_kind<T>(frame: bool, record: bool, frame_kind: T, record_kind: T) -> Option<T> {
    if frame { Some(frame_kind) } else if record { Some(record_kind) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (derived == Some(logged)),
))]
pub(super) fn placed_at(derived: Option<u64>, logged: u64) -> bool {
    match derived { Some(at) => at == logged, None => false }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn exact_bounds_and_writer_identity_are_required() {
        assert!(ordered_window(-1, -1) && !ordered_window(1, -1));
        assert!(within_room(4, 4) && !within_room(5, 4));
        assert!(placed_at(Some(4), 4) && !placed_at(None, 4));
        assert!(!writer_matches(3, 4));
        assert!(!releases_record(false, 1, 1));
        assert_eq!(extension_kind(true, true, 1, 2), Some(1));
        assert_eq!(extension_kind(false, true, 1, 2), Some(2));
        assert_eq!(extension_kind(false, false, 1, 2), None);
    }

    #[test]
    fn a_root_releases_what_it_covers_and_nothing_above() {
        assert!(released(1, 1) && released(3, 4));
        assert!(!released(0, 4) && !released(5, 4));
        assert_eq!((retained_charge(0), retained_charge(7)), (1, 7));
    }
}
