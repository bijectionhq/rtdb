//! How a record goes into one log payload, and what a released position is.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == through, out.1 == lower, out.2 == upper,
))]
pub(super) fn witness_row(through: u64, lower: i64, upper: i64) -> (u64, i64, i64) {
    (through, lower, upper)
}

pub(super) enum CoordinateReader<T> {
    RejectIdle,
    Protected(T),
    Header,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        CoordinateReader::RejectIdle => idle,
        CoordinateReader::Header => !idle && protection == None,
        CoordinateReader::Protected(reader) => !idle && protection == Some(reader),
    },
))]
pub(super) fn coordinate_reader<T>(idle: bool, protection: Option<T>) -> CoordinateReader<T> {
    if idle {
        CoordinateReader::RejectIdle
    } else {
        match protection {
            Some(reader) => CoordinateReader::Protected(reader),
            None => CoordinateReader::Header,
        }
    }
}

/// How a record can be carried by one payload.
pub(super) enum Carriage {
    /// It fits as it is.
    Whole,
    /// It fits only where compression makes it small enough.
    Compressed(usize),
    /// It is longer than any record that a reader decodes.
    Never(usize),
}

/// `stored` is the room of a payload, and `decoded` that of a record before compression.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Carriage::Whole => length <= stored,
        Carriage::Never(room) => length > stored && length > decoded && room == decoded,
        Carriage::Compressed(room) => stored < length <= decoded && room == stored,
    },
))]
pub(super) fn carriage(length: usize, stored: usize, decoded: usize) -> Carriage {
    if length <= stored {
        Carriage::Whole
    } else if length > decoded {
        Carriage::Never(decoded)
    } else {
        Carriage::Compressed(stored)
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

/// The room carried by a refusal or compression request excludes adjacent fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Carriage::Whole => length == 0 || length + beside <= stored,
        Carriage::Never(room) => length > 0 && length + beside > stored && length + beside > decoded
            && room == (if beside <= decoded { decoded - beside } else { 0 }),
        Carriage::Compressed(room) => length > 0 && stored < length + beside <= decoded
            && room == (if beside <= stored { stored - beside } else { 0 }),
    },
))]
pub(super) fn record_plan(length: usize, beside: usize, stored: usize, decoded: usize) -> Carriage {
    carriage(length, remaining_bytes(stored, beside), remaining_bytes(decoded, beside))
}

pub(super) enum PayloadPlan {
    Reject,
    Plain,
    TryCompression,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reject <==> bytes > decoded,
    out is Plain <==> bytes <= decoded && bytes < payload / 2,
    out is TryCompression <==> bytes <= decoded && bytes >= payload / 2,
))]
pub(super) fn payload_plan(bytes: usize, payload: usize, decoded: usize) -> PayloadPlan {
    if !within_room(bytes, decoded) {
        PayloadPlan::Reject
    } else if try_compression(bytes, payload) {
        PayloadPlan::TryCompression
    } else {
        PayloadPlan::Plain
    }
}

/// Whether an installed root that covers `through` lets the record at `at` go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < at <= through))]
pub(super) fn released(at: u64, through: u64) -> bool {
    at != 0 && at <= through
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: record_charge = RTDB.Writer.RecordCharge.retained
pub open spec fn retained(len: nat) -> nat { if len == 0 { 1 } else { len } }
}

/// The keeper charges at least one byte even for an empty payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out > 0, out == retained(len as nat)))]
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
    fn adjacent_fields_reduce_both_record_limits() {
        assert!(matches!(record_plan(3, 1, 4, 8), Carriage::Whole));
        assert!(matches!(record_plan(7, 1, 4, 8), Carriage::Compressed(3)));
        assert!(matches!(record_plan(8, 1, 4, 8), Carriage::Never(7)));
        assert!(matches!(record_plan(1, 5, 4, 8), Carriage::Compressed(0)));
        assert!(matches!(record_plan(0, usize::MAX, 4, 8), Carriage::Whole));
        assert!(matches!(record_plan(1, usize::MAX, 4, 8), Carriage::Never(0)));
    }

    #[test]
    fn decoded_limit_preempts_compression() {
        assert!(matches!(payload_plan(3, 8, 9), PayloadPlan::Plain));
        assert!(matches!(payload_plan(4, 8, 9), PayloadPlan::TryCompression));
        assert!(matches!(payload_plan(9, 8, 9), PayloadPlan::TryCompression));
        assert!(matches!(payload_plan(10, 8, 9), PayloadPlan::Reject));
    }

    #[test]
    fn witness_fields_keep_their_wire_positions() {
        assert_eq!(witness_row(u64::MAX, i64::MIN, i64::MAX), (u64::MAX, i64::MIN, i64::MAX));
    }

    #[test]
    fn idle_evidence_preempts_both_coordinate_readers() {
        assert!(matches!(coordinate_reader(true, Some(7)), CoordinateReader::RejectIdle));
        assert!(matches!(coordinate_reader(true, None::<u8>), CoordinateReader::RejectIdle));
        assert!(matches!(coordinate_reader(false, Some(7)), CoordinateReader::Protected(7)));
        assert!(matches!(coordinate_reader(false, None::<u8>), CoordinateReader::Header));
    }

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
