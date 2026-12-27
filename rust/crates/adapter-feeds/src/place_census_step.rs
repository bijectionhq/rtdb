//! Words consumed by the hosted census stamp, before big-endian serialization.
#![allow(unexpected_cfgs)]

use super::hosted;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: place_census = RTDB.Read.PlaceCensus.dataTag
pub(super) open spec fn object_tag(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

// lean-link: place_census = RTDB.Read.PlaceCensus.timeWord
pub(super) open spec fn stamp_time(time: i64) -> u64 {
    time as u64
}

pub(super) open spec fn joined(position: u64, system: u64) -> u128 {
    ((position as u128) << 64) | (system as u128)
}

pub(super) open spec fn optional_time(valid: Option<i64>) -> Option<u64> {
    match valid { None => None, Some(time) => Some(stamp_time(time)) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length))]
pub(super) fn length_word(length: usize) -> u64 {
    length as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == object_tag(present)))]
pub(super) fn data_tag(present: bool) -> u8 {
    if present { 1u8 } else { 0u8 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stamp_time(time)))]
fn time_word(time: i64) -> u64 {
    time as u64
}

/// Big-endian serialization of this word puts the position before the system time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(position, system)))]
fn join_words(position: u64, system: u64) -> u128 {
    ((position as u128) << 64) | (system as u128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(position, stamp_time(system))))]
fn cap_head(position: u64, system: i64) -> u128 {
    join_words(position, time_word(system))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == optional_time(valid)))]
fn valid_word(valid: Option<i64>) -> Option<u64> {
    match valid {
        Some(time) => Some(time_word(time)),
        None => None,
    }
}

/// One tag determines whether the following stamp has zero, two or three words.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match cap {
        None => (hosted::cap_tag_spec(None), None),
        Some((position, system, valid)) => (
            hosted::cap_tag_spec(Some(valid is Some)),
            Some((joined(position, stamp_time(system)), optional_time(valid))),
        ),
    },
))]
pub(super) fn cap_fields(cap: Option<(u64, i64, Option<i64>)>) -> (u8, Option<(u128, Option<u64>)>) {
    match cap {
        None => (hosted::cap_tag(None), None),
        Some((position, system, valid)) => {
            let tail = valid_word(valid);
            let tag = hosted::cap_tag(Some(tail.is_some()));
            (tag, Some((cap_head(position, system), tail)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_stamp_preserves_position_then_signed_times_in_big_endian_order() {
        assert_eq!(cap_fields(None), (0, None));
        assert_eq!(cap_fields(Some((0, 0, None))), (1, Some((0, None))));
        let position = u64::MAX - 1;
        let (tag, fields) = cap_fields(Some((position, i64::MIN, Some(-1))));
        let (head, valid) = fields.unwrap();
        assert_eq!(tag, 2);
        let bytes = head.to_be_bytes();
        assert_eq!(bytes[..8], position.to_be_bytes());
        assert_eq!(bytes[8..], i64::MIN.to_be_bytes());
        assert_eq!(valid.unwrap().to_be_bytes(), (-1i64).to_be_bytes());
        assert_eq!((data_tag(false), data_tag(true)), (0, 1));
    }
}
