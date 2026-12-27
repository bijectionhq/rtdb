//! A stored restore mark has two strictly ordered endpoints. Ascending
//! order carries no cap instant. Descending order is followed by the
//! signed instant. No separate presence byte is required.

#![allow(unexpected_cfgs)]

use crate::lineage::RestoreMark;
use rtdb_value::{big_endian as word, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn canonical(mark: RestoreMark) -> bool {
    mark.position < mark.at && (mark.position != 0 || mark.cap.0 == i64::MIN)
}

#[verifier::opaque]
pub open spec fn frame(mark: RestoreMark) -> Seq<u8> {
    if mark.cap.0 == i64::MIN {
        word::bytes(mark.position) + word::bytes(mark.at)
    } else {
        word::bytes(mark.at) + word::bytes(mark.position) + word::bytes(mark.cap.0 as u64)
    }
}

#[verifier::opaque]
pub open spec fn first(raw: Seq<u8>) -> Option<(RestoreMark, Seq<u8>)> {
    if raw.len() < 16 {
        None
    } else {
        let a = word::value(raw);
        let b = word::value(raw.skip(8));
        if a < b {
            Some((RestoreMark { position: a, at: b, cap: Timestamp(i64::MIN) }, raw.skip(16)))
        } else if a == b || b == 0 || raw.len() < 24 {
            None
        } else {
            let t = word::value(raw.skip(16)) as i64;
            if t == i64::MIN { None } else {
                Some((RestoreMark { position: b, at: a, cap: Timestamp(t) }, raw.skip(24)))
            }
        }
    }
}

pub proof fn recover(mark: RestoreMark, rest: Seq<u8>)
    requires canonical(mark),
    ensures
        first(frame(mark) + rest) == Some((mark, rest)),
        frame(mark).len() == if mark.cap.0 == i64::MIN { 16int } else { 24int },
{
    reveal(frame);
    reveal(first);
    word::value_bytes(mark.position);
    word::value_bytes(mark.at);
    let raw = frame(mark) + rest;
    if mark.cap.0 == i64::MIN {
        assert(raw.take(8) =~= word::bytes(mark.position));
        assert(raw.skip(8).take(8) =~= word::bytes(mark.at));
        assert(raw.skip(16) =~= rest);
    } else {
        let t = mark.cap.0;
        word::value_bytes(t as u64);
        assert(t as u64 as i64 == t) by (bit_vector);
        assert(raw.take(8) =~= word::bytes(mark.at));
        assert(raw.skip(8).take(8) =~= word::bytes(mark.position));
        assert(raw.skip(16).take(8) =~= word::bytes(t as u64));
        assert(raw.skip(24) =~= rest);
    }
}
}

/// Append one ordered marker. Invalid input leaves the destination unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == canonical(mark),
        out ==> final(bytes)@ == old(bytes)@ + frame(mark),
        !out ==> final(bytes)@ == old(bytes)@,
))]
pub fn append(bytes: &mut Vec<u8>, mark: RestoreMark) -> bool {
    if !mark.span().valid() { return false; }
    if let Some(time) = mark.cap_time_micros() {
        bytes.extend_from_slice(&word::encode(mark.at));
        bytes.extend_from_slice(&word::encode(mark.position));
        bytes.extend_from_slice(&word::encode(time as u64));
    } else {
        if mark.cap.0 != i64::MIN { return false; }
        bytes.extend_from_slice(&word::encode(mark.position));
        bytes.extend_from_slice(&word::encode(mark.at));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(frame);
        assert(bytes@ =~= old(bytes)@ + frame(mark));
    }
    true
}

/// Read exactly one complete marker and return any remaining bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> first(raw@) is Some,
        out matches Some((mark, tail)) ==> first(raw@) == Some((mark, tail@))
            && canonical(mark) && raw@ == frame(mark) + tail@,
))]
pub fn split(raw: &[u8]) -> Option<(RestoreMark, &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(frame); reveal(first); }
    let (a, rest) = word::split(raw)?;
    let (b, tail) = word::split(rest)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(tail@ =~= raw@.skip(16)); }
    if a < b {
        let mark = RestoreMark { position: a, at: b, cap: Timestamp(i64::MIN) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(raw@ =~= frame(mark) + tail@); }
        return Some((mark, tail));
    }
    if a == b || b == 0 { return None; }
    let (time, tail) = word::split(tail)?;
    if time as i64 == i64::MIN { return None; }
    let mark = RestoreMark { position: b, at: a, cap: Timestamp(time as i64) };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(time as i64 as u64 == time) by (bit_vector);
        assert(tail@ =~= raw@.skip(24));
        assert(raw@ =~= frame(mark) + tail@);
    }
    Some((mark, tail))
}

/// Whether an optional restore predecessor marker is absent or strictly nonzero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match marker { Some(v) => v != 0, None => true },
))]
pub fn nonzero_predecessor_marker(marker: Option<u64>) -> bool {
    match marker {
        Some(v) => v != 0,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_restore_times_follow_only_descending_endpoint_words() {
        let first = RestoreMark { position: 0, at: 4, cap: Timestamp(i64::MIN) };
        let second = RestoreMark { position: 5, at: 8, cap: Timestamp(-3) };
        let mut bytes = Vec::new();
        assert!(append(&mut bytes, first));
        assert!(append(&mut bytes, second));
        assert_eq!(bytes.len(), 40);
        let (a, rest) = split(&bytes).unwrap();
        assert_eq!((a, rest.len()), (first, 24));
        assert_eq!(&rest[..8], &8u64.to_be_bytes());
        assert_eq!(split(rest), Some((second, &[][..])));
        for n in 0..24 { assert_eq!(split(&rest[..n]), None); }
        bytes[32..].copy_from_slice(&i64::MIN.to_be_bytes());
        assert_eq!(split(&bytes[16..]), None);
        bytes[32..].copy_from_slice(&0i64.to_be_bytes());
        bytes[24..32].copy_from_slice(&0u64.to_be_bytes());
        assert_eq!(split(&bytes[16..]), None);
        assert_eq!(split(&[0; 16]), None);
    }
}
