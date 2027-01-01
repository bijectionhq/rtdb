//! The protobuf fields of a transaction record, written and measured by one rule.
//! A measured length that no buffer can hold is `usize::MAX`, which the record encoder refuses.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A field's key: its tag above the three bits of its wire type.
pub(super) open spec fn key(tag: u32, wire: int) -> u64 {
    (8 * tag + wire) as u64
}

pub(super) open spec fn number(tag: u32, value: u64) -> Seq<u8> {
    varint::bytes(key(tag, 0)) + varint::bytes(value)
}

pub(super) open spec fn header(tag: u32, len: u64) -> Seq<u8> {
    varint::bytes(key(tag, 2)) + varint::bytes(len)
}

pub(super) open spec fn payload(tag: u32, value: Seq<u8>) -> Seq<u8> {
    header(tag, value.len() as u64) + value
}

/// The length of [`payload`] for a value of `len` bytes.
pub(super) open spec fn payload_size(tag: u32, len: usize) -> int {
    header(tag, len as u64).len() + len
}

pub(super) open spec fn zone_size(zone: Option<usize>) -> int {
    match zone { Some(len) => payload_size(3, len), None => 0 }
}

pub(super) open spec fn capped(size: int) -> int {
    if size > usize::MAX { usize::MAX as int } else { size }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == number(tag, value).len(), out <= 20,
))]
pub(super) fn number_len(tag: u32, value: u64) -> usize {
    varint::encoded_len(tag as u64 * 8) + varint::encoded_len(value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + number(tag, value),
))]
pub(super) fn write_number(tag: u32, value: u64, out: &mut Vec<u8>) {
    varint::append(out, tag as u64 * 8);
    varint::append(out, value);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + number(tag, value)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == number(tag, varint::encoded_signed(value)).len(), out <= 20,
))]
pub(super) fn signed_len(tag: u32, value: i64) -> usize {
    number_len(tag, varint::zigzag(value))
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + number(tag, varint::encoded_signed(value)),
))]
pub(super) fn write_signed(tag: u32, value: i64, out: &mut Vec<u8>) {
    write_number(tag, varint::zigzag(value), out);
}

/// The length of a length-delimited field that holds `len` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(payload_size(tag, len)),
))]
pub(super) fn payload_len(tag: u32, len: usize) -> usize {
    (varint::encoded_len(tag as u64 * 8 + 2) + varint::encoded_len(len as u64)).saturating_add(len)
}

/// Opens a length-delimited field whose `len` bytes the caller writes next.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + header(tag, len as u64),
))]
pub(super) fn write_header(tag: u32, len: usize, out: &mut Vec<u8>) {
    varint::append(out, tag as u64 * 8 + 2);
    varint::append(out, len as u64);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + header(tag, len as u64)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + payload(tag, value@),
))]
pub(super) fn write_payload(tag: u32, value: &[u8], out: &mut Vec<u8>) {
    write_header(tag, value.len(), out);
    out.extend_from_slice(value);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + payload(tag, value@)); }
}

/// The length of a map entry: its name in field 1 and its value in field 2.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(payload_size(1, name) + payload_size(2, value)),
))]
pub(super) fn entry_len(name: usize, value: usize) -> usize {
    payload_len(1, name).saturating_add(payload_len(2, value))
}

/// Add one length-delimited entry to a struct body, including its field header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(prefix + payload_size(1, entry)),
))]
pub(super) fn extend_fields_len(prefix: usize, entry: usize) -> usize {
    prefix.saturating_add(payload_len(1, entry))
}

/// The length of a timestamp's body. Only a zoned timestamp has a third field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(number(1, varint::encoded_signed(value)).len() + number(2, unit).len() + zone_size(zone)),
))]
pub(super) fn timestamp_len(value: i64, unit: u64, zone: Option<usize>) -> usize {
    let fixed = signed_len(1, value) + number_len(2, unit);
    match zone {
        Some(len) => fixed.saturating_add(payload_len(3, len)),
        None => fixed,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use prost::encoding;

    #[test]
    fn every_field_is_written_as_prost_writes_it_and_measured_as_written() {
        for tag in [1, 15, 16, 35, 2048] {
            for value in [0, 1, -1, 63, -64, 64, i64::MAX, i64::MIN] {
                let (mut ours, mut theirs) = (Vec::new(), Vec::new());
                write_signed(tag, value, &mut ours);
                encoding::sint64::encode(tag, &value, &mut theirs);
                assert_eq!(ours, theirs);
                assert_eq!(signed_len(tag, value), ours.len());
            }
            for value in [0, 127, 128, u64::MAX] {
                let (mut ours, mut theirs) = (Vec::new(), Vec::new());
                write_number(tag, value, &mut ours);
                encoding::uint64::encode(tag, &value, &mut theirs);
                assert_eq!(ours, theirs);
                assert_eq!(number_len(tag, value), ours.len());
            }
            for len in [0, 1, 127, 128, 20_000] {
                let value = vec![7u8; len];
                let (mut ours, mut theirs) = (Vec::new(), Vec::new());
                write_payload(tag, &value, &mut ours);
                encoding::bytes::encode(tag, &value, &mut theirs);
                assert_eq!(ours, theirs);
                assert_eq!(payload_len(tag, len), ours.len());
            }
        }
    }

    #[test]
    fn a_length_that_no_buffer_holds_saturates() {
        assert_eq!(payload_len(1, usize::MAX), usize::MAX);
        assert_eq!(entry_len(usize::MAX - 12, 1), usize::MAX);
        assert_eq!(timestamp_len(0, 0, Some(usize::MAX)), usize::MAX);
    }

    #[test]
    fn a_zone_adds_its_own_field() {
        assert_eq!(timestamp_len(0, 1, None), 4);
        assert_eq!(timestamp_len(0, 1, Some(3)), 9);
        assert_eq!(entry_len(2, 200), 4 + 203);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(payload_size(4, capped(payload_size(1, body)) as usize)),
))]
pub(super) fn put_field_len(body: usize) -> usize {
    payload_len(4, payload_len(1, body))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(payload_size(1, capped(payload_size(16, size)) as usize)),
))]
pub(super) fn binary_item_len(size: usize) -> usize {
    payload_len(1, payload_len(16, size))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(payload_size(1, table) + payload_size(2, valid) + payload_size(3, fields)),
))]
pub(super) fn put_body_len(table: usize, valid: usize, fields: usize) -> usize {
    payload_len(1, table).saturating_add(payload_len(2, valid)).saturating_add(payload_len(3, fields))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remaining == 0,
))]
pub(super) fn consumed_effects(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(fingerprint || receipt),
))]
pub(super) fn clean_tail(fingerprint: bool, receipt: bool) -> bool {
    !fingerprint && !receipt
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present && declared,
))]
pub(super) fn reserved_refusal(present: bool, declared: bool) -> bool {
    present && declared
}

/// Whether a buffer of `capacity` bytes that holds `used` takes `size` more without growing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> used + size <= capacity,
))]
pub(super) fn chunk_holds(used: usize, capacity: usize, size: usize) -> bool {
    used <= capacity && size <= capacity - used
}

/// The size of a digested record. One that no buffer could hold is refused, as its encoding is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if head + tail <= isize::MAX { Some((head + tail) as usize) } else { None },
))]
pub(super) fn record_size(head: usize, tail: usize) -> Option<usize> {
    let size = head as u128 + tail as u128;
    if size <= isize::MAX as u128 { Some(size as usize) } else { None }
}

/// A digest stands for a record only where it took every measured byte and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> emitted == expected,
))]
pub(super) fn whole_record(emitted: usize, expected: usize) -> bool {
    emitted == expected
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod record_tests {
    use super::*;

    #[test]
    fn a_digest_chunk_never_grows_and_a_short_record_is_refused() {
        assert!(chunk_holds(90, 96, 6));
        assert!(!chunk_holds(90, 96, 7));
        assert!(!chunk_holds(96, 96, usize::MAX));
        assert_eq!(record_size(1, isize::MAX as usize - 1), Some(isize::MAX as usize));
        assert_eq!(record_size(1, isize::MAX as usize), None);
        assert_eq!(record_size(usize::MAX, usize::MAX), None);
        assert!(whole_record(7, 7));
        assert!(!whole_record(6, 7));
        assert!(!whole_record(8, 7));
    }

    #[test]
    fn nested_fields_cross_varint_boundaries_and_saturate() {
        assert_eq!(extend_fields_len(7, 127), 136);
        assert_eq!(extend_fields_len(7, 128), 138);
        assert_eq!(extend_fields_len(usize::MAX - 1, 0), usize::MAX);
        assert_eq!(extend_fields_len(0, usize::MAX), usize::MAX);
        for size in [0, 124, 125, 126, 127, 128, 16383] {
            let mut item = Vec::new();
            write_payload(16, &vec![0; size], &mut item);
            assert_eq!(binary_item_len(size), payload_len(1, item.len()));
            assert_eq!(put_field_len(size), payload_len(4, payload_len(1, size)));
        }
        assert_eq!(put_body_len(0, 0, 0), 6);
        assert_eq!(put_body_len(1, usize::MAX, 1), usize::MAX);
        assert_eq!(put_field_len(usize::MAX), usize::MAX);
        assert_eq!(binary_item_len(usize::MAX), usize::MAX);
    }

    #[test]
    fn a_tail_may_not_repeat_either_leading_field() {
        assert!(clean_tail(false, false));
        assert!(!clean_tail(false, true));
        assert!(!clean_tail(true, false));
        assert!(!consumed_effects(1));
        assert!(!reserved_refusal(false, true));
    }
}
