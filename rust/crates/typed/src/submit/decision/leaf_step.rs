//! Decision leaves preserve every byte, including the sign of zero and NaN payloads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use vstd::bytes::{spec_u32_from_le_bytes, spec_u64_from_le_bytes};

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn appended<K, V>(fields: Seq<(K, V)>, name: K, value: V) -> Seq<(K, V)> {
    fields.push((name, value))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
pub(super) fn utf8(bytes: &[u8]) -> &[u8] {
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == key@))]
pub(super) fn row_bytes(key: &[u8]) -> &[u8] {
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == id@))]
pub(super) fn event_bytes(id: &[u8; 16]) -> &[u8; 16] {
    id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spec_u32_from_le_bytes(bytes@)))]
pub(super) fn single_word(bytes: [u8; 4]) -> u32 {
    u32::from_le_bytes(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spec_u64_from_le_bytes(bytes@)))]
pub(super) fn double_word(bytes: [u8; 8]) -> u64 {
    u64::from_le_bytes(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value != 0,
    ensures out == value, out != 0,
))]
pub(super) fn raised_word(value: u64) -> u64 {
    value
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(entries)@ == old(entries)@.push(entry),
))]
pub(super) fn append_entry<T>(entries: &mut Vec<T>, entry: T) {
    entries.push(entry);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(fields)@ == appended(old(fields)@, name, value),
))]
pub(super) fn append_field<'a, K, V>(fields: &mut Vec<(&'a K, &'a V)>, name: &'a K, value: &'a V) {
    append_entry(fields, (name, value));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn signed_zero_and_nan_payloads_survive_the_word_conversion() {
    for bits in [0u64, 1 << 63, 0x7ff8_0000_0000_0001, 0xffff_ffff_ffff_ffff] {
        assert_eq!(double_word(f64::from_bits(bits).to_le_bytes()), bits);
    }
    for bits in [0u32, 1 << 31, 0x7fc0_0001, 0xffff_ffff] {
        assert_eq!(single_word(f32::from_bits(bits).to_le_bytes()), bits);
    }
}
