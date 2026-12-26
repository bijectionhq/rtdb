//! Whole-place range checks, owned row keys and canonical selector framing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::key;
use crate::{big_endian, lex};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same_end(expected: Option<&[u8]>, given: Option<&[u8]>) -> bool {
    match (expected, given) {
        (None, None) => true,
        (Some(a), Some(b)) => a@ == b@,
        (None, Some(_)) | (Some(_), None) => false,
    }
}

pub open spec fn tag(family: bool) -> u8 { if family { 1 } else { 0 } }

pub open spec fn framed(value: Seq<u8>) -> Seq<u8> {
    big_endian::bytes(value.len() as u64) + value
}

pub open spec fn header(count: Option<usize>) -> Seq<u8> {
    match count {
        Some(n) => seq![tag(false)] + big_endian::bytes(n as u64),
        None => seq![tag(true)],
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == key::row_key_spec(place@, id@),
))]
pub(super) fn owned_key(place: &[u8], id: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    key::row_key_into(place, id, &mut bytes);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(super) fn has_ranges(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id_len == 0,
))]
pub(super) fn starts_at_place(id_len: usize) -> bool {
    id_len == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_end(expected, given),
))]
pub(super) fn ends_at_successor(expected: Option<&[u8]>, given: Option<&[u8]>) -> bool {
    match (expected, given) {
        (None, None) => true,
        (Some(a), Some(b)) => matches!(lex::compare(a, b), Ordering::Equal),
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> prefix@ == family@,
))]
pub(super) fn same_family(prefix: &[u8], family: &[u8]) -> bool {
    matches!(lex::compare(prefix, family), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag(family),
))]
pub(super) fn selector_tag(family: bool) -> u8 {
    if family { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@ + big_endian::bytes(count as u64),
))]
pub(super) fn append_count(bytes: &mut Vec<u8>, count: usize) {
    bytes.extend_from_slice(&big_endian::encode(count as u64));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == header(count),
))]
pub(super) fn digest_header(count: Option<usize>) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.push(selector_tag(count.is_none()));
    if let Some(n) = count {
        append_count(&mut bytes, n);
    }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@ + framed(value@),
))]
pub(super) fn append_field(bytes: &mut Vec<u8>, value: &[u8]) {
    append_count(bytes, value.len());
    bytes.extend_from_slice(value);
}
