//! Range bounds and owned composite row keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::key;
use rtdb_scalar::lex;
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
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == key::row_key_spec(prefix@, id@),
))]
pub(super) fn owned_key(prefix: &[u8], id: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    key::row_key_into(prefix, id, &mut bytes);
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
pub(super) fn starts_at_prefix(id_len: usize) -> bool {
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
