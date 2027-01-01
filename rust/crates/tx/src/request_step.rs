//! Canonical erasure parts and receipt framing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub closed spec fn encoded_part(part: u64) -> Option<u64> {
    if part == 0 { None } else { Some(part) }
}

pub open spec fn suffix(part: Option<u64>) -> int {
    if part is Some { 8 } else { 0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == encoded_part(part),
))]
pub(crate) fn resolution_part(part: u64) -> Option<u64> {
    if part != 0 { Some(part) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == payload@ + field@,
))]
pub(crate) fn append(payload: Vec<u8>, field: &[u8]) -> Vec<u8> {
    let mut result = payload;
    result.extend_from_slice(field);
    result
}

/// The retry slot includes only the coordinates, even when a smaller budget is retried.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        part is None ==> out@ == prefix@ + member@ + issuer@ + position@,
        part matches Some(number) ==> out@ == prefix@ + member@ + issuer@ + position@ + number@,
        out@.len() == prefix@.len() + if part is Some { 48int } else { 40int },
))]
pub(crate) fn resolution_payload(
    prefix: Vec<u8>, member: &[u8; 16], issuer: &[u8; 16], position: [u8; 8], part: Option<[u8; 8]>,
) -> Vec<u8> {
    let own = append(prefix, member);
    let source = append(own, issuer);
    let erase = append(source, &position);
    match part {
        None => erase,
        Some(number) => append(erase, &number),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == suffix(part),
))]
pub(crate) fn resolution_suffix(part: Option<u64>) -> usize {
    if part.is_some() { 8 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb/v1/family-erase-receipt\0"@,
))]
pub(crate) fn receipt_domain() -> &'static str {
    "rtdb/v1/family-erase-receipt\0"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb/family-erase/v1\0"@,
))]
pub(crate) fn fingerprint_domain() -> &'static str {
    "rtdb/family-erase/v1\0"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "family-erase\0"@,
))]
pub(crate) fn key_prefix() -> &'static str {
    "family-erase\0"
}
