//! Internal resolution framing, member identity and retry eligibility.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::lex;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(domain: Seq<u8>, message: Seq<u8>) -> Seq<u8> {
    domain + message
}

pub open spec fn recognized(namespace: Option<[u8; 32]>, expected: [u8; 32]) -> bool {
    match namespace { None => false, Some(bytes) => bytes@ == expected@ }
}

pub open spec fn replay<T>(same: bool, receipt: T) -> Option<T> {
    if same { Some(receipt) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left@ == right@,
))]
pub(super) fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    matches!(lex::compare(left, right), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> member@ == database@,
))]
pub(super) fn names_member(member: &[u8; 16], database: &[u8; 16]) -> bool {
    same_bytes(member, database)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recognized(namespace, expected),
))]
pub(super) fn in_namespace(namespace: Option<[u8; 32]>, expected: [u8; 32]) -> bool {
    match namespace {
        Some(bytes) => same_bytes(&bytes, &expected),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> validation is Ok,
))]
pub(super) fn admitted<E>(validation: Result<(), E>) -> bool {
    matches!(validation, Ok(()))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replay(same, receipt),
))]
pub(super) fn replay_receipt<T>(same: bool, receipt: T) -> Option<T> {
    if !same { None } else { Some(receipt) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if domain + message <= usize::MAX { domain + message } else { usize::MAX as int },
))]
pub(super) fn payload_size(domain: usize, message: usize) -> usize {
    if message > usize::MAX - domain { usize::MAX } else { domain + message }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == domain@,
))]
pub(super) fn request_prefix(domain: &[u8], message_len: usize) -> Vec<u8> {
    let mut request = Vec::with_capacity(payload_size(domain.len(), message_len));
    request.extend_from_slice(domain);
    request
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == tagged(domain@, message@),
))]
pub(super) fn request_payload(domain: &[u8], message: &[u8]) -> Vec<u8> {
    let mut request = request_prefix(domain, message.len());
    request.extend_from_slice(message);
    request
}
