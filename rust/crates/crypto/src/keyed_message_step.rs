//! Length fields, range assembly and the fixed parts of a digest prefix.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_tag(length: u64) -> bool {
    length as int + 1 <= u64::MAX
}

pub open spec fn with_end(prefix: Seq<u8>, end: Seq<u8>) -> Seq<u8> {
    prefix + end
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == part@.len(),
))]
pub(crate) fn part_length(part: &[u8]) -> u64 {
    part.len() as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_tag(length),
))]
pub(crate) fn tag_fits(length: u64) -> bool {
    length < u64::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == tag,
))]
pub(crate) fn tag_byte(tag: u8) -> [u8; 1] {
    [tag]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == length@,
))]
pub(crate) fn range_header(length: &[u8; 8]) -> Vec<u8> {
    let mut header = Vec::new();
    header.extend_from_slice(length);
    header
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == with_end(prefix@, end@),
))]
pub(crate) fn finish_range(prefix: Vec<u8>, end: &[u8]) -> Vec<u8> {
    let mut payload = prefix;
    payload.extend_from_slice(end);
    payload
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == digest@[0], out@[1] == digest@[1],
))]
pub(crate) fn leading_pair(digest: &[u8; 32]) -> [u8; 2] {
    [digest[0], digest[1]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == digest@[4], out@[1] == digest@[5], out@[2] == digest@[6], out@[3] == digest@[7],
))]
pub(crate) fn second_word(digest: &[u8; 32]) -> [u8; 4] {
    [digest[4], digest[5], digest[6], digest[7]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == digest@[8], out@[1] == digest@[9], out@[2] == digest@[10], out@[3] == digest@[11],
))]
pub(crate) fn third_word(digest: &[u8; 32]) -> [u8; 4] {
    [digest[8], digest[9], digest[10], digest[11]]
}
