//! Proof payload admission and the bounded walk over a commit path's links.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum LinkStep {
    Read,
    Full,
    Done,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn matching_payload(actual: u32, expected: u32, size: usize) -> bool {
    actual == expected && size > 0
}

pub(super) open spec fn next_link(remaining: usize, count: usize, limit: usize) -> LinkStep {
    if remaining == 0 {
        LinkStep::Done
    } else if count < limit {
        LinkStep::Read
    } else {
        LinkStep::Full
    }
}

pub(super) open spec fn evidenced(successor: usize, votes: usize, links: usize) -> bool {
    successor > 0 || votes > 0 || links > 0
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == matching_payload(actual, expected, size),
))]
pub(super) fn payload_matches(actual: u32, expected: u32, size: usize) -> bool {
    actual == expected && size != 0
}

/// Even an empty field needs its eight-byte length before the reader can take it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (actual == expected && 8 * count <= size),
))]
pub(super) fn field_headers_fit(actual: u32, expected: u32, count: usize, size: usize) -> bool {
    actual == expected && count <= size / 8
}

/// Proto3 omits defaults independently. Keep the whole payload and widen the kind without truncation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (if kind == 0 { None } else { Some(kind as u64) }),
    out.1 == (if bytes@.len() == 0 { None } else { Some(bytes) }),
))]
pub(super) fn envelope_fields(kind: u32, bytes: &[u8]) -> (Option<u64>, Option<&[u8]>) {
    let purpose = if kind != 0 { Some(u64::from(kind)) } else { None };
    let payload = if bytes.is_empty() { None } else { Some(bytes) };
    (purpose, payload)
}

/// Proto3 omits a zero kind. Compare the entire varint before accepting the payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (present == (actual != 0) && actual == expected && size > 0 && trailing == 0),
))]
pub(super) fn envelope_step(present: bool, actual: u64, expected: u32, size: usize, trailing: usize) -> bool {
    present == (actual != 0) && actual == expected as u64 && size != 0 && trailing == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next_link(remaining, count, limit),
))]
pub(super) fn link_step(remaining: usize, count: usize, limit: usize) -> LinkStep {
    if remaining == 0 {
        LinkStep::Done
    } else if count >= limit {
        LinkStep::Full
    } else {
        LinkStep::Read
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == evidenced(successor, votes, links),
))]
pub(super) fn has_evidence(successor: usize, votes: usize, links: usize) -> bool {
    !(successor == 0 && votes == 0 && links == 0)
}
