//! Member dial scope, timeouts and exact protocol negotiation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn agrees(left: Seq<u8>, right: Seq<u8>) -> bool {
    left =~= right
}

pub open spec fn listed(offers: Seq<&[u8]>, protocol: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < offers.len() && agrees((#[trigger] offers[i])@, protocol)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_cell && same_pool,
))]
pub(crate) fn same_destination(same_cell: bool, same_pool: bool) -> bool {
    same_cell && same_pool
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match configured { Some(value) => value, None => fallback }),
))]
pub(crate) fn dial_timeout<T>(configured: Option<T>, fallback: T) -> T {
    match configured { Some(within) => within, None => fallback }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (received == expected),
))]
pub(crate) fn same_length(received: usize, expected: usize) -> bool {
    received == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left.len() == right.len(),
    ensures out == agrees(left@, right@),
))]
pub(crate) fn equal_bytes(left: &[u8], right: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left.len(),
            left.len() == right.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(received@, expected@),
))]
pub(crate) fn same_protocol(received: &[u8], expected: &[u8]) -> bool {
    if !same_length(received.len(), expected.len()) { return false; }
    equal_bytes(received, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == listed(offers@, protocol@),
))]
pub(crate) fn offered(offers: &[&[u8]], protocol: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= offers.len(),
            forall|i: int| 0 <= i < at ==> !agrees((#[trigger] offers@[i])@, protocol@),
        decreases offers.len() - at,
    ))]
    while at < offers.len() {
        if same_protocol(offers[at], protocol) { return true; }
        at += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match chosen { Some(name) => agrees(name@, protocol@), None => false }),
))]
pub(crate) fn negotiated(chosen: Option<&[u8]>, protocol: &[u8]) -> bool {
    match chosen { Some(name) => same_protocol(name, protocol), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == protocol@,
))]
pub(crate) fn protocol_bytes(protocol: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(protocol.len());
    bytes.extend_from_slice(protocol);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == 1 && out@[0]@ == protocol@,
))]
pub(crate) fn only_protocol(protocol: &[u8]) -> Vec<Vec<u8>> {
    let mut names = Vec::with_capacity(1);
    names.push(protocol_bytes(protocol));
    names
}
