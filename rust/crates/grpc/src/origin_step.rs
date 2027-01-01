//! Ingress metadata cardinality and the wire representation of a certified key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn route<T>(connection: Option<T>, header: bool) -> Option<Option<T>> {
    if connection is None && header { None } else { Some(connection) }
}

pub open spec fn single(first: bool, another: bool) -> bool {
    first && !another
}

pub open spec fn digest_width(n: int) -> bool {
    n == 32
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (header && !ingress),
))]
pub(super) fn forged(ingress: bool, header: bool) -> bool {
    !ingress && header
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(connection, header),
))]
pub(super) fn route_header<T>(connection: Option<T>, header: bool) -> Option<Option<T>> {
    if forged(connection.is_some(), header) { None } else { Some(connection) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == single(first, another),
))]
pub(super) fn one_value(first: bool, another: bool) -> bool {
    !another && first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if another { None } else { first },
))]
pub(super) fn unique<T>(first: Option<T>, another: bool) -> Option<T> {
    if one_value(first.is_some(), another) { first } else { None }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PoolRoute {
    WrongTarget,
    Local,
    CrossPool,
}

/// Only a nonempty home distinct from the addressed pool needs owner scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrongTarget <==> (target@ != connected@),
    out is Local <==> (target@ == connected@ && (home@.len() == 0 || home@ == target@)),
    out is CrossPool <==> (target@ == connected@ && home@.len() > 0 && home@ != target@),
))]
pub(super) fn pool_route(target: &str, connected: &str, home: &str) -> PoolRoute {
    if target == connected {
        if home.is_empty() || home == target { PoolRoute::Local } else { PoolRoute::CrossPool }
    } else {
        PoolRoute::WrongTarget
    }
}

/// Proto3 omits an empty string, so the ingress writes and the pool reads only a nonempty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes > 0),
))]
pub(super) fn text_present(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == digest_width(bytes as int),
))]
pub(super) fn key_width(bytes: usize) -> bool {
    bytes == 32
}

/// Append the certified digest to the opened key field without disturbing its tag or length.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + key@,
))]
pub(super) fn key_bytes(out: &mut Vec<u8>, key: &[u8; 32]) {
    out.extend_from_slice(key);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some <==> digest_width(bytes@.len() as int)),
        out matches Some(key) ==> key@ == bytes@,
))]
pub(super) fn read_key(bytes: &[u8]) -> Option<[u8; 32]> {
    if !key_width(bytes.len()) { return None; }
    let mut key = [0u8; 32];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 32, bytes@.len() == 32,
            forall|j: int| 0 <= j < i ==> #[trigger] key@[j] == bytes@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        key[i] = bytes[i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= bytes@); }
    Some(key)
}

/// The gateway's confirmation, as the value of [`super::DELEGATION_HEADER`], that the call has an isolated socket.
pub const ISOLATED_WATCH_FORWARD: &str = "isolated-watch";

/// The delegation mode declared by a gateway in [`super::DELEGATION_HEADER`].
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelegationMode {
    /// The gateway routes the call's answers (`forward`).
    Forward,
    /// The gateway routes a watch over an isolated socket (`isolated-watch`).
    IsolatedWatch,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Err <==> another),
        !another ==> out == Ok(first),
))]
pub(super) fn optional_header<T>(first: Option<T>, another: bool) -> Result<Option<T>, ()> {
    if another { Err(()) } else { Ok(first) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if text@ == "forward"@ { Some(DelegationMode::Forward) }
        else if text@ == ISOLATED_WATCH_FORWARD@ { Some(DelegationMode::IsolatedWatch) }
        else { None },
))]
pub(super) fn delegation_mode(text: &str) -> Option<DelegationMode> {
    if text == "forward" {
        Some(DelegationMode::Forward)
    } else if text == ISOLATED_WATCH_FORWARD {
        Some(DelegationMode::IsolatedWatch)
    } else {
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_home_pool_never_overrides_the_addressed_pool() {
    use PoolRoute::{CrossPool, Local, WrongTarget};

    for home in ["", "owner", "home"] {
        assert_eq!(pool_route("owner", "home", home), WrongTarget);
    }
    assert_eq!(pool_route("owner", "owner", ""), Local);
    assert_eq!(pool_route("owner", "owner", "owner"), Local);
    assert_eq!(pool_route("owner", "owner", "home"), CrossPool);
}
