//! Why a node refuses a client connection, and what it says first.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a client connection lacks.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal {
    /// The ClientHello names no pool, or the pool of another node.
    OtherPool,
    /// The ClientHello offers no protocol that the node serves.
    NoOffer,
    /// The handshake ended without a protocol.
    Unnegotiated,
    /// The node does not serve the protocol of the handshake.
    Unserved,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn present<T>(value: Option<T>, missing: Refusal) -> Result<T, Refusal> {
    match value { Some(value) => Ok(value), None => Err(missing) }
}

pub(super) open spec fn admission<T>(own_pool: Option<bool>, served: Option<T>) -> Result<T, Refusal> {
    if own_pool == Some(true) { present(served, Refusal::NoOffer) } else { Err(Refusal::OtherPool) }
}
}

/// Whether the client named the node's pool. `own_pool` is `None` where it named no pool at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own_pool == Some(true)))]
pub(super) fn names_pool(own_pool: Option<bool>) -> bool {
    match own_pool {
        Some(own) => own,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == present(value, missing)))]
pub(super) fn required<T>(value: Option<T>, missing: Refusal) -> Result<T, Refusal> {
    match value {
        Some(value) => Ok(value),
        None => Err(missing),
    }
}

/// The protocol to finish the handshake with. A client of another pool hears nothing of the protocols.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admission(own_pool, served)))]
pub(super) fn admitted<T>(own_pool: Option<bool>, served: Option<T>) -> Result<T, Refusal> {
    if names_pool(own_pool) { required(served, Refusal::NoOffer) } else { Err(Refusal::OtherPool) }
}
