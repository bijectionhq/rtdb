//! What the in-memory certificate authority grants to each holder of a certificate.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whom a certificate names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Holder {
    /// The authority itself, by its root.
    Authority,
    /// A process of a cell.
    Process,
    /// An operator, who only calls.
    Operator,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn leaf(process: bool) -> Holder {
    if process { Holder::Process } else { Holder::Operator }
}

/// Whether the holder vouches for other certificates.
pub(super) open spec fn issues(holder: Holder) -> bool {
    holder is Authority
}

pub(super) open spec fn serves(holder: Holder) -> bool {
    holder is Process
}
}

/// The holder of a leaf, which names a process or an operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == leaf(process),
))]
pub(super) fn leaf_holder(process: bool) -> Holder {
    if process { Holder::Process } else { Holder::Operator }
}

/// Whether the key may sign certificates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> issues(holder)))]
pub(super) fn signs_certificates(holder: Holder) -> bool {
    matches!(holder, Holder::Authority)
}

/// Whether the key may sign revocation lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> issues(holder)))]
pub(super) fn signs_revocations(holder: Holder) -> bool {
    matches!(holder, Holder::Authority)
}

/// Whether the key may sign a handshake.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !issues(holder)))]
pub(super) fn signs_handshakes(holder: Holder) -> bool {
    !matches!(holder, Holder::Authority)
}

/// Whether the certificate opens connections as a client.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holder is Process || holder is Operator))]
pub(super) fn authenticates_client(holder: Holder) -> bool {
    matches!(holder, Holder::Process | Holder::Operator)
}

/// Whether the certificate answers connections as a server.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> serves(holder)))]
pub(super) fn authenticates_server(holder: Holder) -> bool {
    matches!(holder, Holder::Process)
}

/// The first serial number of a holder's certificates. The root takes 1, and the leaves count up behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        holder is Authority ==> out == 1,
        !(holder is Authority) ==> out == 2,
))]
pub(super) fn first_serial(holder: Holder) -> u64 {
    match holder {
        Holder::Authority => 1,
        Holder::Process | Holder::Operator => 2,
    }
}

/// The seconds since the epoch at which the root opens and at which it ends, `2^36` later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0, out.1 == 0x10_0000_0000))]
pub(super) fn root_window() -> (u64, u64) {
    (0, 0x10_0000_0000)
}
