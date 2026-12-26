//! The protocol that membership gossip offers, and what a refused connection is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a gossip connection is not opened or not served.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    PeerName,
    Protocol,
    NoCertificate,
    OtherWriter,
    NoMember,
    OtherListener,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `out` offers what `held` offers and then `protocol`.
pub open spec fn offers_also(held: Seq<Vec<u8>>, protocol: Seq<u8>, out: Seq<Vec<u8>>) -> bool {
    &&& out.len() == held.len() + 1
    &&& forall|i: int| 0 <= i < held.len() ==> #[trigger] out[i] == held[i]
    &&& out[held.len() as int]@ =~= protocol
}

pub(crate) open spec fn text_of(refusal: Refusal) -> Seq<char> {
    match refusal {
        Refusal::PeerName => "Invalid peer name"@,
        Refusal::Protocol => "The peer did not negotiate membership gossip"@,
        Refusal::NoCertificate => "Membership server certificate is missing"@,
        Refusal::OtherWriter => "Membership server certificate does not match the advertised writer"@,
        Refusal::NoMember => "Membership gossip requires a data-pool member identity"@,
        Refusal::OtherListener => "Membership gossip requires the keyless-client listener"@,
    }
}

}

/// The protocols of a configuration with `protocol` behind those that it offers already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures offers_also(held@, protocol@, out@)))]
pub(crate) fn offering(held: Vec<Vec<u8>>, protocol: &[u8]) -> Vec<Vec<u8>> {
    let mut name = Vec::with_capacity(protocol.len());
    name.extend_from_slice(protocol);
    let mut offers = held;
    offers.push(name);
    offers
}

/// What the refused side is told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == text_of(refusal)))]
pub(crate) fn refusal_text(refusal: Refusal) -> &'static str {
    match refusal {
        Refusal::PeerName => "Invalid peer name",
        Refusal::Protocol => "The peer did not negotiate membership gossip",
        Refusal::NoCertificate => "Membership server certificate is missing",
        Refusal::OtherWriter => "Membership server certificate does not match the advertised writer",
        Refusal::NoMember => "Membership gossip requires a data-pool member identity",
        Refusal::OtherListener => "Membership gossip requires the keyless-client listener",
    }
}
