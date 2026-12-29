//! Move direction, head version and the outcomes permitted by each seal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Quarantine { Preparation, Adoption, Refusal }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn incoming<P>(here: P, peer: P) -> (P, P) { (peer, here) }
pub open spec fn outgoing<P>(here: P, peer: P) -> (P, P) { (here, peer) }

pub open spec fn versions(source: u64) -> Option<(u64, u64)> {
    if source == u64::MAX { None } else { Some((source, (source + 1) as u64)) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == incoming(here, peer),
))]
pub(crate) fn adoption_pools<P>(here: P, peer: P) -> (P, P) {
    (peer, here)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == outgoing(here, peer),
))]
pub(crate) fn marking_pools<P>(here: P, peer: P) -> (P, P) {
    (here, peer)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires source < u64::MAX,
    ensures out as int == source + 1,
))]
pub(crate) fn successor(source: u64) -> u64 {
    source + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match name { Some(n) => Some((n, from)), None => None },
))]
pub(crate) fn name_record<N, P>(name: Option<N>, from: P) -> Option<(N, P)> {
    match name {
        Some(n) => Some((n, from)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match position { Some(lsn) => Ok(lsn), None => Err(Quarantine::Adoption) },
))]
pub(crate) fn adoption_result(position: Option<u64>) -> Result<u64, Quarantine> {
    match position {
        Some(lsn) => Ok(lsn),
        None => Err(Quarantine::Adoption),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if sealed { Ok(()) } else { Err(Quarantine::Refusal) },
))]
pub(crate) fn refusal_result(sealed: bool) -> Result<(), Quarantine> {
    if sealed { Ok(()) } else { Err(Quarantine::Refusal) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match action {
        Quarantine::Preparation => "pool move"@,
        Quarantine::Adoption => "pool adopt"@,
        Quarantine::Refusal => "move refusal"@,
    },
))]
pub(crate) fn quarantine_verb(action: Quarantine) -> &'static str {
    match action {
        Quarantine::Preparation => "pool move",
        Quarantine::Adoption => "pool adopt",
        Quarantine::Refusal => "move refusal",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match position {
        Some(lsn) => out == Ok((destination, lsn)),
        None => out == Err(Quarantine::Preparation),
    },
))]
pub(crate) fn preparation_result<P>(destination: P, position: Option<u64>) -> Result<(P, u64), Quarantine> {
    match position {
        Some(lsn) => Ok((destination, lsn)),
        None => Err(Quarantine::Preparation),
    }
}
