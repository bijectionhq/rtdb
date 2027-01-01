//! Header cardinality, credential selection and source accounting for login.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Header { Absent, Single, Repeated }
pub enum Pair { Basic, Client }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Scheme {
    Pair(Pair),
    Bearer,
    Unsupported,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BearerRoute<T, E> {
    Refused(E),
    MissingIssuer,
    Check(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn paired(basic: bool, client: bool) -> Option<Pair> {
    if basic { Some(Pair::Basic) } else if client { Some(Pair::Client) } else { None }
}

pub open spec fn token(bearer: bool, bytes: usize) -> bool {
    bearer && bytes > 0
}

pub(crate) open spec fn bearer_decision<T, E>(transport: Result<(), E>, issuer: Option<T>) -> BearerRoute<T, E> {
    match (transport, issuer) {
        (Err(error), _) => BearerRoute::Refused(error),
        (Ok(()), None) => BearerRoute::MissingIssuer,
        (Ok(()), Some(configured)) => BearerRoute::Check(configured),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !first { Header::Absent } else if second { Header::Repeated } else { Header::Single },
))]
pub(crate) fn header_count(first: bool, second: bool) -> Header {
    if !first { Header::Absent } else if second { Header::Repeated } else { Header::Single }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0,
))]
pub(crate) fn has_identity(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == paired(basic, client),
))]
pub(crate) fn pair_scheme(basic: bool, client: bool) -> Option<Pair> {
    if basic {
        Some(Pair::Basic)
    } else if client {
        Some(Pair::Client)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> token(bearer, bytes),
))]
pub(crate) fn accept_bearer(bearer: bool, bytes: usize) -> bool {
    bearer && bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if basic { Scheme::Pair(Pair::Basic) }
        else if client { Scheme::Pair(Pair::Client) }
        else if token(bearer, bytes) { Scheme::Bearer }
        else { Scheme::Unsupported },
))]
pub(super) fn credential_scheme(basic: bool, client: bool, bearer: bool, bytes: usize) -> Scheme {
    match pair_scheme(basic, client) {
        Some(pair) => Scheme::Pair(pair),
        None if accept_bearer(bearer, bytes) => Scheme::Bearer,
        None => Scheme::Unsupported,
    }
}

/// A refused transport must not disclose whether the listener has an issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == bearer_decision(transport, issuer),
))]
pub(crate) fn bearer_route<T, E>(transport: Result<(), E>, issuer: Option<T>) -> BearerRoute<T, E> {
    if let Err(error) = transport {
        return BearerRoute::Refused(error);
    }
    match issuer {
        Some(configured) => BearerRoute::Check(configured),
        None => BearerRoute::MissingIssuer,
    }
}

#[allow(dead_code)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (address & 0xffffffffffffffff0000000000000000u128),
))]
pub(crate) fn source_network(address: u128) -> u128 {
    address & 0xffffffffffffffff0000000000000000u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures parts is None ==> out == (raw, empty),
        parts matches Some(pair) ==> out == pair,
))]
pub(super) fn header_parts<T>(parts: Option<(T, T)>, raw: T, empty: T) -> (T, T) {
    match parts { Some(pair) => pair, None => (raw, empty) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures detail is None ==> out == empty,
        detail matches Some(message) ==> out == message,
))]
pub(super) fn unsupported_detail<T>(detail: Option<T>, empty: T) -> T {
    match detail { Some(message) => message, None => empty }
}
