//! Header cardinality, credential selection and source accounting for login.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Header { Absent, Single, Repeated }
pub enum Pair { Basic, Client }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn paired(basic: bool, client: bool) -> Option<Pair> {
    if basic { Some(Pair::Basic) } else if client { Some(Pair::Client) } else { None }
}

pub open spec fn token(bearer: bool, bytes: usize) -> bool {
    bearer && bytes > 0
}

pub open spec fn without_rule(chain: bool, present: bool) -> bool {
    chain && !present
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !first { Header::Absent } else if second { Header::Repeated } else { Header::Single },
))]
pub(crate) fn header_count(first: bool, second: bool) -> Header {
    if !first { Header::Absent } else if second { Header::Repeated } else { Header::Single }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> bytes > limit,
))]
pub(crate) fn chain_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (address & 0xffffffffffffffff0000000000000000u128),
))]
pub(crate) fn source_network(address: u128) -> u128 {
    address & 0xffffffffffffffff0000000000000000u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> without_rule(chain, credentials),
))]
pub(crate) fn chain_only(chain: bool, credentials: bool) -> bool {
    chain && !credentials
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> without_rule(chain, selected),
))]
pub(crate) fn unmatched_basic(chain: bool, selected: bool) -> bool {
    !selected && chain
}
