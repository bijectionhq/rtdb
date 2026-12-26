//! Assembly checks for storage and analytical roles, and admission of the probe listener.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Checks<C> {
    Analytical(C),
    Storage(C),
    Neither,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn reads<C>(checks: Checks<C>) -> Option<C> {
    match checks { Checks::Analytical(c) => Some(c), Checks::Storage(_) | Checks::Neither => None }
}

pub(crate) open spec fn stores<C>(checks: Checks<C>) -> Option<C> {
    match checks { Checks::Analytical(c) | Checks::Storage(c) => Some(c), Checks::Neither => None }
}

pub open spec fn available(requested: bool, servers: bool) -> bool { !requested || servers }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Checks::Analytical(config),
))]
pub(crate) fn node<C>(config: C) -> Checks<C> {
    Checks::Analytical(config)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Checks::Analytical(config),
))]
pub(crate) fn follower<C>(config: C) -> Checks<C> {
    Checks::Analytical(config)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Checks::Storage(config),
))]
pub(crate) fn worker<C>(config: C) -> Checks<C> {
    Checks::Storage(config)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reads(*checks),
))]
pub(crate) fn analytical<C: Copy>(checks: &Checks<C>) -> Option<C> {
    match checks {
        Checks::Analytical(config) => Some(*config),
        Checks::Storage(_) | Checks::Neither => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stores(checks),
))]
pub(crate) fn cold_tier<C>(checks: Checks<C>) -> Option<C> {
    match checks {
        Checks::Analytical(config) | Checks::Storage(config) => Some(config),
        Checks::Neither => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(requested, servers),
))]
pub(crate) fn probe_supported(requested: bool, servers: bool) -> bool {
    !requested || servers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if available(address is Some, servers) { Ok(address) } else { Err(()) },
))]
pub(crate) fn probe<A>(address: Option<A>, servers: bool) -> Result<Option<A>, ()> {
    if probe_supported(address.is_some(), servers) { Ok(address) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (role, providers),
))]
pub(crate) fn mismatch_names<T>(role: T, providers: T) -> (T, T) {
    (role, providers)
}
