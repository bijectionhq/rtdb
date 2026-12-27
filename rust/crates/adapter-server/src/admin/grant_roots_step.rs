//! Grant edit payloads, field-specific failures and acknowledged versions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Change<B> {
    Register { rule: B, ceiling: B },
    Remove,
    Widen { ceiling: B },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Invalid {
    Id,
    Rule,
    Ceiling,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn accepted<T, E>(input: Result<T, E>, field: Invalid) -> Result<T, Invalid> {
    match input {
        Ok(value) => Ok(value),
        Err(_) => Err(field),
    }
}

pub open spec fn reply<E>(version: u64, applied: Result<(), E>) -> Result<u64, E> {
    match applied {
        Ok(()) => Ok(version),
        Err(error) => Err(error),
    }
}

pub open spec fn requested<I, B>(version: u64, id: I, change: Change<B>) -> (u64, I, Change<B>) {
    (version, id, change)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == requested(version, id, Change::Register { rule, ceiling }),
))]
pub(crate) fn register<I, B>(version: u64, id: I, rule: B, ceiling: B) -> (u64, I, Change<B>) {
    (version, id, Change::Register { rule, ceiling })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == requested(version, id, Change::Remove),
))]
pub(crate) fn remove<I, B>(version: u64, id: I) -> (u64, I, Change<B>) {
    (version, id, Change::Remove)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == requested(version, id, Change::Widen { ceiling }),
))]
pub(crate) fn widen<I, B>(version: u64, id: I, ceiling: B) -> (u64, I, Change<B>) {
    (version, id, Change::Widen { ceiling })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(input, Invalid::Id),
))]
pub(crate) fn checked_id<T, E>(input: Result<T, E>) -> Result<T, Invalid> {
    match input {
        Ok(value) => Ok(value),
        Err(_) => Err(Invalid::Id),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(input, Invalid::Rule),
))]
pub(crate) fn checked_rule<T, E>(input: Result<T, E>) -> Result<T, Invalid> {
    match input {
        Ok(value) => Ok(value),
        Err(_) => Err(Invalid::Rule),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(input, Invalid::Ceiling),
))]
pub(crate) fn checked_ceiling<T, E>(input: Result<T, E>) -> Result<T, Invalid> {
    match input {
        Ok(value) => Ok(value),
        Err(_) => Err(Invalid::Ceiling),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match input {
        Ok(value) => Ok(value),
        Err(_) => Err(()),
    },
))]
pub(crate) fn encoded<T, E>(input: Result<T, E>) -> Result<T, ()> {
    match input {
        Err(_) => Err(()),
        Ok(value) => Ok(value),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reply(version, applied),
))]
pub(crate) fn acknowledged<E>(version: u64, applied: Result<(), E>) -> Result<u64, E> {
    match applied {
        Err(error) => Err(error),
        Ok(()) => Ok(version),
    }
}

/// Exact output vector capacity for `grant_roots` (`root_count + 1` when a pool signer is present).
#[cfg_attr(verus_keep_ghost, verus_spec(cap =>
    requires
        root_count < usize::MAX,
    ensures
        cap as int == if has_pool_signer { root_count as int + 1 } else { root_count as int },
))]
pub fn grant_roots_capacity(root_count: usize, has_pool_signer: bool) -> usize {
    if has_pool_signer { root_count + 1 } else { root_count }
}

/// Whether `RotateGrantRootRequest.from_version` is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (from_version > 0u64),
))]
pub fn rotation_from_version_valid(from_version: u64) -> bool {
    from_version > 0
}
