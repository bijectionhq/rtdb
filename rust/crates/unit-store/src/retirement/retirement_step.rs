//! Retirement probe, listing, and admission decisions over provider observations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ErasePath {
    Lease,
    Store,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RowError<T> {
    Unsealed(T),
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn same_mount(namespace: bool, prefix: bool) -> bool {
        namespace && prefix
    }

    pub(crate) open spec fn outstanding(settled: bool) -> bool {
        !settled
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if ephemeral { ErasePath::Lease } else { ErasePath::Store },
))]
pub(crate) fn erase_path(ephemeral: bool) -> ErasePath {
    if ephemeral { ErasePath::Lease } else { ErasePath::Store }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_mount(namespace, prefix),
))]
pub(crate) fn mount_matches(namespace: bool, prefix: bool) -> bool {
    namespace && prefix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row {
        Ok(Some(key)) => Ok(key),
        Ok(None) => Err(RowError::Invalid),
        Err(key) => Err(RowError::Unsealed(key)),
    }),
))]
pub(crate) fn listed_object<T>(row: Result<Option<T>, T>) -> Result<T, RowError<T>> {
    match row {
        Ok(Some(key)) => Ok(key),
        Ok(None) => Err(RowError::Invalid),
        Err(key) => Err(RowError::Unsealed(key)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if outstanding(settled) { Some(object) } else { None },
))]
pub(crate) fn listed_candidate<T>(object: T, settled: bool) -> Option<T> {
    if settled { None } else { Some(object) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match read {
        Ok(done) => Ok(if outstanding(done) { Some(object) } else { None }),
        Err(error) => Err(error),
    }),
))]
pub(crate) fn read_candidate<T, E>(object: T, read: Result<bool, E>) -> Result<Option<T>, E> {
    match read {
        Ok(settled) => Ok(listed_candidate(object, settled)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match created { Some(tag) => Some((initial, tag)), None => None }),
))]
pub(crate) fn initial_sample<T, U>(initial: T, created: Option<U>) -> Option<(T, U)> {
    match created { Some(tag) => Some((initial, tag)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match observed { Some(sample) => Ok(sample), None => Err(()) }),
))]
pub(crate) fn existing_sample<T>(observed: Option<T>) -> Result<T, ()> {
    match observed { Some(sample) => Ok(sample), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == header@ + payload@,
))]
pub(crate) fn tagged_record(header: &[u8], payload: Vec<u8>) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(header);
    bytes.extend_from_slice(&payload);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid { Ok(destination) } else { Err(()) },
))]
pub(crate) fn transfer_change<T>(valid: bool, destination: T) -> Result<T, ()> {
    if valid { Ok(destination) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if local { Ok(()) } else { Err(()) },
))]
pub(crate) fn local_history(local: bool) -> Result<(), ()> {
    if local { Ok(()) } else { Err(()) }
}
