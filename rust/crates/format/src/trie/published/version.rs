//! Required fields of a versioned object in a published trie entry.
//! The namespace's optional endpoint and region pass through independently.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Fields<T, E> {
    pub(super) bucket: Option<T>,
    pub(super) key: Option<T>,
    pub(super) version: Option<T>,
    pub(super) terminal: Option<E>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.bucket == Some(bucket), out.key == Some(key), out.version == Some(version), out.terminal is None,
))]
pub(super) fn write<T, E>(bucket: T, key: T, version: T) -> Fields<T, E> {
    Fields { bucket: Some(bucket), key: Some(key), version: Some(version), terminal: None }
}

/// A terminal publication has no physical version, even if a malformed record also names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (fields.bucket is Some && fields.key is Some && fields.version is Some && fields.terminal is None),
    out matches Some((bucket, key, version)) ==> fields.bucket == Some(bucket)
        && fields.key == Some(key) && fields.version == Some(version),
))]
pub(super) fn read<T, E>(fields: Fields<T, E>) -> Option<(T, T, T)> {
    match (fields.bucket, fields.key, fields.version, fields.terminal) {
        (Some(bucket), Some(key), Some(version), None) => Some((bucket, key, version)),
        _ => None,
    }
}
