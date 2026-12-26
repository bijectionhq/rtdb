//! Which installation call a path names, and how large a message of one may be.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The calls that `rtdb.admin.v1.Admin` serves on the pool listener.
#[derive(Clone, Copy)]
pub(crate) enum Call { Create, Delete }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn named(create: bool, delete: bool) -> Option<Call> {
    if create { Some(Call::Create) } else if delete { Some(Call::Delete) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named(create, delete),
))]
pub(crate) fn call_named(create: bool, delete: bool) -> Option<Call> {
    if create {
        Some(Call::Create)
    } else if delete {
        Some(Call::Delete)
    } else {
        None
    }
}

/// One mebibyte, for a request and for its answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1024 * 1024,
))]
pub(crate) const fn message_limit() -> usize {
    1_048_576
}
