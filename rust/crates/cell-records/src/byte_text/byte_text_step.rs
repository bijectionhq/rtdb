//! When a byte field that may be null is read, and when it is refused.
//!
//! `verification/verus/w39_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The value of a field that may be null. `stated` says that it has a text, and `read` is what that text reads as.
/// A text that does not read is refused. It never passes for null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> stated && read is None,
    !stated ==> out == Some(None::<T>),
    stated && read is Some ==> out == Some(read),
))]
pub(super) fn nullable<T>(stated: bool, read: Option<T>) -> Option<Option<T>> {
    if !stated { return Some(None); }
    match read {
        Some(value) => Some(Some(value)),
        None => None,
    }
}
