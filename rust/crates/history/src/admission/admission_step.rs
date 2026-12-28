//! Admission of the last family field in a schema entry.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Keep the decoded name itself only when it has at least one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match field {
        Some((size, name)) => out == if size > 0 { Some(name) } else { None },
        None => out is None,
    },
))]
pub(super) fn family_step<T>(field: Option<(usize, T)>) -> Option<T> {
    match field {
        Some((size, name)) if size != 0 => Some(name),
        _ => None,
    }
}
