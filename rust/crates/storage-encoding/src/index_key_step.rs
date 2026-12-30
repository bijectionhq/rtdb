//! How the first value of a key is read, with the bytes that follow it.
//!
//! `verification/verus/w27_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The value of a key that was split, beside the rest of that key. A key that did not split, and a value that `read`
/// refuses, give nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|held: H| #[trigger] call_requires(read, (held,)),
    ensures match (split, out) {
        (None, None) => true,
        (Some((held, rest)), Some((value, after))) => after == rest && call_ensures(read, (held,), Some(value)),
        (Some((held, _)), None) => call_ensures(read, (held,), None),
        (None, Some(_)) => false,
    },
))]
pub(crate) fn first_value<H, V, R>(split: Option<(H, R)>, read: impl FnOnce(H) -> Option<V>) -> Option<(V, R)> {
    let Some((held, rest)) = split else { return None };
    match read(held) {
        Some(value) => Some((value, rest)),
        None => None,
    }
}

/// A decoded text, or nothing where the bytes are damaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded {
        Ok(text) => Some(text),
        Err(_) => None,
    },
))]
pub(crate) fn undamaged<T, E>(decoded: Result<T, E>) -> Option<T> {
    match decoded {
        Ok(text) => Some(text),
        Err(_) => None,
    }
}
