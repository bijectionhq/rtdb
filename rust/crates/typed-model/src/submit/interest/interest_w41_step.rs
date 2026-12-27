//! When a commit writes the registry of the change interests again.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn written<T>(changed: bool, next: T) -> Option<T> {
    if changed { Some(next) } else { None }
}
}

/// The registry that a commit leaves, or `None` where it is the one that stood before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == written(changed, next)))]
pub(super) fn replaced<T>(changed: bool, next: T) -> Option<T> {
    if changed { Some(next) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_registry_that_did_not_change_is_not_written() {
        assert_eq!((replaced(true, 7), replaced(false, 7)), (Some(7), None));
    }
}
