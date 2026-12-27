//! Which tables have a version that the commits which write them advance.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::gate::Owner;

#[cfg(verus_keep_ghost)]
verus! {
/// Clients write the rows of these tables. Those that only the database writes have no version, and the entries of an index follow
/// the rows of its table.
pub(super) open spec fn versioned(owner: Owner) -> bool { owner is Hold || owner is Typed || owner is Untyped }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> versioned(owner)))]
pub(super) fn is_versioned(owner: Owner) -> bool {
    match owner {
        Owner::Hold | Owner::Typed | Owner::Untyped => true,
        Owner::Engine | Owner::Registry | Owner::Index | Owner::Bounds | Owner::Bindings => false,
    }
}
