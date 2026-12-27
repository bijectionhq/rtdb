//! What the content of a root object lets a collection pass conclude.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a root object holds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Content {
    Published,
    /// The database was created empty.
    Empty,
    /// It was born on the root of a parent.
    Forked,
    /// It was born on the root of the database that it replaces.
    Imported,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn is_birth(content: Content) -> bool {
    !(content is Published)
}

pub(super) open spec fn reads_another(content: Content) -> bool {
    content is Forked || content is Imported
}

}

/// Whether the object is the birth of its database. A birth states no published position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_birth(content)))]
pub(super) fn is_birth_root(content: Content) -> bool {
    match content {
        Content::Published => false,
        Content::Empty | Content::Forked | Content::Imported => true,
    }
}

/// Whether the object is a birth that reads the history of another database until a root of its own holds that history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reads_another(content)))]
pub(super) fn inherits(content: Content) -> bool {
    match content {
        Content::Forked | Content::Imported => true,
        Content::Published | Content::Empty => false,
    }
}
