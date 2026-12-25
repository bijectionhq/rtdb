//! What a read believes of a copy of a unit: this node's own, or a zone peer's.
//!
//! Which key a page opens under is read from the header of the bytes themselves, and nothing authenticates a header
//! before a page opens. So a damaged copy can say anything about its key. Only a page that opened, or an answer of the
//! storage below, is the last word. For everything else the provider is asked, its answer stands, and the copy is
//! forgotten.
//!
//! The Verus area is `copy_trust`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a read over a copy ended.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FromCopy {
    Opened,
    /// The bytes are not those of a unit at this place.
    Broken,
    /// The key that the bytes name is punctured, missing, damaged or another lineage's.
    NoKey,
    /// The storage or the key home refused, or could not answer.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn believed(copy: FromCopy) -> bool {
    copy == FromCopy::Opened || copy == FromCopy::Refused
}
}

/// Whether the read ends with what the copy gave. Otherwise the copy is forgotten and the provider answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == believed(copy)))]
pub fn stands(copy: FromCopy) -> bool {
    match copy {
        FromCopy::Opened | FromCopy::Refused => true,
        FromCopy::Broken | FromCopy::NoKey => false,
    }
}
