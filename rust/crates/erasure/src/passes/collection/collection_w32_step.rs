//! Which damaged object a root names, who founded a family, and when a sweep left nothing.
//!
//! `verification/verus/w32_c08_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn founds(founder: u128, database: u128) -> bool { founder == database }

}

/// Whether a damaged object is that of the root in question. Without a root, an object that names none is no match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !asked || !same))]
pub(super) fn is_object_of(asked: bool, same: bool) -> bool {
    asked && same
}

/// Whether `database` founded its family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> founds(founder, database)))]
pub(super) fn is_founder(founder: u128, database: u128) -> bool {
    founder == database
}

/// Whether `member` is another member than the one that ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !founds(member, database)))]
pub(super) fn is_other(member: u128, database: u128) -> bool {
    member != database
}

/// Whether a sweep left nothing of a database: it kept no object, and no root register stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> kept || registered))]
pub(super) fn is_swept(kept: bool, registered: bool) -> bool {
    !kept && !registered
}
