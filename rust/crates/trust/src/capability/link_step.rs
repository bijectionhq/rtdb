//! Whether one signed statement is well formed: a link of a chain, or a statement by a pool's signer.
//!
//! It judges what was decoded. Whether the bytes were read right is for the CBOR reader. The Verus area `signed_link` proves
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many fields a link has. Only a link under the assignment root has an access, and it is one field more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if has_access { 10u64 } else { 9u64 })))]
pub(super) fn fields(has_access: bool) -> u64 { if has_access { 10 } else { 9 } }

/// Whether a link of this many fields has an access, or none where no link has that many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> fields == 10,
        out == Some(false) <==> fields == 9,
))]
pub(super) fn has_access(fields: u64) -> Option<bool> {
    match fields {
        9 => Some(false),
        10 => Some(true),
        _ => None,
    }
}

/// What a decoded link says of itself.
#[derive(Clone, Copy)]
pub(super) struct Said {
    /// Nothing follows its last field.
    pub(super) ends: bool,
    pub(super) root_version: u64,
    pub(super) coverage_valid: bool,
    pub(super) no_right: bool,
    pub(super) expires_at: i64,
}

/// Whether the link can grant something. One that names no root version, covers nothing valid, holds no right or never was
/// valid is no link.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (said.ends && said.root_version > 0 && said.coverage_valid && !said.no_right && said.expires_at > 0),
))]
pub(super) fn well_formed(said: Said) -> bool {
    said.ends && said.root_version > 0 && said.coverage_valid && !said.no_right && said.expires_at > 0
}

/// Whether a statement of the pool's signer counts now: it is of the activation that is installed, and it has not expired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (activation == installed && now < expires_at)))]
pub(super) fn statement_counts(activation: u64, installed: u64, now: i64, expires_at: i64) -> bool {
    activation == installed && now < expires_at
}
