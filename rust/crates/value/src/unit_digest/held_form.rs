//! The units that end in a digest of 32 bytes behind a tag.
//!
//! `verification/verus/w28_c01_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::format_tag::body;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn tagged(tag: Seq<u8>, unit: Seq<u8>) -> bool {
    unit.len() == tag.len() + 32 && unit.take(tag.len() as int) == tag
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tagged(tag@, unit@)))]
pub(super) fn is_tagged(tag: &[u8], unit: &[u8]) -> bool {
    match body(tag, unit) {
        Some(digest) => digest.len() == 32,
        None => false,
    }
}

/// The same behind the eight bytes that anchor a unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unit@.len() >= 8 && tagged(tag@, unit@.skip(8)))))]
pub(super) fn is_anchored(tag: &[u8], unit: &[u8]) -> bool {
    if unit.len() < 8 { return false; }
    let rest = &unit[8..];
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= unit@.skip(8)); }
    is_tagged(tag, rest)
}
