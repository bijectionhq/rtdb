//! The canonical lineage tag of a certified recovery image.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lineage policy the source database was born with.
/// An immutable lineage is never succeeded from surviving history.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImageLineage {
    Mutable,
    Immutable,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn encoded(policy: ImageLineage) -> u8 {
    if policy is Mutable { 0 } else { 1 }
}

pub(super) open spec fn decoded(tag: u8) -> Option<ImageLineage> {
    if tag == 0 {
        Some(ImageLineage::Mutable)
    } else if tag == 1 {
        Some(ImageLineage::Immutable)
    } else {
        None
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == encoded(policy)))]
pub(super) fn lineage_tag(policy: ImageLineage) -> u8 {
    match policy {
        ImageLineage::Mutable => 0,
        ImageLineage::Immutable => 1,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decoded(tag)))]
pub(super) fn lineage_from_tag(tag: u8) -> Option<ImageLineage> {
    match tag {
        0 => Some(ImageLineage::Mutable),
        1 => Some(ImageLineage::Immutable),
        _ => None,
    }
}
