//! What a shipment leaves to do, when a table is crowded, and which epoch and segment an answer is of.
//!
//! `verification/verus/w32_c08_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the end of a shipment leaves to do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ShipmentEnd {
    /// The log no longer has the segment.
    Dropped,
    Settled,
    /// It is sent again after a pause.
    Retried,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn ended(retained: bool, shipped: bool) -> ShipmentEnd {
    if !retained {
        ShipmentEnd::Dropped
    } else if shipped {
        ShipmentEnd::Settled
    } else {
        ShipmentEnd::Retried
    }
}

}

/// Whether a table has so many level-0 files that writes to it are refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> files < limit))]
pub(super) fn is_crowded(files: u32, limit: u32) -> bool {
    files >= limit
}

/// Whether a seat has the epoch that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == asked))]
pub(super) fn has_epoch(held: u64, asked: u64) -> bool {
    held == asked
}

/// Whether a segment begins where `segment` ended, by the predecessor that it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated == segment))]
pub(super) fn is_successor(stated: u128, segment: u128) -> bool {
    stated == segment
}

/// A shipment that ended after its segment was dropped changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended(retained, shipped)))]
pub(super) fn shipment_end(retained: bool, shipped: bool) -> ShipmentEnd {
    if !retained {
        ShipmentEnd::Dropped
    } else if shipped {
        ShipmentEnd::Settled
    } else {
        ShipmentEnd::Retried
    }
}

/// Whether the settled prefix is known to have enough bytes for a flush.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due == Some(true)))]
pub(super) fn bytes_due(due: Option<bool>) -> bool {
    match due {
        Some(due) => due,
        None => false,
    }
}
