//! When an erase is purged, for a fork family that a regional import took from another region
//! (`ReplacedRegionIsOutstanding`, spec/erasure.allium).
//!
//! The lines of a receipt prove what this storage domain destroyed. A family that was imported has another set of copies:
//! the lost region's files, staged parts, log and keys. No pass here reads them, so no line can stand for them. The
//! import records that region before the family's first birth here, and an erase of the family stays pending beside it.
//!
//! An operator's signed statement that everything the lost Cell stored is destroyed ends that state, for the one loss it
//! names (`rtdb_unit_store::birth_records::region_destruction`). A second loss leaves two regions, and one statement ends
//! the wait for one of them (`super::lost_regions`).
//!
//! Lean: `RTDB.Erase.ReplacedRegion.purges` (link area `source_region`). The Verus area `source_region` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an erase stands.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PurgeStanding {
    /// A line of this storage domain is pending, or settled with no recorded time.
    Owed,
    /// This storage domain destroyed every copy it holds. No statement covers the storage of some lost region.
    SourceOutstanding,
    Purged,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: source_region = RTDB.Erase.ReplacedRegion.purges
pub open spec fn purges(settled_here: bool, region_outstanding: bool) -> bool {
    settled_here && !region_outstanding
}

// lean-link: source_region = RTDB.Erase.ReplacedRegion.carriedReady
pub open spec fn carried_ready(destroyed: bool, pending: bool) -> bool {
    destroyed && !pending
}

// lean-link: source_region = RTDB.Erase.ReplacedRegion.carriedStamp
pub open spec fn carried_stamp(destroyed: bool, pending: bool, recorded: Option<i64>) -> Option<i64> {
    if carried_ready(destroyed, pending) { recorded } else { None }
}

}

/// `settled_here` says that every line of the receipt settled in this storage domain, and `region_outstanding`
/// that some lost region the issuer's family was imported from is not stated destroyed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Purged <==> purges(settled_here, region_outstanding),
        out is SourceOutstanding <==> settled_here && region_outstanding,
))]
pub(super) fn purge_standing(settled_here: bool, region_outstanding: bool) -> PurgeStanding {
    if !settled_here {
        PurgeStanding::Owed
    } else if region_outstanding {
        PurgeStanding::SourceOutstanding
    } else {
        PurgeStanding::Purged
    }
}

/// An empty loss register cannot establish an import. A partial set of statements still names a debt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Purged <==> carried_ready(destroyed, pending),
        out is SourceOutstanding <==> pending,
        out is Owed <==> !pending && !destroyed,
))]
pub(super) fn carried_standing(destroyed: bool, pending: bool) -> PurgeStanding {
    purge_standing(destroyed || pending, pending)
}

/// A date from a partial set of statements cannot settle a line or date a receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carried_stamp(destroyed, pending, recorded),
))]
pub(super) fn carried_observation(destroyed: bool, pending: bool, recorded: Option<i64>) -> Option<i64> {
    match carried_standing(destroyed, pending) {
        PurgeStanding::Purged => recorded,
        PurgeStanding::SourceOutstanding | PurgeStanding::Owed => None,
    }
}
