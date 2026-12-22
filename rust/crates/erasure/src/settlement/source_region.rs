//! When an erase is purged, for a fork family that a regional import took from another region
//! (`ReplacedRegionIsOutstanding`, spec/erasure.allium).
//!
//! The lines of a receipt prove what this storage domain destroyed. A family that was imported has another set of copies:
//! the lost region's files, staged parts, log and keys. No pass here reads them, so no line can stand for them. The
//! import records that region before the family's first birth here, and an erase of the family stays pending beside it.
//!
//! RTDB records no destruction of a lost region yet, so nothing here ends that state.
//!
//! Lean: `RTDB.Erase.ReplacedRegion.purges` (link area `source_region`). The Verus area `source_region` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an erase stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PurgeStanding {
    /// A line of this storage domain is pending, or settled with no recorded time.
    Owed,
    /// This storage domain destroyed every copy it holds. The replaced region has shown nothing of its own.
    SourceOutstanding,
    Purged,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn purges(settled_here: bool, replaced: bool) -> bool {
    settled_here && !replaced
}

}

/// `settled_here` says that every line of the receipt settled in this storage domain, and `replaced` that the issuer's
/// family was imported from a lost region.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Purged <==> purges(settled_here, replaced),
        out is SourceOutstanding <==> settled_here && replaced,
))]
pub(super) fn purge_standing(settled_here: bool, replaced: bool) -> PurgeStanding {
    if !settled_here {
        PurgeStanding::Owed
    } else if replaced {
        PurgeStanding::SourceOutstanding
    } else {
        PurgeStanding::Purged
    }
}
