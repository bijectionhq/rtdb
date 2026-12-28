//! Which catalog a child may start on.
//!
//! The only genesis section is the parent catalog at the signed cut.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_value::error::Result;

use super::birth::{ForkPoint, ForkedBirth};

#[cfg(verus_keep_ghost)]
use super::birth::ForkOrigin;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkCatalog {
    pub through: Lsn,
    pub root: [u8; 32],
    pub cap_time: Option<i64>,
}

/// The signed origin and the catalog pinned by its genesis entry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkGenesis {
    origin: ForkedBirth,
    catalog: ForkCatalog,
    point: ForkPoint,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use vstd::laws_eq::group_laws_eq;

pub open spec fn as_signed(point: ForkPoint, catalog: ForkCatalog) -> bool {
    &&& catalog.cap_time matches Some(cap) ==> cap != i64::MIN && cap == point.cut.system_time.0
}

pub open spec fn may_start(origin: ForkedBirth, catalog: ForkCatalog) -> bool {
    &&& origin.import() is None
    &&& exists|from: ForkOrigin| #[trigger] origin.comes_from(from)
        && (from.cut_at() matches Some(point) && as_signed(point, catalog))
}

impl ForkGenesis {
    pub closed spec fn birth(self) -> ForkedBirth { self.origin }
    pub closed spec fn reads(self) -> ForkCatalog { self.catalog }
    pub closed spec fn starts_at(self) -> ForkPoint { self.point }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkGenesis {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.birth()))]
    pub fn origin(self) -> ForkedBirth { self.origin }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reads()))]
    pub fn catalog(self) -> ForkCatalog { self.catalog }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.starts_at().cut.basis.database))]
    pub fn parent(self) -> DatabaseId { self.point.cut.basis.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.starts_at().cut.basis.version))]
    pub fn selected_version(self) -> Version { self.point.cut.basis.version }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == may_start(origin, catalog),
        out matches Ok(genesis) ==> {
            &&& genesis.birth() == origin && genesis.reads() == catalog
            &&& as_signed(genesis.starts_at(), catalog)
            &&& forall|from: ForkOrigin| #[trigger] origin.comes_from(from) ==> from.cut_at() == Some(genesis.starts_at())
        },
    ))]
    pub(super) fn check(origin: ForkedBirth, catalog: ForkCatalog) -> Result<Self> {
        if origin.imported_root().is_some() { return Err(super::imported_catalog()); }
        let from = origin.origin();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: ForkOrigin| #[trigger] origin.comes_from(other) implies other == from by {
                origin.comes_from_one(other, from);
            }
        }
        let Some(point) = from.point() else { return Err(super::unsigned_cut()); };
        // The catalog's LSN addresses the image. Replay checks the selected version against the opened fold.
        if let Some(cap) = catalog.cap_time {
            let agrees = match point.time_micros() { Some(time) => time == cap, None => false };
            if !agrees { return Err(super::unsigned_cap()); }
        }
        #[cfg(verus_keep_ghost)]
        proof! { let _ = (origin.comes_from(from), from.cut_at()); }
        Ok(Self { origin, catalog, point })
    }
}

