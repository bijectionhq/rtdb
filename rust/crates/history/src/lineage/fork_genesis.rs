//! Which catalog a child may start on.
//!
//! The parent signs the cut that a child is born at. The genesis entry of the child then names the catalog that the child reads,
//! and shows the filter that the cut was narrowed by. Both have to say what was signed: a cap at another time, a filter that
//! was not signed, or a signed filter that is not shown gives the child other rows than its parent granted. An import has no
//! catalog. The Verus area is `fork_genesis`.

#![allow(unexpected_cfgs)]

use rtdb_value::{coord::{DatabaseId, Lsn, Version}, error::Result};

use super::birth::{FilterDigest, ForkPoint, ForkedBirth};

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

pub open spec fn digest_bytes(filter: Option<FilterDigest>) -> Option<Seq<u8>> {
    match filter { Some(digest) => Some(digest.0@), None => None }
}

/// The catalog and the shown filter say what the cut says. A catalog without a cap time leaves the time to the cut.
pub open spec fn as_signed(point: ForkPoint, catalog: ForkCatalog, shown: Option<FilterDigest>) -> bool {
    &&& catalog.cap_time matches Some(cap) ==> cap != i64::MIN && cap == point.cut.system_time.0
    &&& digest_bytes(shown) == digest_bytes(point.filter)
}

pub open spec fn may_start(origin: ForkedBirth, catalog: ForkCatalog, shown: Option<FilterDigest>) -> bool {
    &&& origin.import() is None
    &&& exists|from: ForkOrigin| #[trigger] origin.comes_from(from)
        && (from.cut_at() matches Some(point) && as_signed(point, catalog, shown))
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

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.starts_at().filter))]
    pub fn filter(self) -> Option<FilterDigest> { self.point.filter }

    /// The genesis of a child of `origin` on `catalog`. `shown` is the digest of the filter that the entry shows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == may_start(origin, catalog, shown),
        out matches Ok(genesis) ==> {
            &&& genesis.birth() == origin && genesis.reads() == catalog
            &&& as_signed(genesis.starts_at(), catalog, shown)
            &&& forall|from: ForkOrigin| #[trigger] origin.comes_from(from) ==> from.cut_at() == Some(genesis.starts_at())
        },
    ))]
    pub(super) fn check(origin: ForkedBirth, catalog: ForkCatalog, shown: Option<FilterDigest>) -> Result<Self> {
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
        let opened = match (point.filter, shown) {
            (None, None) => true,
            (Some(signed), Some(shown)) => {
                let same = signed.0 == shown.0;
                #[cfg(verus_keep_ghost)]
                proof! {
                    if same { assert(signed.0@ =~= shown.0@); }
                    if signed.0@ == shown.0@ { assert(signed.0 =~= shown.0); }
                }
                same
            }
            _ => false,
        };
        if !opened { return Err(super::unopened_filter()); }
        #[cfg(verus_keep_ghost)]
        proof! { let _ = (origin.comes_from(from), from.cut_at()); }
        Ok(Self { origin, catalog, point })
    }
}

/// Whether a fork genesis entry holds exactly the catalog section and (when present) its filter opening section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (sections == 1 + if has_opening { 1usize } else { 0usize }),
))]
pub fn genesis_section_count_valid(sections: usize, has_opening: bool) -> bool {
    let expected: usize = if has_opening { 2 } else { 1 };
    sections == expected
}
