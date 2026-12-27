// What replay and a reader of a child rely on when a genesis entry was accepted.

use crate::{birth::*, coord::DatabaseId, fork_genesis::*};
use vstd::prelude::*;

verus! {

// LAW: an accepted genesis reads the catalog at the time that the parent signed, or leaves the time to the signature.
fn no_other_time_is_read(origin: ForkedBirth, catalog: ForkCatalog) {
    let accepted = ForkGenesis::check(origin, catalog);
    let from = origin.origin();
    proof {
        if accepted is Ok && catalog.cap_time is Some {
            assert(from.cut_at() is Some);
            assert(catalog.cap_time->0 == from.cut_at()->0.cut.system_time.0);
        }
    }
}

// LAW: the opening frame stands on a line covering every version through the signed cut.
fn an_open_line_covers_the_signed_version(
    origin: ForkedBirth, catalog: ForkCatalog, position: u64, place: LinePlace,
) -> (out: Option<u64>)
    ensures out matches Some(version) ==> position == 1 && place.one_line() && version as int <= place.offset as int,
{
    let Ok(genesis) = ForkGenesis::check(origin, catalog) else { return None; };
    if !origin.opens_line(position, place) { return None; }
    let from = origin.origin();
    assert(from.cut_at() == Some(genesis.starts_at()));
    Some(genesis.selected_version().0)
}

// LAW: a child of a parent without any commit and an import have no catalog to start on.
fn no_catalog_without_a_signed_cut(origin: ForkedBirth, catalog: ForkCatalog) {
    let accepted = ForkGenesis::check(origin, catalog);
    let unsigned = origin.point().is_none();
    let imported = origin.import_cut().is_some();
    let from = origin.origin();
    assert(unsigned || imported ==> accepted is Err);
}

// LAW: the genesis names the parent and the version of the signed cut.
fn the_genesis_names_the_signed_cut(origin: ForkedBirth, catalog: ForkCatalog) {
    let from = origin.origin();
    if let Ok(genesis) = ForkGenesis::check(origin, catalog) {
        let parent: DatabaseId = genesis.parent();
        let version = genesis.selected_version();
        assert(from.cut_at() matches Some(point) && point.cut.basis.database == parent && point.cut.basis.version == version);
    }
}

}
