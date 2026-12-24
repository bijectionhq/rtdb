// What replay and a reader of a child rely on when a genesis entry was accepted.

use crate::{birth::*, coord::DatabaseId, fork_genesis::*};
use vstd::prelude::*;

verus! {

// LAW: an accepted genesis reads the catalog at the time that the parent signed, or leaves the time to the signature.
fn no_other_time_is_read(origin: ForkedBirth, catalog: ForkCatalog, shown: Option<FilterDigest>) {
    let accepted = ForkGenesis::check(origin, catalog, shown);
    let from = origin.origin();
    proof {
        if accepted is Ok && catalog.cap_time is Some {
            assert(from.cut_at() is Some);
            assert(catalog.cap_time->0 == from.cut_at()->0.cut.system_time.0);
        }
    }
}

// LAW: a filter is shown exactly where one was signed, and it is the signed one. So a child never starts on rows that its
// parent held back without saying so.
fn a_filter_is_shown_where_one_was_signed(origin: ForkedBirth, catalog: ForkCatalog, shown: Option<FilterDigest>) {
    let accepted = ForkGenesis::check(origin, catalog, shown);
    let Some(point) = origin.point() else { return; };
    let from = origin.origin();
    proof {
        if accepted is Ok {
            assert(from.cut_at() == Some(point));
            assert((shown is Some) == (point.filter is Some));
            assert(shown is Some ==> (shown->0).0@ == (point.filter->0).0@);
        }
    }
}

// LAW: a child of a parent without any commit and an import have no catalog to start on.
fn no_catalog_without_a_signed_cut(origin: ForkedBirth, catalog: ForkCatalog, shown: Option<FilterDigest>) {
    let accepted = ForkGenesis::check(origin, catalog, shown);
    let unsigned = origin.point().is_none();
    let imported = origin.import_cut().is_some();
    let from = origin.origin();
    assert(unsigned || imported ==> accepted is Err);
}

// LAW: the genesis names the parent and the version of the signed cut.
fn the_genesis_names_the_signed_cut(origin: ForkedBirth, catalog: ForkCatalog, shown: Option<FilterDigest>) {
    let from = origin.origin();
    if let Ok(genesis) = ForkGenesis::check(origin, catalog, shown) {
        let parent: DatabaseId = genesis.parent();
        let version = genesis.selected_version();
        assert(from.cut_at() matches Some(point) && point.cut.basis.database == parent && point.cut.basis.version == version);
    }
}

}
