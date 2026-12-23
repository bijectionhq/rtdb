//! What the Verus laws establish for one served page, in the terms of `RTDB.Read.ServedPage`.
//!
//! The areas `primary_walk`, `root_cover` and `visible_slices` prove these statements of the production decisions. The
//! link area `served_page` translates them to Lean and derives each field of `Served` from them.

#[allow(unused_imports)]
use vstd::prelude::*;

verus! {

/// Every key the page reports is one the read selects.
// lean-link: served_page = RTDB.Read.PageLaws.ReportsOnly
pub open spec fn reports_only(selected: spec_fn(Seq<u8>) -> bool, reported: spec_fn(Seq<u8>) -> bool) -> bool {
    forall|key: Seq<u8>| #[trigger] reported(key) ==> selected(key)
}

/// The page reports every key it selects that a layer of the store holds.
// lean-link: served_page = RTDB.Read.PageLaws.ReportsEvery
pub open spec fn reports_every(
    selected: spec_fn(Seq<u8>) -> bool, stored: spec_fn(Seq<u8>) -> bool, reported: spec_fn(Seq<u8>) -> bool,
) -> bool {
    forall|key: Seq<u8>| selected(key) && #[trigger] stored(key) ==> reported(key)
}

/// A layer holds every key written at a position up to the cut.
// lean-link: served_page = RTDB.Read.PageLaws.StoresEvery
pub open spec fn stores_every(written: spec_fn(Seq<u8>, nat) -> bool, stored: spec_fn(Seq<u8>) -> bool, cut: u64) -> bool {
    forall|key: Seq<u8>, position: nat| #[trigger] written(key, position) && position <= cut ==> stored(key)
}

/// A version is its valid time `[0, 1)`, whether it erases the row, and its commit position.
// lean-link: served_page = RTDB.Read.PageLaws.Defines
// lean-link: compaction_step
pub open spec fn defined_by(version: (i64, i64, bool, u64), at: int) -> bool {
    version.2 || (version.0 <= at && at < version.1)
}

/// Of the versions the cut admits, newest first, the one at `index` is the newest that defines the instant.
// lean-link: served_page = RTDB.Read.PageLaws.Newest
pub open spec fn newest(versions: Seq<(i64, i64, bool, u64)>, cut: u64, index: int, at: int) -> bool {
    &&& 0 <= index && index < versions.len()
    &&& versions[index].3 <= cut
    &&& defined_by(versions[index], at)
    &&& forall|newer: int| 0 <= newer && newer < index && (#[trigger] versions[newer]).3 <= cut
            ==> !defined_by(versions[newer], at)
}

/// The reader keeps the newest version of every instant from `from` until `to`.
// lean-link: served_page = RTDB.Read.PageLaws.KeepsNewest
pub open spec fn keeps_newest(
    versions: Seq<(i64, i64, bool, u64)>, cut: u64, kept: spec_fn(int) -> bool, from: int, to: int,
) -> bool {
    forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at) ==> kept(index)
}

}
