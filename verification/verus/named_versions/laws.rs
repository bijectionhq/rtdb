//! What a table's masks tell of the versions of one row that erases named.

use vstd::prelude::*;

use crate::{
    id::Iid, keyed::Ascending, mark_step::EraseMark, named_walk::{NamedKey, all_named, any, ascends, first_named, tells_of},
    timestamp::Timestamp,
};

verus! {

/// NAMED-VERSIONS-1: a row of which an erase named a version is never answered with "none", whatever the place of the version.
fn a_named_row_is_never_told_as_unnamed<M: Ascending<NamedKey, (Timestamp, u64)>>(versions: &M, iid: Iid) -> (out: bool)
    ensures out == exists|place: EraseMark| #[trigger] versions.held((iid, place)) is Some,
{
    let found = first_named(versions, iid, None, any);
    proof {
        if found is None {
            assert forall|place: EraseMark| !(#[trigger] versions.held((iid, place)) is Some) by {
                if versions.held((iid, place)) is Some {
                    assert(call_ensures(any, (place, versions.held((iid, place))->Some_0.1), false));
                }
            }
        }
    }
    found.is_some()
}

/// NAMED-VERSIONS-2: a row counts as untouched since a cut only if each erase that named a version of it before the cut came at the
/// cut or earlier.
fn no_erase_since_the_cut_is_passed_over<M: Ascending<NamedKey, (Timestamp, u64)>>(versions: &M, iid: Iid, cut: u64) -> (out: bool)
    ensures out == exists|place: EraseMark| #[trigger] versions.held((iid, place)) is Some
        && place.version <= cut && versions.held((iid, place))->Some_0.1 > cut,
{
    let since = |place: EraseMark, admitted: u64| -> (said: bool) ensures said == (place.version <= cut && admitted > cut)
        { place.version <= cut && admitted > cut };
    let found = first_named(versions, iid, None, since);
    proof {
        if found is None {
            assert forall|place: EraseMark| #[trigger] versions.held((iid, place)) is Some
                implies !(place.version <= cut && versions.held((iid, place))->Some_0.1 > cut) by {
                assert(call_ensures(since, (place, versions.held((iid, place))->Some_0.1), false));
            }
        }
    }
    found.is_some()
}

/// NAMED-VERSIONS-3: the list has every named version of the row, no version twice, and nothing where the row has none.
fn a_row_is_told_each_named_version_once<M: Ascending<NamedKey, (Timestamp, u64)>>(
    versions: &M, iid: Iid, Ghost(place): Ghost<EraseMark>,
) -> (out: Vec<(EraseMark, u64)>)
    ensures
        versions.held((iid, place)) is Some <==> exists|i: int| 0 <= i < out@.len() && (#[trigger] out@[i]).0 == place,
        forall|i: int, j: int| 0 <= i < j < out@.len() ==> (#[trigger] out@[i]).0 != (#[trigger] out@[j]).0,
{
    let out = all_named(versions, iid);
    proof {
        if versions.held((iid, place)) is Some {
            let admitted = versions.held((iid, place))->Some_0.1;
            assert(tells_of(out@, place, admitted));
            let i = choose|i: int| 0 <= i < out@.len() && #[trigger] out@[i] == (place, admitted);
            assert(out@[i].0 == place);
        }
        assert(ascends(out@));
    }
    out
}

}
