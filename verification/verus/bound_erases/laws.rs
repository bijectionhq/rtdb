//! What a receiving history sees of the erases that the ledgers of its family name.

use std::collections::BTreeMap;

use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::{btree::btree_map_inv, cmp::OrdSpec}};

use crate::{
    bind_step::{Binding, ErasedIids, LedgerBoundary, RowBoundaries}, coord::Version, id::Iid, iid_order::iids_are_ordered,
    mark_compare::marks_are_ordered, mark_step::EraseMark, posting_step::decided_here,
    timestamp::Timestamp,
};

verus! {

/// The keys of an erased version: its row, then its place.
proof fn erased_versions_are_ordered()
    ensures obeys_cmp::<(Iid, EraseMark)>(), obeys_cmp_concrete_eq::<(Iid, EraseMark)>(),
{
    broadcast use group_laws_cmp;
    iids_are_ordered();
    marks_are_ordered();
    assert forall|a: (Iid, EraseMark), b: (Iid, EraseMark)| (#[trigger] a.cmp_spec(&b) == std::cmp::Ordering::Equal) <==> a == b by {
        assert((a.0.cmp_spec(&b.0) == std::cmp::Ordering::Equal) <==> a.0 == b.0);
        assert((a.1.cmp_spec(&b.1) == std::cmp::Ordering::Equal) <==> a.1 == b.1);
    }
}

/// Masks that hold nothing.
fn nothing_is_erased() -> (out: ErasedIids)
    ensures out.well(), out.erased@ == Map::<Iid, EraseMark>::empty(), out.taken@ == Map::<Iid, Timestamp>::empty(),
        out.versions@ == Map::<(Iid, EraseMark), (Timestamp, u64)>::empty(),
{
    proof { iids_are_ordered(); erased_versions_are_ordered(); }
    ErasedIids { erased: BTreeMap::new(), versions: BTreeMap::new(), taken: BTreeMap::new() }
}

/// BOUND-ERASES-1: no entry of any row is passed over. What an entry hides from this history is hidden, and what it names is
/// named, on top of what the masks held.
fn no_entry_is_passed_over<S: Fn([u8; 16]) -> Option<u64>, R: Fn([u8; 16], u64) -> Option<Version>>(
    history: &Binding<S, R>, masks: &mut ErasedIids, rows: &BTreeMap<Iid, RowBoundaries>, found: bool,
)
    requires history.well(), old(masks).well(), btree_map_inv(rows),
    ensures
        forall|iid: Iid, i: int, place: EraseMark| #![trigger rows@[iid].0@[i], final(masks).hides_whole(iid, place)]
            rows@.contains_key(iid) && 0 <= i < rows@[iid].0@.len() && history.hides(rows@[iid].0@[i], found, place)
                ==> final(masks).hides_whole(iid, place),
        forall|iid: Iid, i: int, source: EraseMark| #![trigger rows@[iid].0@[i], final(masks).named(iid, source)]
            rows@.contains_key(iid) && 0 <= i < rows@[iid].0@.len() && history.names(rows@[iid].0@[i], source)
                ==> final(masks).named(iid, source) is Some,
        forall|iid: Iid, place: EraseMark| old(masks).hides_whole(iid, place) ==> #[trigger] final(masks).hides_whole(iid, place),
{
    proof { iids_are_ordered(); }
    let ghost was = *masks;
    history.bind_table(masks, rows, found);
    proof {
        assert forall|iid: Iid, i: int, place: EraseMark| #![trigger rows@[iid].0@[i], masks.hides_whole(iid, place)]
            rows@.contains_key(iid) && 0 <= i < rows@[iid].0@.len() && history.hides(rows@[iid].0@[i], found, place)
                implies masks.hides_whole(iid, place) by {
            assert(history.some_hides(rows@[iid].0@, rows@[iid].0@.len() as int, found, place));
        }
        assert forall|iid: Iid, i: int, source: EraseMark| #![trigger rows@[iid].0@[i], masks.named(iid, source)]
            rows@.contains_key(iid) && 0 <= i < rows@[iid].0@.len() && history.names(rows@[iid].0@[i], source)
                implies masks.named(iid, source) is Some by {
            assert(history.some_names(rows@[iid].0@, rows@[iid].0@.len() as int, source));
        }
        assert forall|iid: Iid, place: EraseMark| was.hides_whole(iid, place) implies #[trigger] masks.hides_whole(iid, place) by {
            if !rows@.contains_key(iid) { assert(masks.same_row(&was, iid)); }
        }
    }
}

/// BOUND-ERASES-2: no live version is hidden. Whatever the masks hide, they hid before or an entry of that very row takes it.
fn nothing_live_is_hidden<S: Fn([u8; 16]) -> Option<u64>, R: Fn([u8; 16], u64) -> Option<Version>>(
    history: &Binding<S, R>, rows: &BTreeMap<Iid, RowBoundaries>, found: bool,
) -> (masks: ErasedIids)
    requires history.well(), btree_map_inv(rows),
    ensures
        forall|iid: Iid, place: EraseMark| #[trigger] masks.hides_whole(iid, place) ==> rows@.contains_key(iid)
            && history.some_hides(rows@[iid].0@, rows@[iid].0@.len() as int, found, place),
        forall|iid: Iid, source: EraseMark| (#[trigger] masks.named(iid, source)) is Some ==> rows@.contains_key(iid)
            && history.some_names(rows@[iid].0@, rows@[iid].0@.len() as int, source),
{
    proof { iids_are_ordered(); }
    let mut masks = nothing_is_erased();
    let ghost was = masks;
    history.bind_table(&mut masks, rows, found);
    proof {
        assert forall|iid: Iid, place: EraseMark| #[trigger] masks.hides_whole(iid, place) implies rows@.contains_key(iid)
            && history.some_hides(rows@[iid].0@, rows@[iid].0@.len() as int, found, place) by {
            assert(!was.hides_whole(iid, place));
            if !rows@.contains_key(iid) { assert(masks.same_row(&was, iid)); }
        }
        assert forall|iid: Iid, source: EraseMark| (#[trigger] masks.named(iid, source)) is Some implies rows@.contains_key(iid)
            && history.some_names(rows@[iid].0@, rows@[iid].0@.len() as int, source) by {
            assert(was.named(iid, source) is None);
            if !rows@.contains_key(iid) { assert(masks.same_row(&was, iid)); }
        }
    }
    masks
}

/// BOUND-ERASES-3: a version that this history wrote after its record of the erase stays, though its clock shows the time of the
/// erase. One that it wrote before is hidden.
proof fn the_record_of_the_erase_divides_its_time<S: Fn([u8; 16]) -> Option<u64>, R: Fn([u8; 16], u64) -> Option<Version>>(
    history: Binding<S, R>, entry: LedgerBoundary, reflected: u64, place: EraseMark,
)
    requires
        entry.target is Whole, !decided_here(history.prefix(entry.issuer), entry.version.0),
        history.reflection(entry.issuer, entry.version.0) == Some(reflected), place.time == entry.time,
    ensures history.hides(entry, false, place) == (place.version < reflected),
{
}

/// BOUND-ERASES-4: an entry of an index that this history inherited, and did not write again, is hidden once an ancestor erased
/// it, though the history has no record of the erase yet. So a fork does not show the key of an erased row in the meantime.
fn an_inherited_entry_does_not_outlive_its_erase<S: Fn([u8; 16]) -> Option<u64>, R: Fn([u8; 16], u64) -> Option<Version>>(
    history: &Binding<S, R>, masks: &mut ErasedIids, rows: &BTreeMap<Iid, RowBoundaries>, iid: Iid, erase: Ghost<int>,
    place: Ghost<EraseMark>,
)
    requires
        history.well(), old(masks).well(), btree_map_inv(rows),
        rows@.contains_key(iid), 0 <= erase@ < rows@[iid].0@.len(),
        ({
            let entry = rows@[iid].0@[erase@];
            &&& entry.target is Whole
            &&& !decided_here(history.prefix(entry.issuer), entry.version.0)
            &&& place@.time.0 <= entry.time.0
            &&& history.reflection(entry.issuer, entry.version.0) matches Some(at) ==> place@.version < at
        }),
    ensures final(masks).hides_whole(iid, place@),
{
    proof { iids_are_ordered(); }
    history.bind_table(masks, rows, false);
    proof {
        assert(history.hides(rows@[iid].0@[erase@], false, place@));
        assert(history.some_hides(rows@[iid].0@, rows@[iid].0@.len() as int, false, place@));
    }
}

}
