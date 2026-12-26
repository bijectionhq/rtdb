//! An unchanged guard is judged from the images of the slices a row's edits moved.

use super::moves::{an_unmet_slice_stays, basis_slice, disjoint, met, moved, recorded, whole_run, Change, Moved, Slice, Source};
use super::row_changes::{at_basis, at_head, pictured, row_changes, Image, Past, Span};
use super::row_history::{changed_slices, handed, kept, pasts, settled, Changed, Stored};
use super::statement::only_images_moved;
use vstd::prelude::*;

verus! {

fn a_later_clock_cannot_add_a_withdrawal(first: i64, last: i64, expiry: i64)
    requires first <= last,
{
    let admitted = crate::liveness::witness_held(None, expiry);
    let early = crate::liveness::witness_held(Some(first), expiry);
    let late = crate::liveness::witness_held(Some(last), expiry);
    let live = crate::liveness::ends_by_time(Some(expiry), last);
    assert(admitted && (late == live));
    assert(late ==> early);
    assert(expiry <= last ==> !late);
}

/// CHANGE-IMAGES-1: where a filter selects no image, it selects the same slices at the basis and at the head. A row's
/// payload and its slice's exact bounds are all a filter reads, so its answer over this row did not change.
fn a_filter_that_selects_no_image_did_not_change(
    basis: &[(i64, i64)], edits: &[Change], selects: Ghost<spec_fn(Slice) -> bool>,
) -> (out: Vec<Moved>)
    requires disjoint(basis@),
    ensures
        (forall|j: int| 0 <= j < out@.len() ==> !selects@((#[trigger] out@[j]).slice)) ==> {
            &&& forall|slice: Slice| #[trigger] whole_run(basis@, edits@, slice) && selects@(slice)
                ==> exists|i: int| 0 <= i < basis@.len() && slice == #[trigger] basis_slice(basis@, i)
            &&& forall|i: int| 0 <= i < basis@.len() && selects@(#[trigger] basis_slice(basis@, i))
                ==> whole_run(basis@, edits@, basis_slice(basis@, i))
        },
{
    let out = moved(basis, edits);
    let all = basis.len();
    proof {
        let count = edits@.len() as int;
        if forall|j: int| 0 <= j < out@.len() ==> !selects@((#[trigger] out@[j]).slice) {
            assert forall|slice: Slice| recorded(out@, slice, count) implies !#[trigger] selects@(slice) by {
                let j = choose|j: int| 0 <= j < out@.len() && (#[trigger] out@[j]).slice == slice && out@[j].edit < count;
                assert(!selects@(out@[j].slice));
            }
            assert forall|slice: Slice| #[trigger] whole_run(basis@, edits@, slice) && selects@(slice) implies
                exists|i: int| 0 <= i < basis@.len() && slice == #[trigger] basis_slice(basis@, i) by {
                assert(!recorded(out@, slice, count));
                let i = match slice.source { Source::Basis(i) => i as int, Source::Put(_) => 0 };
                assert(slice == basis_slice(basis@, i));
            }
            assert forall|i: int| 0 <= i < basis@.len() && selects@(#[trigger] basis_slice(basis@, i)) implies
                whole_run(basis@, edits@, basis_slice(basis@, i)) by {
                assert(basis@.len() == all);
                assert(!recorded(out@, basis_slice(basis@, i), count));
                if met(basis@[i], edits@, count) { assert(recorded(out@, basis_slice(basis@, i), count)); }
                an_unmet_slice_stays(basis@, edits@, i);
            }
        }
    }
    out
}

spec fn shown_before(basis: Seq<(i64, i64)>, slice: Slice) -> bool {
    exists|i: int| 0 <= i < basis.len() && slice == #[trigger] basis_slice(basis, i)
}

/// CHANGE-IMAGES-3: a slice shown at only one of the basis and the head is an image.
fn every_moved_slice_is_an_image(basis: &[(i64, i64)], edits: &[Change]) -> (out: Vec<Moved>)
    requires disjoint(basis@),
    ensures only_images_moved(
        |slice: Slice| shown_before(basis@, slice),
        |slice: Slice| whole_run(basis@, edits@, slice),
        |slice: Slice| recorded(out@, slice, edits@.len() as int),
    ),
{
    let out = moved(basis, edits);
    let all = basis.len();
    proof {
        let count = edits@.len() as int;
        assert forall|slice: Slice| shown_before(basis@, slice) && !#[trigger] whole_run(basis@, edits@, slice)
            implies recorded(out@, slice, count) by {
            let i = choose|i: int| 0 <= i < basis@.len() && slice == #[trigger] basis_slice(basis@, i);
            assert(basis@.len() == all);
            if !met(basis@[i], edits@, count) { an_unmet_slice_stays(basis@, edits@, i); }
        }
        assert forall|slice: Slice| #[trigger] whole_run(basis@, edits@, slice) && !shown_before(basis@, slice)
            implies recorded(out@, slice, count) by {
            if !recorded(out@, slice, count) {
                let i = match slice.source { Source::Basis(i) => i as int, Source::Put(_) => 0 };
                assert(slice == basis_slice(basis@, i));
            }
        }
    }
    out
}

/// CHANGE-IMAGES-2: every image carries the position of an edit after the basis, so none is taken for an earlier change.
fn an_image_has_its_edits_position(basis: &[(i64, i64)], edits: &[Change], positions: &[u64], since: u64) -> (out: Vec<u64>)
    requires
        disjoint(basis@),
        positions@.len() == edits@.len(),
        forall|k: int| 0 <= k < positions@.len() ==> since < #[trigger] positions@[k],
    ensures forall|j: int| 0 <= j < out@.len() ==> since < #[trigger] out@[j],
{
    let images = moved(basis, edits);
    let mut out: Vec<u64> = Vec::new();
    let mut j = 0;
    while j < images.len()
        invariant
            j <= images@.len(),
            positions@.len() == edits@.len(),
            forall|k: int| 0 <= k < images@.len() ==> (#[trigger] images@[k]).edit < edits@.len(),
            forall|k: int| 0 <= k < positions@.len() ==> since < #[trigger] positions@[k],
            forall|k: int| 0 <= k < out@.len() ==> since < #[trigger] out@[k],
        decreases images@.len() - j,
    {
        out.push(positions[images[j].edit]);
        j += 1;
    }
    out
}

/// CHANGE-IMAGES-4: of one row's whole history, a slice shown at only one of the basis and the head is an image of a
/// change after the basis. What an erase after the basis took is among them.
fn a_rows_images_are_all_that_its_history_changed(
    history: &[Past], basis: usize, positions: &[u64], erased: Option<u64>, since: u64,
) -> (out: Option<Vec<Image>>)
    ensures out matches Some(images) ==> only_images_moved(
        |slice: Span| at_basis(history@, basis as int, slice),
        |slice: Span| at_head(history@, slice),
        |slice: Span| pictured(images@, since, slice),
    ),
{
    row_changes(history, basis, positions, erased, since)
}

/// CHANGE-IMAGES-5: of the versions that were read of a row, every slice that the basis and the predecessor do not share is
/// handed to the judge with the payload of its own version, at a change after the basis.
fn the_slices_handed_over_are_all_that_changed<'a, W>(stored: &'a [Stored<W>], clock: i64, since: u64, superseded: bool)
    -> (out: Option<Vec<Changed<'a, W>>>)
    ensures out matches Some(changed) ==> {
        &&& only_images_moved(
            |slice: Span| at_basis(pasts(stored@, clock), settled(stored@) as int, slice),
            |slice: Span| at_head(pasts(stored@, clock), slice),
            |slice: Span| handed(changed@, stored@, since, slice),
        )
        &&& forall|slice: Span| #[trigger] handed(changed@, stored@, since, slice) ==> slice.version < kept(stored@).len()
    },
{
    changed_slices(stored, clock, since, superseded)
}

}
