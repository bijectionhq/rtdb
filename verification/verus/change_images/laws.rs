//! An unchanged guard is judged from the images of the slices a row's edits moved.

use super::moves::{basis_slice, disjoint, met, meets, moved, recorded, shows, whole_run, unmet_shows, Change, Moved, Slice, Source};
use super::statement::only_images_moved;
use vstd::prelude::*;

verus! {

/// A slice of the basis shows nowhere outside its own bounds.
proof fn shows_inside(basis: Seq<(i64, i64)>, edits: Seq<Change>, count: int, at: int, i: usize)
    requires shows(basis, edits, count, at, Source::Basis(i)),
    ensures i < basis.len(), basis[i as int].0 <= at < basis[i as int].1,
    decreases count,
{
    if count > 0 { shows_inside(basis, edits, count - 1, at, i); }
}

/// A slice of the basis that no edit met is a whole run after the edits, as it was before them.
proof fn an_unmet_slice_stays(basis: Seq<(i64, i64)>, edits: Seq<Change>, i: int)
    requires
        disjoint(basis),
        0 <= i < basis.len() <= usize::MAX,
        !met(basis[i], edits, edits.len() as int),
    ensures whole_run(basis, edits, basis_slice(basis, i)),
{
    let slice = basis_slice(basis, i);
    let count = edits.len() as int;
    assert(basis[i].0 < basis[i].1);
    assert forall|at: int| slice.lo <= at < slice.hi implies #[trigger] shows(basis, edits, count, at, slice.source) by {
        unmet_shows(basis, edits, count, i, at);
    }
    if shows(basis, edits, count, slice.lo - 1, slice.source) { shows_inside(basis, edits, count, slice.lo - 1, i as usize); }
    if shows(basis, edits, count, slice.hi as int, slice.source) { shows_inside(basis, edits, count, slice.hi as int, i as usize); }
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
                let i = slice.source->Basis_0 as int;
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
                let i = slice.source->Basis_0 as int;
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

}
