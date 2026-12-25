//! Which boxes an index of arcs holds, and which arc each of them stands for.
//!
//! Round the earth one arc has several boxes there, a turn apart. An arc is found where one of its boxes is, and two arcs are a
//! pair where any of their boxes meet. `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use crate::boxes::{Bounds, turns};

#[cfg(verus_keep_ghost)]
use crate::{boxes::tried, float::{ieee, rounds_in_order}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What stands from `from` to `to` are the boxes to try for `b`, and all belong to `owner`.
pub open spec fn stands(geographic: bool, b: Bounds, packed: Seq<Bounds>, owners: Seq<usize>, owner: int, from: int, to: int) -> bool {
    &&& 0 <= from <= to <= packed.len() && to <= owners.len()
    &&& forall|i: int| from <= i < to ==> #[trigger] owners[i] == owner
    &&& !geographic ==> packed.subrange(from, to) == seq![b]
    &&& geographic && rounds_in_order() ==> tried(b, packed.subrange(from, to))
}

pub open spec fn has_boxes(geographic: bool, b: Bounds, packed: Seq<Bounds>, owners: Seq<usize>, owner: int) -> bool {
    exists|from: int, to: int| #[trigger] stands(geographic, b, packed, owners, owner, from, to)
}

/// Every one of the first `count` boxes stands in the index.
pub open spec fn all_stand(geographic: bool, boxes: Seq<Bounds>, packed: Seq<Bounds>, owners: Seq<usize>, count: int) -> bool {
    forall|owner: int| 0 <= owner < count ==> #[trigger] has_boxes(geographic, boxes[owner], packed, owners, owner)
}

/// More boxes behind those that stand change nothing of them.
proof fn still_stands(
    geographic: bool, b: Bounds, packed: Seq<Bounds>, owners: Seq<usize>, more: Seq<Bounds>, theirs: Seq<usize>, owner: int, from: int, to: int,
)
    requires
        stands(geographic, b, packed, owners, owner, from, to), packed.len() <= more.len(), owners.len() <= theirs.len(),
        forall|i: int| 0 <= i < packed.len() ==> #[trigger] more[i] == packed[i],
        forall|i: int| 0 <= i < owners.len() ==> #[trigger] theirs[i] == owners[i],
    ensures stands(geographic, b, more, theirs, owner, from, to),
{
    assert(more.subrange(from, to) =~= packed.subrange(from, to));
}

}

/// Every box that an index holds for these ones, and for each the place of the one that it stands for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out.0@.len() == out.1@.len(),
        forall|i: int| 0 <= i < out.1@.len() ==> #[trigger] out.1@[i] < boxes@.len(),
        all_stand(geographic, boxes@, out.0@, out.1@, boxes@.len() as int),
))]
pub(crate) fn images(geographic: bool, boxes: &[Bounds]) -> (Vec<Bounds>, Vec<usize>) {
    let mut packed: Vec<Bounds> = Vec::with_capacity(boxes.len());
    let mut owners: Vec<usize> = Vec::with_capacity(boxes.len());
    let mut owner: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(), owner <= boxes@.len(), packed@.len() == owners@.len(),
            forall|i: int| 0 <= i < owners@.len() ==> #[trigger] owners@[i] < boxes@.len(),
            all_stand(geographic, boxes@, packed@, owners@, owner as int),
        decreases boxes@.len() - owner,
    ))]
    while owner < boxes.len() {
        let tries = turns(geographic, boxes[owner]);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = packed@; let ghost theirs = owners@; }
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= tries@.len(), owner < boxes@.len(), was.len() == theirs.len(),
                packed@.len() == was.len() + at, owners@.len() == was.len() + at,
                forall|i: int| 0 <= i < was.len() ==> #[trigger] packed@[i] == was[i],
                forall|i: int| 0 <= i < was.len() ==> #[trigger] owners@[i] == theirs[i],
                forall|i: int| was.len() <= i < packed@.len() ==> #[trigger] packed@[i] == tries@[i - was.len()],
                forall|i: int| was.len() <= i < owners@.len() ==> #[trigger] owners@[i] == owner,
            decreases tries@.len() - at,
        ))]
        while at < tries.len() {
            packed.push(tries[at]);
            owners.push(owner);
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let start = was.len() as int;
            let end = packed@.len() as int;
            assert(packed@.subrange(start, end) =~= tries@);
            assert(stands(geographic, boxes@[owner as int], packed@, owners@, owner as int, start, end));
            assert forall|o: int| 0 <= o < owner + 1
                implies #[trigger] has_boxes(geographic, boxes@[o], packed@, owners@, o) by {
                if o < owner {
                    assert(has_boxes(geographic, boxes@[o], was, theirs, o));
                    let (from, to) = choose|from: int, to: int| #[trigger] stands(geographic, boxes@[o], was, theirs, o, from, to);
                    still_stands(geographic, boxes@[o], was, theirs, packed@, owners@, o, from, to);
                }
            }
        }
        owner += 1;
    }
    (packed, owners)
}

/// The two arcs for which the boxes at `i` and `k` stand, the first one first. None where they stand for one arc.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < owners@.len(), k < owners@.len(),
    ensures
        out is None <==> owners@[i as int] == owners@[k as int],
        out matches Some((a, b)) ==> a < b && (a == owners@[i as int] && b == owners@[k as int] || a == owners@[k as int] && b == owners@[i as int]),
))]
pub(crate) fn pair_of(owners: &[usize], i: usize, k: usize) -> Option<(usize, usize)> {
    let (a, b) = (owners[i], owners[k]);
    if a < b {
        Some((a, b))
    } else if b < a {
        Some((b, a))
    } else {
        None
    }
}
