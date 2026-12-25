//! The refinement of a cover: which cells stay when a cell is split.
//!
//! A cell leaves the cover only when its target misses it, or when its four children take its place. So every leaf that
//! the target wants stays under a kept cell (`refine`), and at most `max_cells` are kept.
//! `verification/verus/spatial_key` mounts this file.

#![allow(unexpected_cfgs)]

use super::CellId;

#[cfg(verus_keep_ghost)]
use super::{cell, over};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a cell stands to a cover's target.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CellRelation {
    /// Nothing of the target is in the cell.
    Misses,
    /// The target is in part of the cell, or may be.
    Meets,
    /// The whole cell is in the target.
    Inside,
}

#[cfg(not(verus_keep_ghost))]
pub trait Wanting {}
#[cfg(not(verus_keep_ghost))]
impl<T> Wanting for T {}
#[cfg(not(verus_keep_ghost))]
pub trait Waiting {}
#[cfg(not(verus_keep_ghost))]
impl<T> Waiting for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// The leaves that the target has a position in.
pub trait Wanting {
    spec fn wants(&self, leaf: u64) -> bool;
}

/// The cells that wait to be split.
pub trait Waiting {
    spec fn waits(&self, raw: u64) -> bool;
    spec fn count(&self) -> nat;
}

/// A leaf of one of the six faces.
pub open spec fn is_leaf(raw: u64) -> bool { raw & 1 == 1 && raw < 0x0300_0000_0000_0000 }

pub open spec fn covered(cells: Seq<CellId>, leaf: u64) -> bool {
    exists|i: int| 0 <= i < cells.len() && over((#[trigger] cells[i]).id(), leaf)
}

pub open spec fn all_cells(cells: Seq<CellId>) -> bool { forall|i: int| 0 <= i < cells.len() ==> cell((#[trigger] cells[i]).id()) }

spec fn awaited<F: Waiting>(frontier: F, leaf: u64) -> bool { exists|raw: u64| #[trigger] frontier.waits(raw) && over(raw, leaf) }

proof fn more_cover(before: Seq<CellId>, after: Seq<CellId>, leaf: u64)
    requires
        covered(before, leaf), before.len() <= after.len(),
        forall|i: int| 0 <= i < before.len() ==> #[trigger] after[i] == before[i],
    ensures covered(after, leaf),
{
    let i = choose|i: int| 0 <= i < before.len() && over((#[trigger] before[i]).id(), leaf);
    assert(after[i] == before[i]);
}

}

/// Tells how cells stand to the target of one cover. The first failure ends the cover.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Relates<E>: Wanting {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cell(id.id()),
        ensures
            forall|leaf: u64| #[trigger] final(self).wants(leaf) == old(self).wants(leaf),
            out matches Ok(CellRelation::Misses) ==>
                forall|leaf: u64| is_leaf(leaf) && #[trigger] over(id.id(), leaf) ==> !old(self).wants(leaf),
    ))]
    fn relate(&mut self, id: CellId) -> Result<CellRelation, E>;

    /// Accounts for a choice among one more than `waiting` cells.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures forall|leaf: u64| #[trigger] final(self).wants(leaf) == old(self).wants(leaf)))]
    fn chosen(&mut self, waiting: usize) -> Result<(), E>;
}

/// The cells still to be split, in the order in which they are.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Frontier: Waiting {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.count()))]
    fn waiting(&self) -> usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).count() == old(self).count() + 1,
            forall|raw: u64| #[trigger] final(self).waits(raw) == (old(self).waits(raw) || raw == id.id()),
    ))]
    fn add(&mut self, id: CellId);

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None ==> {
            &&& old(self).count() == 0 && final(self).count() == 0
            &&& forall|raw: u64| !#[trigger] old(self).waits(raw)
            &&& forall|raw: u64| !#[trigger] final(self).waits(raw)
        },
        out matches Some(id) ==> {
            &&& old(self).waits(id.id()) && final(self).count() + 1 == old(self).count()
            &&& forall|raw: u64| #[trigger] old(self).waits(raw) ==> raw == id.id() || final(self).waits(raw)
            &&& forall|raw: u64| #[trigger] final(self).waits(raw) ==> old(self).waits(raw)
        },
    ))]
    fn next(&mut self) -> Option<CellId>;
}

/// Refines the six faces against `target` into at most `max_cells` cells. `frontier` is empty at first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        6 <= max_cells, old(frontier).count() == 0, forall|raw: u64| !#[trigger] old(frontier).waits(raw),
    ensures
        out matches Ok(kept) ==> all_cells(kept@) && kept@.len() <= max_cells
            && forall|leaf: u64| is_leaf(leaf) && #[trigger] old(target).wants(leaf) ==> covered(kept@, leaf),
))]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
pub(super) fn refine<E, T: Relates<E>, F: Frontier>(target: &mut T, frontier: &mut F, max_cells: usize) -> Result<Vec<CellId>, E> {
    let mut kept: Vec<CellId> = Vec::with_capacity(max_cells);
    let faces = CellId::faces();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 6, 6 <= max_cells, kept@.len() + frontier.count() <= at, all_cells(kept@),
            forall|raw: u64| #[trigger] frontier.waits(raw) ==> cell(raw),
            forall|k: int| 0 <= k < 6 ==> cell((#[trigger] faces@[k]).id()),
            forall|leaf: u64| #[trigger] target.wants(leaf) == old(target).wants(leaf),
            forall|leaf: u64, k: int| is_leaf(leaf) && old(target).wants(leaf) && 0 <= k < at && #[trigger] over(faces@[k].id(), leaf)
                ==> covered(kept@, leaf) || awaited(*frontier, leaf),
    ))]
    while at < 6 {
        let face = faces[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; let ghost waited = *frontier; }
        match target.relate(face) {
            Ok(CellRelation::Misses) => {}
            Ok(CellRelation::Meets) => frontier.add(face),
            Ok(CellRelation::Inside) => kept.push(face),
            Err(error) => return Err(error),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64, k: int| is_leaf(leaf) && old(target).wants(leaf) && 0 <= k < at + 1 && #[trigger] over(faces@[k].id(), leaf)
                implies covered(kept@, leaf) || awaited(*frontier, leaf) by {
                if k < at {
                    if covered(before, leaf) {
                        more_cover(before, kept@, leaf);
                    } else {
                        let raw = choose|raw: u64| #[trigger] waited.waits(raw) && over(raw, leaf);
                        assert(frontier.waits(raw));
                    }
                } else if kept@.len() > before.len() {
                    assert(kept@[before.len() as int] == face);
                } else {
                    assert(frontier.waits(face.id()));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(target).wants(leaf)
            implies covered(kept@, leaf) || awaited(*frontier, leaf) by {
            let k = choose|k: int| 0 <= k < 6 && over((#[trigger] faces@[k]).id(), leaf);
            assert(over(faces@[k].id(), leaf));
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            kept@.len() + frontier.count() <= max_cells, all_cells(kept@),
            forall|raw: u64| #[trigger] frontier.waits(raw) ==> cell(raw),
            forall|leaf: u64| #[trigger] target.wants(leaf) == old(target).wants(leaf),
            forall|leaf: u64| is_leaf(leaf) && #[trigger] old(target).wants(leaf) ==> covered(kept@, leaf) || awaited(*frontier, leaf),
        ensures forall|raw: u64| !#[trigger] frontier.waits(raw),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; let ghost waited = *frontier; }
        let Some(id) = frontier.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rest = *frontier; }
        match target.chosen(frontier.waiting()) { Ok(()) => {}, Err(error) => return Err(error) }
        // A split fits only while its kept children stay within the room left. Once they cannot, the parent stays and the
        // remaining children need no test.
        let room = max_cells - kept.len() - frontier.waiting();
        let parts = match split(target, id, room) { Ok(parts) => parts, Err(error) => return Err(error) };
        match parts {
            None => {
                // Keeping the unsplit parent preserves complete coverage.
                kept.push(id);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(target).wants(leaf)
                        implies covered(kept@, leaf) || awaited(*frontier, leaf) by {
                        if covered(before, leaf) {
                            more_cover(before, kept@, leaf);
                        } else {
                            let raw = choose|raw: u64| #[trigger] waited.waits(raw) && over(raw, leaf);
                            if raw == id.id() { assert(kept@[before.len() as int] == id); } else { assert(rest.waits(raw)); }
                        }
                    }
                }
            }
            Some((inside, boundary)) => {
                let mut next: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        next <= inside@.len(), all_cells(inside@), all_cells(kept@), kept@.len() == before.len() + next,
                        forall|i: int| 0 <= i < before.len() ==> #[trigger] kept@[i] == before[i],
                        forall|i: int| 0 <= i < next ==> kept@[before.len() + i] == #[trigger] inside@[i],
                    decreases inside@.len() - next,
                ))]
                while next < inside.len() {
                    kept.push(inside[next]);
                    next += 1;
                }
                let mut next: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        next <= boundary@.len(), all_cells(boundary@), frontier.count() == rest.count() + next,
                        forall|raw: u64| #[trigger] frontier.waits(raw) ==> cell(raw),
                        forall|raw: u64| #[trigger] rest.waits(raw) ==> frontier.waits(raw),
                        forall|i: int| 0 <= i < next ==> frontier.waits((#[trigger] boundary@[i]).id()),
                    decreases boundary@.len() - next,
                ))]
                while next < boundary.len() {
                    frontier.add(boundary[next]);
                    next += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(target).wants(leaf)
                        implies covered(kept@, leaf) || awaited(*frontier, leaf) by {
                        if covered(before, leaf) {
                            more_cover(before, kept@, leaf);
                        } else {
                            let raw = choose|raw: u64| #[trigger] waited.waits(raw) && over(raw, leaf);
                            if raw != id.id() {
                                assert(rest.waits(raw));
                                assert(frontier.waits(raw));
                            } else if covered(inside@, leaf) {
                                let i = choose|i: int| 0 <= i < inside@.len() && over((#[trigger] inside@[i]).id(), leaf);
                                assert(kept@[before.len() + i] == inside@[i]);
                            } else {
                                assert(covered(boundary@, leaf));
                                let i = choose|i: int| 0 <= i < boundary@.len() && over((#[trigger] boundary@[i]).id(), leaf);
                                assert(frontier.waits(boundary@[i].id()));
                            }
                        }
                    }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(target).wants(leaf) implies covered(kept@, leaf) by {
            assert(!awaited(*frontier, leaf));
        }
    }
    Ok(kept)
}

/// The children of `id` inside the target and those on its boundary, or none where `id` is a leaf or more than `room` of
/// them would stay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell(id.id()),
    ensures
        forall|leaf: u64| #[trigger] final(target).wants(leaf) == old(target).wants(leaf),
        out matches Ok(Some(parts)) ==> {
            &&& all_cells(parts.0@) && all_cells(parts.1@) && parts.0@.len() + parts.1@.len() <= room
            &&& forall|leaf: u64| is_leaf(leaf) && old(target).wants(leaf) && #[trigger] over(id.id(), leaf)
                ==> covered(parts.0@, leaf) || covered(parts.1@, leaf)
        },
))]
fn split<E, T: Relates<E>>(target: &mut T, id: CellId, room: usize) -> Result<Option<(Vec<CellId>, Vec<CellId>)>, E> {
    let Some(children) = id.children() else { return Ok(None) };
    let mut inside: Vec<CellId> = Vec::with_capacity(4);
    let mut boundary: Vec<CellId> = Vec::with_capacity(4);
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 4, all_cells(inside@), all_cells(boundary@), inside@.len() + boundary@.len() <= room,
            inside@.len() + boundary@.len() <= at,
            forall|k: int| 0 <= k < 4 ==> cell((#[trigger] children@[k]).id()),
            forall|leaf: u64| #[trigger] target.wants(leaf) == old(target).wants(leaf),
            forall|leaf: u64, k: int| is_leaf(leaf) && old(target).wants(leaf) && 0 <= k < at && #[trigger] over(children@[k].id(), leaf)
                ==> covered(inside@, leaf) || covered(boundary@, leaf),
        decreases 4 - at,
    ))]
    while at < 4 {
        let child = children[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost within = inside@; let ghost across = boundary@; }
        match target.relate(child) {
            Ok(CellRelation::Misses) => {}
            Ok(CellRelation::Meets) => boundary.push(child),
            Ok(CellRelation::Inside) => inside.push(child),
            Err(error) => return Err(error),
        }
        if inside.len() + boundary.len() > room { return Ok(None); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64, k: int| is_leaf(leaf) && old(target).wants(leaf) && 0 <= k < at + 1 && #[trigger] over(children@[k].id(), leaf)
                implies covered(inside@, leaf) || covered(boundary@, leaf) by {
                if k < at {
                    if covered(within, leaf) { more_cover(within, inside@, leaf); } else { more_cover(across, boundary@, leaf); }
                } else if inside@.len() > within.len() {
                    assert(inside@[within.len() as int] == child);
                } else {
                    assert(boundary@[across.len() as int] == child);
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leaf: u64| is_leaf(leaf) && old(target).wants(leaf) && #[trigger] over(id.id(), leaf)
            implies covered(inside@, leaf) || covered(boundary@, leaf) by {
            assert(over(children@[0].id(), leaf) || over(children@[1].id(), leaf)
                || over(children@[2].id(), leaf) || over(children@[3].id(), leaf));
        }
    }
    Ok(Some((inside, boundary)))
}
