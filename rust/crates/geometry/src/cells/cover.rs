//! The refinement of a cover: which cells stay when a cell is split.
//!
//! A cell leaves the cover only when its target misses it, or when its four children take its place. So every leaf that
//! the target wants stays under a kept cell (`refine`), and at most `max_cells` are kept.
//! `verification/verus/spatial_key` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::VecDeque;

use super::CellId;

#[cfg(verus_keep_ghost)]
use super::{before, cell, low, over, quarter_of};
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

/// How [`refine`] tests a cell against the target and accounts for choosing the next cell.
#[derive(Clone, Copy)]
pub(super) struct CoverOps<Relate, Chosen> {
    pub(super) relate: Relate,
    pub(super) chosen: Chosen,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn cover_callable<
    E, T,
    Relate: Fn(T, CellId) -> Result<(T, CellRelation), E>,
    Chosen: Fn(T, usize) -> Result<T, E>,
>(ops: CoverOps<Relate, Chosen>) -> bool {
    &&& forall|t: T, id: CellId| cell(id.id()) ==> #[trigger] ops.relate.requires((t, id))
    &&& forall|t: T, waiting: usize| #[trigger] ops.chosen.requires((t, waiting))
}

pub(super) open spec fn cover_ops<
    E, T,
    Relate: Fn(T, CellId) -> Result<(T, CellRelation), E>,
    Chosen: Fn(T, usize) -> Result<T, E>,
>(ops: CoverOps<Relate, Chosen>, wants: spec_fn(u64) -> bool) -> bool {
    &&& cover_callable(ops)
    &&& forall|t: T, id: CellId, out: Result<(T, CellRelation), E>|
        cell(id.id()) && #[trigger] ops.relate.ensures((t, id), out) ==> match out {
            Ok((_, CellRelation::Misses)) => forall|leaf: u64| is_leaf(leaf) && #[trigger] over(id.id(), leaf) ==> !wants(leaf),
            _ => true,
        }
}

/// A leaf of one of the six faces.
pub open spec fn is_leaf(raw: u64) -> bool { raw & 1 == 1 && raw < 0x0300_0000_0000_0000 }

pub open spec fn covered(cells: Seq<CellId>, leaf: u64) -> bool {
    exists|i: int| 0 <= i < cells.len() && over((#[trigger] cells[i]).id(), leaf)
}

pub open spec fn all_cells(cells: Seq<CellId>) -> bool { forall|i: int| 0 <= i < cells.len() ==> cell((#[trigger] cells[i]).id()) }

proof fn more_cover(before: Seq<CellId>, after: Seq<CellId>, leaf: u64)
    requires
        covered(before, leaf), before.len() <= after.len(),
        forall|i: int| 0 <= i < before.len() ==> #[trigger] after[i] == before[i],
    ensures covered(after, leaf),
{
    let i = choose|i: int| 0 <= i < before.len() && over((#[trigger] before[i]).id(), leaf);
    assert(after[i] == before[i]);
}

/// The cell `a` is split before `b`: it is one level coarser, or of the same level and lower.
pub open spec fn ahead(a: u64, b: u64) -> bool { before(a, b) || low(a) == 4 * low(b) && b + low(b) <= a - low(a) }

/// The queue has each cell before every one that is split after it.
pub open spec fn in_turn(cells: Seq<CellId>) -> bool {
    forall|i: int, j: int| 0 <= i < j < cells.len() ==> ahead((#[trigger] cells[i]).id(), (#[trigger] cells[j]).id())
}

proof fn joined_last(cells: Seq<CellId>, last: CellId)
    requires in_turn(cells), forall|i: int| 0 <= i < cells.len() ==> ahead((#[trigger] cells[i]).id(), last.id()),
    ensures in_turn(cells.push(last)),
{
    let all = cells.push(last);
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies ahead((#[trigger] all[i]).id(), (#[trigger] all[j]).id()) by {
        assert(all[i] == cells[i]);
        if j < cells.len() { assert(all[j] == cells[j]); }
    }
}

/// The children of the first cell come after every cell that waits behind it.
proof fn children_are_last(first: u64, waiting: u64, child: u64)
    requires ahead(first, waiting), quarter_of(first, child),
    ensures ahead(waiting, child),
{
}

/// What a queue covers is under its first cell or under the rest.
proof fn first_or_rest(all: Seq<CellId>, rest: Seq<CellId>, leaf: u64)
    requires covered(all, leaf), !covered(rest, leaf), all.len() > 0, rest == all[1..],
    ensures over(all[0].id(), leaf),
{
    let i = choose|i: int| 0 <= i < all.len() && over((#[trigger] all[i]).id(), leaf);
    if i > 0 { assert(rest[i - 1] == all[i]); }
}

}

/// Refines the six faces against the target into at most `max_cells` cells: coarse cells first, and those of one level by id.
/// A queue has that order (`in_turn`): the faces join it by id, and the children of a cell behind every cell of its own level.
/// Stored covers rest on it, because it says which cells are split before the room is used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 6 <= max_cells, cover_callable(ops),
    ensures
        out matches Ok(kept) ==> all_cells(kept@) && kept@.len() <= max_cells
            && forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) ==>
                forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf) ==> covered(kept@, leaf),
))]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
pub(super) fn refine<
    E, T,
    Relate: Copy + Fn(T, CellId) -> Result<(T, CellRelation), E>,
    Chosen: Copy + Fn(T, usize) -> Result<T, E>,
>(mut state: T, max_cells: usize, ops: CoverOps<Relate, Chosen>) -> Result<Vec<CellId>, E> {
    let mut kept: Vec<CellId> = Vec::with_capacity(max_cells);
    let mut waiting: VecDeque<CellId> = VecDeque::with_capacity(max_cells);
    let faces = CellId::faces();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cover_callable(ops),
            at <= 6, 6 <= max_cells, kept@.len() + waiting@.len() <= at, all_cells(kept@), all_cells(waiting@),
            forall|k: int| 0 <= k < 6 ==> cell((#[trigger] faces@[k]).id()), in_turn(waiting@),
            forall|k: int, m: int| 0 <= k < m < 6 ==> before((#[trigger] faces@[k]).id(), (#[trigger] faces@[m]).id()),
            forall|i: int, k: int| 0 <= i < waiting@.len() && at <= k < 6 ==> before((#[trigger] waiting@[i]).id(), (#[trigger] faces@[k]).id()),
            forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) ==>
                forall|leaf: u64, k: int| is_leaf(leaf) && wants(leaf) && 0 <= k < at && #[trigger] over(faces@[k].id(), leaf)
                    ==> covered(kept@, leaf) || covered(waiting@, leaf),
        decreases 6 - at,
    ))]
    while at < 6 {
        let face = faces[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; let ghost waited = waiting@; }
        match (ops.relate)(state, face) {
            Ok((next, CellRelation::Misses)) => { state = next; }
            Ok((next, CellRelation::Meets)) => { state = next; waiting.push_back(face); }
            Ok((next, CellRelation::Inside)) => { state = next; kept.push(face); }
            Err(error) => return Err(error),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
                forall|leaf: u64, k: int| is_leaf(leaf) && wants(leaf) && 0 <= k < at + 1 && #[trigger] over(faces@[k].id(), leaf)
                    ==> covered(kept@, leaf) || covered(waiting@, leaf) by {
                assert forall|leaf: u64, k: int| is_leaf(leaf) && wants(leaf) && 0 <= k < at + 1 && #[trigger] over(faces@[k].id(), leaf)
                    implies covered(kept@, leaf) || covered(waiting@, leaf) by {
                    if k < at {
                        if covered(before, leaf) { more_cover(before, kept@, leaf); } else { more_cover(waited, waiting@, leaf); }
                    } else if kept@.len() > before.len() {
                        assert(kept@[before.len() as int] == face);
                    } else {
                        assert(waiting@[waited.len() as int] == face);
                    }
                }
            }
            if waiting@.len() > waited.len() {
                assert(faces@[at as int] == face);
                joined_last(waited, face);
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
            forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf)
                ==> covered(kept@, leaf) || covered(waiting@, leaf) by {
            assert forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf)
                implies covered(kept@, leaf) || covered(waiting@, leaf) by {
                let k = choose|k: int| 0 <= k < 6 && over((#[trigger] faces@[k]).id(), leaf);
                assert(over(faces@[k].id(), leaf));
            }
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cover_callable(ops),
            kept@.len() + waiting@.len() <= max_cells, all_cells(kept@), all_cells(waiting@), in_turn(waiting@),
            forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) ==>
                forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf) ==> covered(kept@, leaf) || covered(waiting@, leaf),
        ensures waiting@.len() == 0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; let ghost waited = waiting@; }
        let Some(id) = waiting.pop_front() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rest = waiting@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(cell(waited[0].id()));
            assert forall|i: int| 0 <= i < rest.len() implies cell((#[trigger] rest[i]).id()) by { assert(rest[i] == waited[i + 1]); }
            assert forall|i: int, j: int| 0 <= i < j < rest.len() implies ahead((#[trigger] rest[i]).id(), (#[trigger] rest[j]).id()) by {
                assert(rest[i] == waited[i + 1] && rest[j] == waited[j + 1]);
            }
            assert forall|i: int| 0 <= i < rest.len() implies ahead(id.id(), (#[trigger] rest[i]).id()) by {
                assert(rest[i] == waited[i + 1] && id == waited[0]);
            }
        }
        state = match (ops.chosen)(state, waiting.len()) { Ok(next) => next, Err(error) => return Err(error) };
        // A split fits only while its kept children stay within the room left. Once they cannot, the parent stays and the
        // remaining children need no test.
        let room = max_cells - kept.len() - waiting.len();
        let (next, parts) = match split(state, id, room, ops) { Ok(out) => out, Err(error) => return Err(error) };
        state = next;
        match parts {
            None => {
                // Keeping the unsplit parent preserves complete coverage.
                kept.push(id);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
                        forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf)
                            ==> covered(kept@, leaf) || covered(waiting@, leaf) by {
                        assert forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf)
                            implies covered(kept@, leaf) || covered(waiting@, leaf) by {
                            if covered(before, leaf) {
                                more_cover(before, kept@, leaf);
                            } else if !covered(rest, leaf) {
                                first_or_rest(waited, rest, leaf);
                                assert(kept@[before.len() as int] == id);
                            }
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
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int, k: int| 0 <= i < rest.len() && 0 <= k < boundary@.len()
                        implies ahead((#[trigger] rest[i]).id(), (#[trigger] boundary@[k]).id()) by {
                        children_are_last(id.id(), rest[i].id(), boundary@[k].id());
                    }
                }
                let mut next: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        next <= boundary@.len(), all_cells(boundary@), all_cells(waiting@), waiting@.len() == rest.len() + next,
                        in_turn(waiting@), in_turn(boundary@),
                        forall|i: int, k: int| 0 <= i < waiting@.len() && next <= k < boundary@.len()
                            ==> ahead((#[trigger] waiting@[i]).id(), (#[trigger] boundary@[k]).id()),
                        forall|i: int| 0 <= i < rest.len() ==> #[trigger] waiting@[i] == rest[i],
                        forall|i: int| 0 <= i < next ==> waiting@[rest.len() + i] == #[trigger] boundary@[i],
                    decreases boundary@.len() - next,
                ))]
                while next < boundary.len() {
                    #[cfg(verus_keep_ghost)]
                    proof! { joined_last(waiting@, boundary@[next as int]); }
                    waiting.push_back(boundary[next]);
                    next += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
                        forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf)
                            ==> covered(kept@, leaf) || covered(waiting@, leaf) by {
                        assert forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf)
                            implies covered(kept@, leaf) || covered(waiting@, leaf) by {
                            if covered(before, leaf) {
                                more_cover(before, kept@, leaf);
                            } else if covered(rest, leaf) {
                                more_cover(rest, waiting@, leaf);
                            } else {
                                first_or_rest(waited, rest, leaf);
                                assert(over(id.id(), leaf));
                                if covered(inside@, leaf) {
                                    let i = choose|i: int| 0 <= i < inside@.len() && over((#[trigger] inside@[i]).id(), leaf);
                                    assert(kept@[before.len() + i] == inside@[i]);
                                } else {
                                    assert(covered(boundary@, leaf));
                                    let i = choose|i: int| 0 <= i < boundary@.len() && over((#[trigger] boundary@[i]).id(), leaf);
                                    assert(waiting@[rest.len() + i] == boundary@[i]);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
            forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf) ==> covered(kept@, leaf) by {
            assert forall|leaf: u64| is_leaf(leaf) && #[trigger] wants(leaf) implies covered(kept@, leaf) by {
                assert(!covered(waiting@, leaf));
            }
        }
    }
    Ok(kept)
}

/// The children of `id` inside the target and those on its boundary, or none where `id` is a leaf or more than `room` of
/// them would stay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell(id.id()), cover_callable(ops),
    ensures
        out matches Ok((_, Some(parts))) ==> {
            &&& all_cells(parts.0@) && all_cells(parts.1@) && parts.0@.len() + parts.1@.len() <= room
            &&& in_turn(parts.1@) && forall|i: int| 0 <= i < parts.1@.len() ==> quarter_of(id.id(), (#[trigger] parts.1@[i]).id())
            &&& forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) ==>
                forall|leaf: u64| is_leaf(leaf) && wants(leaf) && #[trigger] over(id.id(), leaf)
                    ==> covered(parts.0@, leaf) || covered(parts.1@, leaf)
        },
))]
fn split<
    E, T,
    Relate: Copy + Fn(T, CellId) -> Result<(T, CellRelation), E>,
    Chosen: Copy + Fn(T, usize) -> Result<T, E>,
>(mut state: T, id: CellId, room: usize, ops: CoverOps<Relate, Chosen>) -> Result<(T, Option<(Vec<CellId>, Vec<CellId>)>), E> {
    let Some(children) = id.children() else { return Ok((state, None)) };
    let mut inside: Vec<CellId> = Vec::with_capacity(4);
    let mut boundary: Vec<CellId> = Vec::with_capacity(4);
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cover_callable(ops),
            at <= 4, all_cells(inside@), all_cells(boundary@), inside@.len() + boundary@.len() <= room,
            inside@.len() + boundary@.len() <= at,
            forall|k: int| 0 <= k < 4 ==> cell((#[trigger] children@[k]).id()) && quarter_of(id.id(), children@[k].id()),
            forall|k: int, m: int| 0 <= k < m < 4 ==> before((#[trigger] children@[k]).id(), (#[trigger] children@[m]).id()),
            in_turn(boundary@), forall|i: int| 0 <= i < boundary@.len() ==> quarter_of(id.id(), (#[trigger] boundary@[i]).id()),
            forall|i: int, k: int| 0 <= i < boundary@.len() && at <= k < 4
                ==> before((#[trigger] boundary@[i]).id(), (#[trigger] children@[k]).id()),
            forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) ==>
                forall|leaf: u64, k: int| is_leaf(leaf) && wants(leaf) && 0 <= k < at && #[trigger] over(children@[k].id(), leaf)
                    ==> covered(inside@, leaf) || covered(boundary@, leaf),
        decreases 4 - at,
    ))]
    while at < 4 {
        let child = children[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost within = inside@; let ghost across = boundary@; }
        match (ops.relate)(state, child) {
            Ok((next, CellRelation::Misses)) => { state = next; }
            Ok((next, CellRelation::Meets)) => { state = next; boundary.push(child); }
            Ok((next, CellRelation::Inside)) => { state = next; inside.push(child); }
            Err(error) => return Err(error),
        }
        if inside.len() + boundary.len() > room { return Ok((state, None)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
                forall|leaf: u64, k: int| is_leaf(leaf) && wants(leaf) && 0 <= k < at + 1 && #[trigger] over(children@[k].id(), leaf)
                    ==> covered(inside@, leaf) || covered(boundary@, leaf) by {
                assert forall|leaf: u64, k: int| is_leaf(leaf) && wants(leaf) && 0 <= k < at + 1 && #[trigger] over(children@[k].id(), leaf)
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
            if boundary@.len() > across.len() {
                assert(children@[at as int] == child);
                joined_last(across, child);
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|wants: spec_fn(u64) -> bool| #[trigger] cover_ops(ops, wants) implies
            forall|leaf: u64| is_leaf(leaf) && wants(leaf) && #[trigger] over(id.id(), leaf)
                ==> covered(inside@, leaf) || covered(boundary@, leaf) by {
            assert forall|leaf: u64| is_leaf(leaf) && wants(leaf) && #[trigger] over(id.id(), leaf)
                implies covered(inside@, leaf) || covered(boundary@, leaf) by {
                assert(over(children@[0].id(), leaf) || over(children@[1].id(), leaf)
                    || over(children@[2].id(), leaf) || over(children@[3].id(), leaf));
            }
        }
    }
    Ok((state, Some((inside, boundary))))
}
