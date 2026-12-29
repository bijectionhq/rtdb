//! Which slices of one row its later edits moved out of view or into it.
//!
//! A guard on an old read is judged from these alone, so every slice that is shown at only one of the two cuts must be
//! among them, with the exact bounds it was shown with: a filter may read either endpoint.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a slice's row comes from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Source {
    /// A slice shown at the basis.
    Basis(usize),
    /// The row an edit put.
    Put(usize),
}

/// The instants `[lo, hi)` at which one row was shown.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Slice {
    pub lo: i64,
    pub hi: i64,
    pub source: Source,
}

/// One edit after the basis: a put shows its row over `[lo, hi)`, and a removal shows nothing there.
#[derive(Clone, Copy)]
pub struct Change {
    pub lo: i64,
    pub hi: i64,
    pub puts: bool,
}

/// A slice the edit at `edit` moved out of view, or into it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Moved {
    pub slice: Slice,
    pub edit: usize,
}

/// A slice shown after the edits taken so far.
#[derive(Clone, Copy)]
struct Held {
    slice: Slice,
    /// It is recorded. A slice of the basis that no edit met is not.
    moved: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn holds(slice: Slice, at: int) -> bool { slice.lo <= at < slice.hi }

impl Change {
    pub open spec fn covers(self, at: int) -> bool { self.lo <= at < self.hi }
}

/// The edit covers an instant of the span.
pub open spec fn meets(lo: i64, hi: i64, edit: Change) -> bool {
    lo < edit.hi && edit.lo < hi && lo < hi && edit.lo < edit.hi
}

pub open spec fn met(span: (i64, i64), edits: Seq<Change>, count: int) -> bool {
    exists|k: int| 0 <= k < count && meets(span.0, span.1, #[trigger] edits[k])
}

/// After the first `count` edits the instant shows the row of `source`: the newest edit that covers it decides, and the
/// basis where none does.
#[verifier::opaque]
pub open spec fn shows(basis: Seq<(i64, i64)>, edits: Seq<Change>, count: int, at: int, source: Source) -> bool
    decreases count,
{
    if count <= 0 {
        source matches Source::Basis(i) && i < basis.len() && basis[i as int].0 <= at < basis[i as int].1
    } else if edits[count - 1].covers(at) {
        edits[count - 1].puts && source == Source::Put((count - 1) as usize)
    } else {
        shows(basis, edits, count - 1, at, source)
    }
}

/// The slice is a whole run of instants that show its row.
pub open spec fn whole_run(basis: Seq<(i64, i64)>, edits: Seq<Change>, slice: Slice) -> bool {
    &&& slice.lo < slice.hi
    &&& forall|at: int| slice.lo <= at < slice.hi ==> #[trigger] shows(basis, edits, edits.len() as int, at, slice.source)
    &&& !shows(basis, edits, edits.len() as int, slice.lo - 1, slice.source)
    &&& !shows(basis, edits, edits.len() as int, slice.hi as int, slice.source)
}

pub open spec fn basis_slice(basis: Seq<(i64, i64)>, i: int) -> Slice {
    Slice { lo: basis[i].0, hi: basis[i].1, source: Source::Basis(i as usize) }
}

pub open spec fn recorded(out: Seq<Moved>, slice: Slice, count: int) -> bool {
    exists|j: int| 0 <= j < out.len() && (#[trigger] out[j]).slice == slice && out[j].edit < count
}

/// Nonempty spans in ascending order, no two of which overlap.
pub open spec fn disjoint(basis: Seq<(i64, i64)>) -> bool {
    &&& forall|i: int| 0 <= i < basis.len() ==> (#[trigger] basis[i]).0 < basis[i].1
    &&& forall|i: int, j: int| 0 <= i < j < basis.len() ==> (#[trigger] basis[i]).1 <= (#[trigger] basis[j]).0
}

/// `a` ends by the start of `b`, and where they touch they show different rows.
spec fn precedes(a: Held, b: Held) -> bool {
    a.slice.hi <= b.slice.lo && (a.slice.hi == b.slice.lo ==> a.slice.source != b.slice.source)
}

spec fn nonempty(view: Seq<Held>) -> bool {
    forall|i: int| 0 <= i < view.len() ==> (#[trigger] view[i]).slice.lo < view[i].slice.hi
}

spec fn ordered(view: Seq<Held>) -> bool {
    nonempty(view) && forall|i: int, j: int| 0 <= i < j < view.len() ==> #[trigger] precedes(view[i], view[j])
}

spec fn falling(view: Seq<Held>) -> bool {
    nonempty(view) && forall|i: int, j: int| 0 <= i < j < view.len() ==> #[trigger] precedes(view[j], view[i])
}

spec fn found(held: Held, at: int, source: Source) -> bool { holds(held.slice, at) && held.slice.source == source }

spec fn finds(view: Seq<Held>, at: int, source: Source) -> bool {
    exists|i: int| 0 <= i < view.len() && #[trigger] found(view[i], at, source)
}

spec fn older(held: Held, count: int) -> bool { held.slice.source matches Source::Put(k) ==> k < count }

/// What is known of a held slice after `count` edits: it is recorded, and so is the slice of the basis it is a part of,
/// or it is a slice of the basis that no edit met.
spec fn known(held: Held, out: Seq<Moved>, basis: Seq<(i64, i64)>, count: int) -> bool {
    &&& older(held, count)
    &&& held.slice.source matches Source::Basis(i) ==> i < basis.len()
    &&& held.moved ==> recorded(out, held.slice, count)
        && (held.slice.source matches Source::Basis(i) ==> recorded(out, basis_slice(basis, i as int), count))
    &&& !held.moved ==> (held.slice.source matches Source::Basis(i) && held.slice == basis_slice(basis, i as int))
}

spec fn all_known(view: Seq<Held>, out: Seq<Moved>, basis: Seq<(i64, i64)>, count: int) -> bool {
    forall|i: int| 0 <= i < view.len() ==> known(#[trigger] view[i], out, basis, count)
}

spec fn extends(out: Seq<Moved>, from: Seq<Moved>) -> bool {
    from.len() <= out.len() && forall|j: int| 0 <= j < from.len() ==> #[trigger] out[j] == from[j]
}

proof fn kept(from: Seq<Moved>, out: Seq<Moved>, basis: Seq<(i64, i64)>, count: int, later: int)
    requires extends(out, from), count <= later,
    ensures
        forall|slice: Slice| #[trigger] recorded(from, slice, count) ==> recorded(out, slice, later),
        forall|held: Held| #[trigger] known(held, from, basis, count) ==> known(held, out, basis, later),
{
    assert forall|slice: Slice| #[trigger] recorded(from, slice, count) implies recorded(out, slice, later) by {
        let j = choose|j: int| 0 <= j < from.len() && (#[trigger] from[j]).slice == slice && from[j].edit < count;
        assert(out[j] == from[j]);
    }
}

proof fn pushed(view: Seq<Held>, held: Held)
    ensures
        forall|at: int, source: Source| #[trigger] finds(view.push(held), at, source)
            == (finds(view, at, source) || found(held, at, source)),
{
    let all = view.push(held);
    assert forall|at: int, source: Source| #[trigger] finds(all, at, source)
        == (finds(view, at, source) || found(held, at, source)) by {
        if finds(view, at, source) {
            let i = choose|i: int| 0 <= i < view.len() && #[trigger] found(view[i], at, source);
            assert(all[i] == view[i]);
            assert(found(all[i], at, source));
        }
        if found(held, at, source) {
            assert(all[view.len() as int] == held);
            assert(found(all[view.len() as int], at, source));
        }
        if finds(all, at, source) {
            let i = choose|i: int| 0 <= i < all.len() && #[trigger] found(all[i], at, source);
            if i < view.len() {
                assert(all[i] == view[i]);
                assert(found(view[i], at, source));
            }
        }
    }
}

/// A slice of the basis that no edit met still shows.
pub proof fn unmet_shows(basis: Seq<(i64, i64)>, edits: Seq<Change>, count: int, i: int, at: int)
    requires
        0 <= count <= edits.len(),
        0 <= i < basis.len() <= usize::MAX,
        !met(basis[i], edits, count),
        basis[i].0 <= at < basis[i].1,
    ensures shows(basis, edits, count, at, Source::Basis(i as usize)),
    decreases count,
{
    reveal(shows);
    if count > 0 {
        if edits[count - 1].covers(at) { assert(meets(basis[i].0, basis[i].1, edits[count - 1])); }
        assert(!met(basis[i], edits, count - 1)) by {
            if met(basis[i], edits, count - 1) {
                let k = choose|k: int| 0 <= k < count - 1 && meets(basis[i].0, basis[i].1, #[trigger] edits[k]);
                assert(meets(basis[i].0, basis[i].1, edits[k]));
            }
        }
        unmet_shows(basis, edits, count - 1, i, at);
    }
}

/// A slice of the basis shows nowhere outside its own bounds.
pub proof fn shows_inside(basis: Seq<(i64, i64)>, edits: Seq<Change>, count: int, at: int, i: usize)
    requires shows(basis, edits, count, at, Source::Basis(i)),
    ensures i < basis.len(), basis[i as int].0 <= at < basis[i as int].1,
    decreases count,
{
    reveal(shows);
    if count > 0 { shows_inside(basis, edits, count - 1, at, i); }
}

/// A slice of the basis that no edit met is a whole run after the edits, as it was before them.
pub proof fn an_unmet_slice_stays(basis: Seq<(i64, i64)>, edits: Seq<Change>, i: int)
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

/// A whole run of the final view is one of its slices.
proof fn run_is_held(view: Seq<Held>, basis: Seq<(i64, i64)>, edits: Seq<Change>, slice: Slice) -> (i: int)
    requires
        ordered(view),
        forall|at: int, source: Source| #[trigger] finds(view, at, source) == shows(basis, edits, edits.len() as int, at, source),
        whole_run(basis, edits, slice),
    ensures 0 <= i < view.len(), view[i].slice == slice,
{
    let count = edits.len() as int;
    let lo = slice.lo as int;
    let hi = slice.hi as int;
    assert(shows(basis, edits, count, lo, slice.source));
    assert(finds(view, lo, slice.source));
    let i = choose|i: int| 0 <= i < view.len() && #[trigger] found(view[i], lo, slice.source);
    let held = view[i].slice;
    if held.lo < lo {
        assert(found(view[i], lo - 1, slice.source));
        assert(finds(view, lo - 1, slice.source));
    }
    if held.hi > hi {
        assert(found(view[i], hi, slice.source));
        assert(finds(view, hi, slice.source));
    }
    if held.hi < hi {
        let next = held.hi as int;
        assert(shows(basis, edits, count, next, slice.source));
        assert(finds(view, next, slice.source));
        let j = choose|j: int| 0 <= j < view.len() && #[trigger] found(view[j], next, slice.source);
        if i < j { assert(precedes(view[i], view[j])); }
        if j < i { assert(precedes(view[j], view[i])); }
        assert(false);
    }
    i
}

}

/// Records `slice` at the edit `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(out)@ == old(out)@.push(Moved { slice, edit: index }),
        extends(final(out)@, old(out)@),
        recorded(final(out)@, slice, index + 1),
))]
fn record(out: &mut Vec<Moved>, slice: Slice, index: usize) {
    out.push(Moved { slice, edit: index });
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@[out@.len() - 1].slice == slice); }
}

/// Applies one edit to the slices in view, and records what it moved.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        ordered(old(view)@),
        all_known(old(view)@, old(out)@, basis@, index as int),
    ensures
        ordered(final(view)@),
        all_known(final(view)@, final(out)@, basis@, index + 1),
        extends(final(out)@, old(out)@),
        forall|j: int| old(out)@.len() <= j < final(out)@.len() ==> (#[trigger] final(out)@[j]).edit == index,
        forall|at: int, source: Source| #[trigger] finds(final(view)@, at, source)
            == (if edit.covers(at) { edit.puts && source == Source::Put(index) } else { finds(old(view)@, at, source) }),
        forall|j: int| 0 <= j < old(view)@.len() && meets((#[trigger] old(view)@[j]).slice.lo, old(view)@[j].slice.hi, edit)
            ==> (old(view)@[j].slice.source matches Source::Basis(i)
                ==> recorded(final(out)@, basis_slice(basis@, i as int), index + 1)),
))]
fn apply(
    view: &mut Vec<Held>, edit: Change, index: usize, out: &mut Vec<Moved>,
    #[cfg(verus_keep_ghost)] basis: Ghost<Seq<(i64, i64)>>,
) {
    let put = Slice { lo: edit.lo, hi: edit.hi, source: Source::Put(index) };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost was = view@;
        let ghost had = out@;
    }
    if edit.lo >= edit.hi {
        if edit.puts { record(out, put, index); }
        #[cfg(verus_keep_ghost)]
        proof! { kept(had, out@, basis@, index as int, index + 1); }
        return;
    }
    let mut after: Vec<Held> = Vec::new();
    let mut before: Option<Held> = None;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(was.take(was.len() as int) =~= was);
        kept(had, out@, basis@, index as int, index + 1);
        assert forall|j: int| 0 <= j < was.len() implies older(#[trigger] was[j], index as int) by {
            assert(known(was[j], had, basis@, index as int));
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            edit.lo < edit.hi,
            ordered(was),
            view@.len() <= was.len(),
            view@ == was.take(view@.len() as int),
            extends(out@, had),
            forall|j: int| had.len() <= j < out@.len() ==> (#[trigger] out@[j]).edit == index,
            falling(after@),
            all_known(was, out@, basis@, index + 1),
            all_known(after@, out@, basis@, index + 1),
            forall|j: int| 0 <= j < was.len() ==> older(#[trigger] was[j], index as int),
            forall|i: int| 0 <= i < after@.len() ==> edit.hi <= (#[trigger] after@[i]).slice.lo && older(after@[i], index as int),
            forall|j: int, i: int| 0 <= j < view@.len() && 0 <= i < after@.len()
                ==> precedes(#[trigger] was[j], #[trigger] after@[i]),
            before matches Some(edge) ==> {
                &&& edge.slice.lo < edge.slice.hi && edge.slice.hi == edit.lo
                &&& known(edge, out@, basis@, index + 1) && older(edge, index as int)
                &&& forall|j: int| 0 <= j < view@.len() ==> precedes(#[trigger] was[j], edge)
            },
            forall|at: int, source: Source| !edit.covers(at) ==> #[trigger] finds(was, at, source)
                == (finds(view@, at, source) || finds(after@, at, source)
                    || (before matches Some(edge) && found(edge, at, source))),
            forall|j: int| view@.len() <= j < was.len() && meets((#[trigger] was[j]).slice.lo, was[j].slice.hi, edit)
                ==> (was[j].slice.source matches Source::Basis(i)
                    ==> recorded(out@, basis_slice(basis@, i as int), index + 1)),
        ensures
            view@.len() == 0 || view@[view@.len() - 1].slice.hi <= edit.lo,
        decreases view@.len(),
    ))]
    while view.len() > 0 && view[view.len() - 1].slice.hi > edit.lo {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost shown = view@;
            let ghost noted = out@;
            let ghost behind = after@;
        }
        let held = view.pop().unwrap();
        let slice = held.slice;
        #[cfg(verus_keep_ghost)]
        proof! {
            let k = view@.len() as int;
            assert(shown =~= view@.push(held));
            assert(view@ =~= was.take(k));
            assert(held == was[k]);
            assert(known(held, noted, basis@, index + 1));
            pushed(view@, held);
            if before is Some { assert(precedes(was[k], before->0)); }
            assert(before is None);
            assert forall|j: int| 0 <= j < k implies precedes(#[trigger] was[j], held) by {
                assert(precedes(was[j], was[k]));
            }
        }
        if slice.lo >= edit.hi {
            after.push(held);
            #[cfg(verus_keep_ghost)]
            proof! { pushed(behind, held); }
        } else {
            if !held.moved { record(out, slice, index); }
            #[cfg(verus_keep_ghost)]
            proof! {
                kept(noted, out@, basis@, index + 1, index + 1);
                if slice.source is Basis {
                    let bi = match slice.source { Source::Basis(bi) => bi as int, Source::Put(_) => 0 };
                    assert(recorded(out@, basis_slice(basis@, bi), index + 1));
                }
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost first = out@; }
            if edit.hi < slice.hi {
                let edge = Slice { lo: edit.hi, hi: slice.hi, source: slice.source };
                record(out, edge, index);
                after.push(Held { slice: edge, moved: true });
                #[cfg(verus_keep_ghost)]
                proof! {
                    kept(first, out@, basis@, index + 1, index + 1);
                    pushed(behind, Held { slice: edge, moved: true });
                }
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost second = out@; }
            if slice.lo < edit.lo {
                let edge = Slice { lo: slice.lo, hi: edit.lo, source: slice.source };
                record(out, edge, index);
                before = Some(Held { slice: edge, moved: true });
                #[cfg(verus_keep_ghost)]
                proof! { kept(second, out@, basis@, index + 1, index + 1); }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost left = view@;
        let ghost noted = out@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < left.len() implies (#[trigger] was[j]).slice.hi <= edit.lo by {
            if j < left.len() - 1 { assert(precedes(was[j], was[left.len() - 1])); }
        }
        assert forall|j: int| 0 <= j < left.len() implies left[j] == #[trigger] was[j] by {}
        assert(ordered(left)) by {
            assert forall|i: int, j: int| 0 <= i < j < left.len() implies #[trigger] precedes(left[i], left[j]) by {
                assert(precedes(was[i], was[j]));
            }
        }
    }
    if let Some(edge) = before {
        view.push(edge);
        #[cfg(verus_keep_ghost)]
        proof! { pushed(left, edge); }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost edged = view@; }
    if edit.puts {
        record(out, put, index);
        view.push(Held { slice: put, moved: true });
        #[cfg(verus_keep_ghost)]
        proof! {
            kept(noted, out@, basis@, index + 1, index + 1);
            pushed(edged, Held { slice: put, moved: true });
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost low = view@;
        let ghost high = after@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int, source: Source| edit.covers(at) implies
            #[trigger] finds(low, at, source) == (edit.puts && source == Source::Put(index)) by {
            if finds(edged, at, source) {
                let i = choose|i: int| 0 <= i < edged.len() && #[trigger] found(edged[i], at, source);
                if i < left.len() { assert(edged[i] == was[i]); }
            }
            assert(!finds(edged, at, source));
        }
        assert forall|at: int, source: Source| edit.covers(at) implies !#[trigger] finds(high, at, source) by {
            if finds(high, at, source) {
                let i = choose|i: int| 0 <= i < high.len() && #[trigger] found(high[i], at, source);
                assert(edit.hi <= high[i].slice.lo);
            }
        }
        assert forall|i: int, j: int| 0 <= i < low.len() && 0 <= j < high.len() implies
            precedes(#[trigger] low[i], #[trigger] high[j]) by {
            if i < left.len() { assert(low[i] == was[i]); }
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ordered(view@),
            falling(after@),
            all_known(view@, out@, basis@, index + 1),
            all_known(after@, out@, basis@, index + 1),
            forall|i: int, j: int| 0 <= i < view@.len() && 0 <= j < after@.len()
                ==> precedes(#[trigger] view@[i], #[trigger] after@[j]),
            forall|at: int, source: Source| (#[trigger] finds(view@, at, source) || finds(after@, at, source))
                == (finds(low, at, source) || finds(high, at, source)),
        ensures after@.len() == 0,
        decreases after@.len(),
    ))]
    while after.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost shown = view@;
            let ghost waiting = after@;
        }
        let held = after.pop().unwrap();
        view.push(held);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(waiting =~= after@.push(held));
            assert(held == waiting[waiting.len() - 1]);
            pushed(after@, held);
            pushed(shown, held);
            assert forall|i: int, j: int| 0 <= i < view@.len() && 0 <= j < after@.len() implies
                precedes(#[trigger] view@[i], #[trigger] after@[j]) by {
                assert(after@[j] == waiting[j]);
                if i == shown.len() { assert(precedes(waiting[waiting.len() - 1], waiting[j])); }
                else { assert(precedes(shown[i], waiting[j])); }
            }
            assert forall|i: int, j: int| 0 <= i < j < view@.len() implies #[trigger] precedes(view@[i], view@[j]) by {
                if j == shown.len() { assert(precedes(shown[i], waiting[waiting.len() - 1])); }
                else { assert(precedes(shown[i], shown[j])); }
            }
        }
    }
}

/// The slices that `edits`, taken in order, moved out of view or into it. `basis` holds the slices shown before them, in
/// ascending order.
///
/// The caller relies on two facts. A slice of the basis that an edit met is recorded as it was. A slice shown after the
/// edits is recorded as it is, unless it is a slice of the basis that no edit met. So a filter that selects no recorded
/// slice selects the same slices before the edits and after them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(basis@),
    ensures
        forall|j: int| 0 <= j < out@.len() ==> (#[trigger] out@[j]).edit < edits@.len(),
        forall|i: int| 0 <= i < basis@.len() && met(#[trigger] basis@[i], edits@, edits@.len() as int)
            ==> recorded(out@, basis_slice(basis@, i), edits@.len() as int),
        forall|slice: Slice| #[trigger] whole_run(basis@, edits@, slice)
            ==> recorded(out@, slice, edits@.len() as int)
                || (slice.source matches Source::Basis(i) && i < basis@.len() && slice == basis_slice(basis@, i as int)),
))]
pub fn moved(basis: &[(i64, i64)], edits: &[Change]) -> Vec<Moved> {
    let mut view: Vec<Held> = Vec::new();
    let mut out: Vec<Moved> = Vec::new();
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= basis@.len(),
            view@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] view@[j] == (Held { slice: basis_slice(basis@, j), moved: false }),
        decreases basis@.len() - i,
    ))]
    while i < basis.len() {
        let (lo, hi) = basis[i];
        view.push(Held { slice: Slice { lo, hi, source: Source::Basis(i) }, moved: false });
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|a: int, b: int| 0 <= a < b < view@.len() implies #[trigger] precedes(view@[a], view@[b]) by {
            assert(basis@[a].1 <= basis@[b].0);
        }
        assert forall|j: int| 0 <= j < view@.len() implies (#[trigger] view@[j]).slice.lo < view@[j].slice.hi by {
            assert(basis@[j].0 < basis@[j].1);
        }
        assert forall|at: int, source: Source| #[trigger] finds(view@, at, source) == shows(basis@, edits@, 0, at, source) by {
            reveal(shows);
            if shows(basis@, edits@, 0, at, source) {
                let j = match source { Source::Basis(j) => j as int, Source::Put(_) => 0 };
                assert(found(view@[j], at, source));
            }
            if finds(view@, at, source) {
                let j = choose|j: int| 0 <= j < view@.len() && #[trigger] found(view@[j], at, source);
                assert(view@[j] == (Held { slice: basis_slice(basis@, j), moved: false }));
            }
        }
    }
    let mut k: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            k <= edits@.len(),
            i == basis@.len(),
            disjoint(basis@),
            ordered(view@),
            all_known(view@, out@, basis@, k as int),
            forall|j: int| 0 <= j < out@.len() ==> (#[trigger] out@[j]).edit < k,
            forall|at: int, source: Source| #[trigger] finds(view@, at, source) == shows(basis@, edits@, k as int, at, source),
            forall|j: int| 0 <= j < basis@.len() && met(#[trigger] basis@[j], edits@, k as int)
                ==> recorded(out@, basis_slice(basis@, j), k as int),
        decreases edits@.len() - k,
    ))]
    while k < edits.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost was = view@;
            let ghost had = out@;
        }
        let edit = edits[k];
        apply(&mut view, edit, k, &mut out, #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(basis@) });
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(shows);
            kept(had, out@, basis@, k as int, k + 1);
            assert forall|j: int| 0 <= j < out@.len() implies (#[trigger] out@[j]).edit < k + 1 by {
                if j < had.len() { assert(out@[j] == had[j]); }
            }
            assert forall|j: int| 0 <= j < basis@.len() && met(#[trigger] basis@[j], edits@, k + 1) implies
                recorded(out@, basis_slice(basis@, j), k + 1) by {
                if !met(basis@[j], edits@, k as int) {
                    let (lo, hi) = basis@[j];
                    let by = choose|n: int| 0 <= n < k + 1 && meets(lo, hi, #[trigger] edits@[n]);
                    assert(by == k);
                    let at = if lo < edit.lo { edit.lo as int } else { lo as int };
                    let source = Source::Basis(j as usize);
                    unmet_shows(basis@, edits@, k as int, j, at);
                    assert(finds(was, at, source));
                    let n = choose|n: int| 0 <= n < was.len() && #[trigger] found(was[n], at, source);
                    assert(meets(was[n].slice.lo, was[n].slice.hi, edit));
                }
            }
        }
        k += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|slice: Slice| #[trigger] whole_run(basis@, edits@, slice) implies
            recorded(out@, slice, edits@.len() as int)
                || (slice.source matches Source::Basis(n) && n < basis@.len() && slice == basis_slice(basis@, n as int)) by {
            let n = run_is_held(view@, basis@, edits@, slice);
            assert(known(view@[n], out@, basis@, edits@.len() as int));
        }
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// The runs of instants that show one source, by brute force over a small range.
    fn runs(basis: &[(i64, i64)], edits: &[Change]) -> Vec<Slice> {
        let shown = |at: i64| match edits.iter().rposition(|edit| edit.lo <= at && at < edit.hi) {
            Some(k) => edits[k].puts.then_some(Source::Put(k)),
            None => basis.iter().position(|&(lo, hi)| lo <= at && at < hi).map(Source::Basis),
        };
        let end = basis.iter().map(|&(_, hi)| hi).chain(edits.iter().map(|edit| edit.hi)).max().unwrap_or(0);
        let mut out: Vec<Slice> = Vec::new();
        for at in 0..end {
            let Some(source) = shown(at) else { continue };
            match out.last_mut() {
                Some(last) if last.hi == at && last.source == source => last.hi = at + 1,
                _ => out.push(Slice { lo: at, hi: at + 1, source }),
            }
        }
        out
    }

    #[test]
    fn every_slice_shown_at_one_cut_alone_is_recorded() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % bound) as i64 };
        for _ in 0..4_000 {
            let mut basis = Vec::new();
            let mut lo = next(4);
            while lo < 24 {
                let hi = lo + 1 + next(6);
                basis.push((lo, hi));
                lo = hi + next(3);
            }
            let edits: Vec<Change> = (0..next(7)).map(|_| {
                let lo = next(28);
                Change { lo, hi: lo + next(8), puts: next(3) > 0 }
            }).collect();
            let out = moved(&basis, &edits);
            let (old, new) = (runs(&basis, &[]), runs(&basis, &edits));
            for slice in old.iter().filter(|slice| !new.contains(slice)).chain(new.iter().filter(|slice| !old.contains(slice))) {
                assert!(out.iter().any(|moved| moved.slice == *slice), "{slice:?} of {basis:?}");
            }
            assert!(out.iter().all(|moved| moved.edit < edits.len()));
        }
    }
}
