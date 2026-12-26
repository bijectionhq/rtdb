//! Which leg of a union a cell goes to, and where it stands there.
//!
//! Whoever builds a union from the cells of others answers these questions:
//!
//! - [`record_leg`]: whether the normalized legs still permit the original tags and offsets.
//! - [`union_action`]: whether the joined type can keep those positions.
//! - [`target_slot`]: which target accepts a source name or a null.
//! - [`repacked_cell`]: which source and offset a canonical target must read.
//! - [`identity_child`]: whether one unchanged child can be lent as a whole.
//! - [`writing_leg`]: which leg takes an admitted value or its undefined padding.
//! - [`only_one`]: which leg has the layout of a source. Two that fit are none, since the cells would not tell them apart.
//! - [`LegMap`]: which leg of the new union a leg of an old one becomes. No two become the same, so the children can be taken
//!   over and a cell found again.
//! - [`LegPicks`]: the cells that each leg takes, and for each row its leg and its place there.
//!
//! `verification/verus/union_legs` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most cells of one leg that offsets of 32 bits can name.
pub const MOST_CELLS: usize = 0x7fff_ffff;

/// How many ids a union has.
const IDS: usize = 128;

/// How the names and nulls seen so far constrain the dense union layout.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: column_cell
pub(crate) enum LegPlan {
    KeepPositions,
    Repack,
    ConflictingLayouts,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: column_cell
pub(crate) enum UnionAction {
    CheckOriginal,
    LendOriginal,
    ReplaceChildren,
    Repack,
}

/// A repeated name merges legs, and nulls in a value leg need their own target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!repeated && (null_leg || !nullable)),
))]
// lean-link: column_cell = RTDB.Read.ValueColumns.keepsLeg
pub(crate) fn keeps_leg(repeated: bool, null_leg: bool, nullable: bool) -> bool {
    if repeated { return false; }
    null_leg || !nullable
}

/// A repeated name reports whether its previous layout matches this one.
/// A conflicting pair takes precedence over repacking, even on a later leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ConflictingLayouts <==> prior is ConflictingLayouts || same == Some(false),
    out is KeepPositions <==> prior is KeepPositions && same is None && (null_leg || !nullable),
    out is Repack <==> !(prior is ConflictingLayouts) && same != Some(false) &&
        (prior is Repack || same is Some || (!null_leg && nullable)),
))]
pub(crate) fn record_leg(prior: LegPlan, same: Option<bool>, null_leg: bool, nullable: bool) -> LegPlan {
    if matches!(same, Some(false)) { return LegPlan::ConflictingLayouts; }
    match prior {
        LegPlan::ConflictingLayouts => LegPlan::ConflictingLayouts,
        LegPlan::Repack => LegPlan::Repack,
        LegPlan::KeepPositions => {
            if keeps_leg(same.is_some(), null_leg, nullable) { LegPlan::KeepPositions } else { LegPlan::Repack }
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_cell = RTDB.Read.ValueColumns.unionAction
pub(crate) open spec fn union_action_spec(plan: LegPlan, still_union: bool, changed: bool) -> UnionAction {
    match plan {
        LegPlan::ConflictingLayouts => UnionAction::CheckOriginal,
        LegPlan::Repack => UnionAction::Repack,
        LegPlan::KeepPositions => if !still_union { UnionAction::Repack }
            else if changed { UnionAction::ReplaceChildren }
            else { UnionAction::LendOriginal },
    }
}

// lean-link: column_cell = RTDB.Read.ValueColumns.repackedCell
pub open spec fn repacked_cell_spec(
    null_type: bool, null_slot: bool, source: usize, target: usize, offset: usize,
    synthetic: usize, null_target: Option<usize>,
) -> Option<(usize, (usize, usize))> {
    if null_type || null_slot {
        match null_target {
            Some(leg) => Some((leg, (synthetic, 0usize))),
            None => None,
        }
    } else {
        Some((target, (source, offset)))
    }
}

// lean-link: column_cell = RTDB.Read.ValueColumns.childSlot
pub open spec fn child_slot_spec(prior: Option<usize>, next: usize) -> usize {
    match prior {
        Some(held) => held,
        None => next,
    }
}
}

/// Conflicts require a fresh execution check. A collapsed union must lose the old tags.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == union_action_spec(plan, still_union, changed),
    out is CheckOriginal <==> plan is ConflictingLayouts,
    out is LendOriginal <==> plan is KeepPositions && still_union && !changed,
    out is ReplaceChildren <==> plan is KeepPositions && still_union && changed,
    out is Repack <==> plan is Repack || (plan is KeepPositions && !still_union),
))]
pub(crate) fn union_action(plan: LegPlan, still_union: bool, changed: bool) -> UnionAction {
    match plan {
        LegPlan::ConflictingLayouts => UnionAction::CheckOriginal,
        LegPlan::KeepPositions if still_union => {
            if changed { UnionAction::ReplaceChildren } else { UnionAction::LendOriginal }
        }
        LegPlan::KeepPositions | LegPlan::Repack => UnionAction::Repack,
    }
}

/// A sole target takes every named leg but can absorb nulls only if nullable.
/// Otherwise take the first explicit match in target order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| at < count ==> #[trigger] call_requires(accepts, (at,)),
    ensures
        count == 1 && accepts_single ==> out == Some(0usize),
        out matches Some(at) ==> at < count &&
            ((count == 1 && accepts_single) || call_ensures(accepts, (at,), true)) &&
            forall|prior: usize| prior < at ==> #[trigger] call_ensures(accepts, (prior,), false),
        out is None ==> forall|at: usize| at < count ==> #[trigger] call_ensures(accepts, (at,), false),
))]
pub(crate) fn target_slot<F: Fn(usize) -> bool>(count: usize, accepts_single: bool, accepts: F) -> Option<usize> {
    if count == 1 && accepts_single { return Some(0); }
    writing_leg(false, count, accepts)
}

/// Both an explicit null and a masked value read the sole row of the synthetic child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == repacked_cell_spec(null_type, null_slot, source, target, offset, synthetic, null_target),
    out is None <==> (null_type || null_slot) && null_target is None,
))]
pub(crate) fn repacked_cell(
    null_type: bool, null_slot: bool, source: usize, target: usize, offset: usize,
    synthetic: usize, null_target: Option<usize>,
) -> Option<(usize, (usize, usize))> {
    if null_type || null_slot {
        let leg = null_target?;
        Some((leg, (synthetic, 0)))
    } else {
        Some((target, (source, offset)))
    }
}

/// Record the index of the first copy and tell the caller whether to append it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == child_slot_spec(*old(slot), next),
    out.1 <==> (*old(slot)) is None,
    *final(slot) == Some(out.0),
    (*old(slot)) matches Some(held) ==> out.0 == held,
    out.1 ==> out.0 == next,
))]
pub(crate) fn child_slot(slot: &mut Option<usize>, next: usize) -> (usize, bool) {
    match *slot {
        Some(held) => (held, false),
        None => {
            *slot = Some(next);
            (next, true)
        }
    }
}

/// After remapping to a sole child, every offset must be its original row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (relayouts == 0 && picks@.len() == rows &&
        (forall|i: int| 0 <= i < picks@.len() ==> (#[trigger] picks@[i]).1 == i)),
))]
pub(crate) fn identity_child(picks: &[(usize, usize)], rows: usize, relayouts: usize) -> bool {
    if relayouts != 0 || picks.len() != rows { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= picks@.len(), picks@.len() == rows, relayouts == 0,
            forall|i: int| 0 <= i < at ==> (#[trigger] picks@[i]).1 == i,
        decreases picks@.len() - at,
    ))]
    while at < picks.len() {
        if picks[at].1 != at { return false; }
        at += 1;
    }
    true
}

/// Padding takes position zero without inspecting the value.
/// For an actual cell the declared order breaks ties between accepting legs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| !padding && at < count ==> #[trigger] call_requires(accepts, (at,)),
    ensures
        padding ==> out == Some(0usize),
        !padding && out is Some ==> {
            &&& out->Some_0 < count
            &&& call_ensures(accepts, (out->Some_0,), true)
            &&& forall|prior: usize| prior < out->Some_0 ==> #[trigger] call_ensures(accepts, (prior,), false)
        },
        out is None ==> !padding && forall|at: usize| at < count ==> #[trigger] call_ensures(accepts, (at,), false),
))]
pub(crate) fn writing_leg<F: Fn(usize) -> bool>(padding: bool, count: usize, accepts: F) -> Option<usize> {
    if padding { return Some(0); }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            !padding, at <= count,
            forall|i: usize| i < count ==> #[trigger] call_requires(accepts, (i,)),
            forall|i: usize| i < at ==> #[trigger] call_ensures(accepts, (i,), false),
        decreases count - at,
    ))]
    while at < count {
        if accepts(at) { return Some(at); }
        at += 1;
    }
    None
}

/// The one place below `count` that fits. `None` where none does, and where two do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| at < count ==> #[trigger] call_requires(fits, (at,)),
    ensures
        out matches Some(one) ==> {
            &&& one < count && call_ensures(fits, (one,), true)
            &&& forall|at: usize| at < count && at != one ==> #[trigger] call_ensures(fits, (at,), false)
        },
        out is None ==> {
            ||| forall|at: usize| at < count ==> #[trigger] call_ensures(fits, (at,), false)
            ||| exists|one: usize, other: usize| one < other && other < count
                    && #[trigger] call_ensures(fits, (one,), true) && #[trigger] call_ensures(fits, (other,), true)
        },
))]
pub fn only_one<F: Fn(usize) -> bool>(count: usize, fits: F) -> Option<usize> {
    let mut found: Option<usize> = None;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count,
            forall|place: usize| place < count ==> #[trigger] call_requires(fits, (place,)),
            found matches Some(one) ==> one < at && call_ensures(fits, (one,), true)
                && forall|place: usize| place < at && place != one ==> #[trigger] call_ensures(fits, (place,), false),
            found is None ==> forall|place: usize| place < at ==> #[trigger] call_ensures(fits, (place,), false),
        decreases count - at,
    ))]
    while at < count {
        if fits(at) {
            match found {
                Some(one) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(one < at && call_ensures(fits, (one,), true) && call_ensures(fits, (at,), true)); }
                    return None;
                }
                None => { found = Some(at); }
            }
        }
        at += 1;
    }
    found
}

/// The leg of a new union that each leg of an old one becomes.
pub struct LegMap { to: Vec<Option<i8>> }

/// The cells of a new union, each in its leg, and the leg and the place of each row.
pub struct LegPicks<P> { picks: Vec<Vec<P>>, ids: Vec<i8>, offsets: Vec<i32> }

#[cfg(verus_keep_ghost)]
verus! {

impl LegMap {
    /// The leg that `leg` becomes.
    pub closed spec fn goes(self, leg: i8) -> Option<i8> {
        if 0 <= leg < self.to@.len() { self.to@[leg as int] } else { None }
    }

    /// No two legs become the same.
    pub closed spec fn well(self) -> bool {
        &&& self.to@.len() == IDS
        &&& forall|one: int, other: int| #![trigger self.to@[one], self.to@[other]]
                0 <= one < IDS && 0 <= other < IDS && one != other && self.to@[one] is Some ==> self.to@[one] != self.to@[other]
    }
}

/// The row with the leg `id` and the place `offset` reads the cell that was told with its leg.
pub open spec fn reads<P>(picks: Seq<Vec<P>>, id: i8, offset: i32, cell: (i8, P)) -> bool {
    &&& id == cell.0 && 0 <= id < picks.len()
    &&& 0 <= offset < picks[id as int]@.len()
    &&& picks[id as int]@[offset as int] == cell.1
}

/// Each row reads its own cell.
pub open spec fn all_read<P>(picks: Seq<Vec<P>>, ids: Seq<i8>, offsets: Seq<i32>, cells: Seq<(i8, P)>) -> bool {
    &&& ids.len() == cells.len() && offsets.len() == cells.len()
    &&& forall|row: int| 0 <= row < cells.len() ==> reads(picks, #[trigger] ids[row], offsets[row], cells[row])
}

impl<P> LegPicks<P> {
    pub closed spec fn legs(self) -> int { self.picks@.len() as int }

    pub closed spec fn taken(self, leg: int) -> int { self.picks@[leg]@.len() as int }

    /// The cells told so far, each with its leg.
    pub closed spec fn holds(self, cells: Seq<(i8, P)>) -> bool { all_read(self.picks@, self.ids@, self.offsets@, cells) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LegMap {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), forall|leg: i8| #[trigger] out.goes(leg) is None))]
    pub fn new() -> Self {
        let mut to: Vec<Option<i8>> = Vec::with_capacity(IDS);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant to@.len() <= IDS, forall|leg: int| 0 <= leg < to@.len() ==> #[trigger] to@[leg] is None,
            decreases IDS - to@.len(),
        ))]
        while to.len() < IDS { to.push(None); }
        Self { to }
    }

    /// `leg` becomes `to`. `false`, and no change, where `leg` is no id, has been told before, or another leg becomes `to`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out == (0 <= leg && old(self).goes(leg) is None && forall|other: i8| #[trigger] old(self).goes(other) != Some(to)),
            out ==> forall|other: i8| #[trigger] final(self).goes(other) == if other == leg { Some(to) } else { old(self).goes(other) },
            !out ==> *final(self) == *old(self),
    ))]
    pub fn tell(&mut self, leg: i8, to: i8) -> bool {
        if leg < 0 { return false; }
        if self.there(leg).is_some() { return false; }
        if self.back(to).is_some() { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int| 0 <= other < IDS implies #[trigger] self.to@[other] != Some(to) by {
                assert(self.goes(other as i8) != Some(to));
            }
        }
        self.to[leg as usize] = Some(to);
        true
    }

    /// The leg that `leg` becomes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.goes(leg)))]
    pub fn there(&self, leg: i8) -> Option<i8> {
        if leg < 0 { return None; }
        self.to[leg as usize]
    }

    /// The leg that becomes `to`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out matches Some(leg) ==> self.goes(leg) == Some(to)
                && forall|other: i8| #[trigger] self.goes(other) == Some(to) ==> other == leg,
            out is None ==> forall|other: i8| #[trigger] self.goes(other) != Some(to),
    ))]
    pub fn back(&self, to: i8) -> Option<i8> {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant self.well(), at <= self.to@.len(), forall|leg: int| 0 <= leg < at ==> #[trigger] self.to@[leg] != Some(to),
            decreases self.to@.len() - at,
        ))]
        while at < self.to.len() {
            if let Some(own) = self.to[at] {
                if own == to {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(self.to@[at as int] == Some(to));
                        assert forall|other: i8| #[trigger] self.goes(other) == Some(to) implies other == at as i8 by {
                            assert(self.to@[other as int] == Some(to));
                        }
                    }
                    return Some(at as i8);
                }
            }
            at += 1;
        }
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P> LegPicks<P> {
    /// No row yet, over the ids below `legs`. `rows` is how many rows to hold place for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.legs() == legs, out.holds(Seq::empty())))]
    pub fn new(legs: usize, rows: usize) -> Self {
        let mut picks: Vec<Vec<P>> = Vec::with_capacity(legs);
        #[cfg_attr(verus_keep_ghost, verus_spec(invariant picks@.len() <= legs, decreases legs - picks@.len()))]
        while picks.len() < legs { picks.push(Vec::new()); }
        Self { picks, ids: Vec::with_capacity(rows), offsets: Vec::with_capacity(rows) }
    }

    /// One more row, whose cell `pick` goes to the leg `id`. `false`, and no change, where there is no such leg or it is full.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).legs() == old(self).legs(),
            out == (0 <= id < old(self).legs() && old(self).taken(id as int) < MOST_CELLS),
            out ==> forall|cells: Seq<(i8, P)>| #[trigger] old(self).holds(cells) ==> final(self).holds(cells.push((id, pick))),
            !out ==> *final(self) == *old(self),
    ))]
    pub fn push(&mut self, id: i8, pick: P) -> bool {
        if id < 0 || id as usize >= self.picks.len() { return false; }
        let at = self.picks[id as usize].len();
        if at >= MOST_CELLS { return false; }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
            let ghost cell = (id, pick);
        }
        self.picks[id as usize].push(pick);
        self.ids.push(id);
        self.offsets.push(at as i32);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: Seq<(i8, P)>| #[trigger] old(self).holds(cells) implies self.holds(cells.push(cell)) by {
                let all = cells.push(cell);
                assert forall|row: int| 0 <= row < all.len() implies
                    reads(self.picks@, #[trigger] self.ids@[row], self.offsets@[row], all[row]) by {
                    if row < cells.len() {
                        assert(self.ids@[row] == before.ids@[row] && self.offsets@[row] == before.offsets@[row]);
                        assert(reads(before.picks@, before.ids@[row], before.offsets@[row], cells[row]));
                        let own = before.ids@[row] as int;
                        if own != id as int { assert(self.picks@[own] == before.picks@[own]); }
                    }
                }
            }
        }
        true
    }

    /// The cells of each leg, the leg of each row, and its place there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0@.len() == self.legs(),
            forall|cells: Seq<(i8, P)>| #[trigger] self.holds(cells) ==> all_read(out.0@, out.1@, out.2@, cells),
    ))]
    pub fn finish(self) -> (Vec<Vec<P>>, Vec<i8>, Vec<i32>) { (self.picks, self.ids, self.offsets) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn retaining_positions_needs_both_compatible_legs_and_a_union_result() {
        use LegPlan::{ConflictingLayouts, KeepPositions, Repack};
        assert_eq!(union_action(KeepPositions, true, false), UnionAction::LendOriginal);
        assert_eq!(union_action(KeepPositions, true, true), UnionAction::ReplaceChildren);
        for changed in [false, true] {
            assert_eq!(union_action(KeepPositions, false, changed), UnionAction::Repack);
            for still_union in [false, true] {
                assert_eq!(union_action(Repack, still_union, changed), UnionAction::Repack);
                assert_eq!(union_action(ConflictingLayouts, still_union, changed), UnionAction::CheckOriginal);
            }
        }
    }

    #[test]
    fn only_a_nullable_singleton_can_take_a_null_without_a_null_leg() {
        assert_eq!(target_slot(0, true, |_| panic!()), None);
        assert_eq!(target_slot(1, true, |_| panic!()), Some(0));
        assert_eq!(target_slot(1, false, |_| false), None);
        assert_eq!(target_slot(1, false, |_| true), Some(0));
        assert_eq!(target_slot(3, true, |i| i > 0), Some(1));
        assert_eq!(target_slot(3, true, |_| false), None);
    }

    #[test]
    fn a_conflicting_layout_outlives_the_next_matching_leg() {
        use LegPlan::{ConflictingLayouts, KeepPositions, Repack};
        assert_eq!(record_leg(KeepPositions, None, true, true), KeepPositions);
        assert_eq!(record_leg(KeepPositions, None, false, false), KeepPositions);
        assert_eq!(record_leg(KeepPositions, None, false, true), Repack);
        assert_eq!(record_leg(KeepPositions, Some(true), true, false), Repack);
        assert_eq!(record_leg(Repack, None, false, false), Repack);
        assert_eq!(record_leg(Repack, Some(false), false, false), ConflictingLayouts);
        assert_eq!(record_leg(ConflictingLayouts, Some(true), false, true), ConflictingLayouts);
    }

    #[test]
    fn a_repacked_null_never_reuses_a_masked_offset() {
        for (ty, slot) in [(true, false), (false, true), (true, true)] {
            assert_eq!(repacked_cell(ty, slot, 127, 3, 9, 128, Some(0)), Some((0, (128, 0))));
            assert_eq!(repacked_cell(ty, slot, 127, 3, 9, 128, None), None);
        }
        assert_eq!(repacked_cell(false, false, 127, 3, 9, 128, None), Some((3, (127, 9))));
        assert_eq!(repacked_cell(false, false, 127, 3, 9, 128, Some(0)), Some((3, (127, 9))));
    }

    #[test]
    fn a_repeated_source_keeps_its_slot_after_another_child_is_added() {
        let (mut original, mut other) = (None, None);
        assert_eq!(child_slot(&mut original, 0), (0, true));
        assert_eq!(child_slot(&mut other, 1), (1, true));
        assert_eq!(child_slot(&mut original, 2), (0, false));
        assert_eq!(child_slot(&mut other, usize::MAX), (1, false));
    }

    #[test]
    fn a_borrowed_child_must_keep_every_original_offset() {
        assert!(identity_child(&[(0, 0), (0, 1)], 2, 0));
        assert!(!identity_child(&[(0, 1), (0, 0)], 2, 0));
        assert!(!identity_child(&[(0, 0), (0, 0)], 2, 0));
        assert!(!identity_child(&[(0, 0)], 2, 0));
        assert!(!identity_child(&[(0, 0)], 1, 1));
    }

    #[test]
    fn padding_bypasses_admission_and_real_cells_take_the_first_matching_leg() {
        assert_eq!(writing_leg(true, 3, |_| panic!()), Some(0));
        assert_eq!(writing_leg(false, 0, |_| panic!()), None);
        assert_eq!(writing_leg(false, 3, |at| at == 3), None);
        assert_eq!(writing_leg(false, 3, |at| at >= 1), Some(1));
        assert_eq!(writing_leg(false, 3, |at| at == 2), Some(2));
    }

    #[test]
    fn two_that_fit_are_none() {
        assert_eq!([only_one(4, |at| at == 2), only_one(4, |at| at == 4), only_one(4, |at| at % 2 == 0)], [Some(2), None, None]);
    }

    #[test]
    fn no_two_legs_become_the_same() {
        let mut map = LegMap::new();
        assert!(map.tell(3, 0) && map.tell(0, 7) && map.tell(127, 127));
        assert!(!map.tell(3, 1) && !map.tell(4, 7) && !map.tell(-1, 5));
        assert_eq!([map.there(3), map.there(0), map.there(127), map.there(4), map.there(-1)], [Some(0), Some(7), Some(127), None, None]);
        assert_eq!([map.back(0), map.back(7), map.back(3)], [Some(3), Some(0), None]);
    }

    #[test]
    fn each_row_reads_its_own_cell() {
        let mut all = LegPicks::new(4, 3);
        for cell in [(3, 'a'), (0, 'b'), (3, 'c')] { assert!(all.push(cell.0, cell.1)); }
        assert!(!all.push(4, 'd') && !all.push(-1, 'd'));
        assert_eq!(all.finish(), (vec![vec!['b'], vec![], vec![], vec!['a', 'c']], vec![3, 0, 3], vec![0, 0, 1]));
    }
}
