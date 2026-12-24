//! One row's stored versions, as an `unchanged` guard compares its basis with the predecessor.
//!
//! A version arrives as one value: its bounds, what it put, every erase that names it, and where it was written
//! ([`Stored`]). Nothing about a version is decided apart from the others, so [`changed_slices`] alone derives what the
//! basis showed of it and what is left of it. The answer names the payload of the version that each slice shows.

#![allow(unexpected_cfgs)]

use rtdb_index::derive::row_changes::{Left, Past, row_changes, told};

use crate::liveness::{ends_by_time, expiry_live_at};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::liveness::live;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_index::derive::row_changes::{Span, at_basis, at_head, joined, pictured};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What a version did to its row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: unchanged_guard
pub enum Kind {
    /// It put a row that expires at `expires`.
    Put { expires: Option<i64> },
    /// It shows no row where it holds: a delete, or a version whose payload was redacted.
    Blank,
    /// It ended the whole row, at every instant.
    Erase,
}

/// What the erases after the basis left of a version, and the first of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: unchanged_guard
pub struct Hidden {
    pub left: Left,
    pub at: u64,
}

/// What the erases left of one version: those of the basis, those after it, and all of them as every read takes them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: unchanged_guard
pub struct Masks {
    pub basis: Left,
    pub later: Option<Hidden>,
    pub now: Left,
}

/// One stored version, with its payload.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug))]
// lean-link: unchanged_guard
pub struct Stored<W> {
    pub lo: i64,
    pub hi: i64,
    pub kind: Kind,
    pub masks: Masks,
    /// The position after the basis at which it was written. `None` for a version of the basis.
    pub at: Option<u64>,
    pub written: W,
}

/// A slice that is shown at only one of the two ends, the payload of the version that it shows, and the position of the
/// change.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct Changed<'a, W> {
    pub lo: i64,
    pub hi: i64,
    pub at: u64,
    pub written: &'a W,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.leftLater
pub open spec fn left_later(masks: Masks) -> Left {
    match masks.later {
        None => Left::Whole,
        Some(hidden) => hidden.left,
    }
}

// lean-link: unchanged_guard
pub open spec fn is_put(kind: Kind) -> bool {
    match kind {
        Kind::Put { .. } => true,
        Kind::Blank => false,
        Kind::Erase => false,
    }
}

// lean-link: unchanged_guard
pub open spec fn ends_row(kind: Kind) -> bool {
    match kind {
        Kind::Put { .. } => false,
        Kind::Blank => false,
        Kind::Erase => true,
    }
}

/// The version's erases are all told. A version that shows no row is judged by what is left of it alone.
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.Explained
pub open spec fn explained(kind: Kind, masks: Masks) -> bool {
    is_put(kind) ==> masks.now == joined(masks.basis, left_later(masks))
}

/// The version was gone at the basis, with every older one of its row, and no reader of either end takes it.
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.gone
pub open spec fn gone(kind: Kind, masks: Masks) -> bool {
    !ends_row(kind) && masks.basis == Left::Nothing && masks.now == Left::Nothing
}

/// The version as the comparison reads it. A row that is dead at `clock` stays dead, so neither end shows it.
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.past
pub open spec fn past_of(lo: i64, hi: i64, kind: Kind, masks: Masks, clock: i64) -> Past {
    Past {
        lo: lo,
        hi: hi,
        shows: masks.basis == Left::Whole && match kind {
            Kind::Put { expires } => live(expires, clock),
            Kind::Blank => false,
            Kind::Erase => false,
        },
        erases: ends_row(kind),
        left: if ends_row(kind) { Left::Whole } else { masks.now },
    }
}

/// The versions that a reader of either end takes, oldest first.
pub open spec fn kept<W>(stored: Seq<Stored<W>>) -> Seq<Stored<W>>
    decreases stored.len(),
{
    if stored.len() == 0 {
        Seq::empty()
    } else if gone(stored[0].kind, stored[0].masks) {
        kept(stored.drop_first())
    } else {
        seq![stored[0]] + kept(stored.drop_first())
    }
}

/// The kept versions as the comparison reads them.
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.pasts
pub open spec fn pasts<W>(stored: Seq<Stored<W>>, clock: i64) -> Seq<Past>
    decreases stored.len(),
{
    if stored.len() == 0 {
        Seq::empty()
    } else if gone(stored[0].kind, stored[0].masks) {
        pasts(stored.drop_first(), clock)
    } else {
        seq![past_of(stored[0].lo, stored[0].hi, stored[0].kind, stored[0].masks, clock)] + pasts(stored.drop_first(), clock)
    }
}

/// How many of the kept versions the basis holds.
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.settled
pub open spec fn settled<W>(stored: Seq<Stored<W>>) -> nat
    decreases stored.len(),
{
    if stored.len() == 0 {
        0
    } else if gone(stored[0].kind, stored[0].masks) || stored[0].at.is_some() {
        settled(stored.drop_first())
    } else {
        settled(stored.drop_first()) + 1
    }
}

/// The slice is handed over with the payload of its version, at a change after `since`.
pub open spec fn handed<W>(changed: Seq<Changed<W>>, stored: Seq<Stored<W>>, since: u64, slice: Span) -> bool {
    &&& slice.version < kept(stored).len()
    &&& exists|j: int| 0 <= j < changed.len() && since < (#[trigger] changed[j]).at && changed[j].lo == slice.lo
        && changed[j].hi == slice.hi && *changed[j].written == kept(stored)[slice.version as int].written
}

proof fn one_more<W>(before: Seq<Stored<W>>, next: Stored<W>, clock: i64)
    ensures
        kept(before.push(next)) == (if gone(next.kind, next.masks) { kept(before) } else { kept(before).push(next) }),
        pasts(before.push(next), clock) == (if gone(next.kind, next.masks) { pasts(before, clock) }
            else { pasts(before, clock).push(past_of(next.lo, next.hi, next.kind, next.masks, clock)) }),
        settled(before.push(next)) == settled(before)
            + (if gone(next.kind, next.masks) || next.at.is_some() { 0nat } else { 1nat }),
        kept(before).len() == pasts(before, clock).len(),
    decreases before.len(),
{
    let all = before.push(next);
    assert(all.len() > 0);
    if before.len() == 0 {
        assert(all[0] == next);
        assert(all.drop_first() =~= before);
        assert(kept(all.drop_first()) =~= Seq::<Stored<W>>::empty());
        assert(pasts(all.drop_first(), clock) =~= Seq::<Past>::empty());
        assert(settled(all.drop_first()) == 0);
        assert(kept(all) =~= if gone(next.kind, next.masks) { kept(before) } else { kept(before).push(next) });
        assert(pasts(all, clock) =~= if gone(next.kind, next.masks) { pasts(before, clock) }
            else { pasts(before, clock).push(past_of(next.lo, next.hi, next.kind, next.masks, clock)) });
    } else {
        assert(all[0] == before[0]);
        assert(all.drop_first() =~= before.drop_first().push(next));
        one_more(before.drop_first(), next, clock);
        assert(kept(all) =~= if gone(next.kind, next.masks) { kept(before) } else { kept(before).push(next) });
        assert(pasts(all, clock) =~= if gone(next.kind, next.masks) { pasts(before, clock) }
            else { pasts(before, clock).push(past_of(next.lo, next.hi, next.kind, next.masks, clock)) });
    }
}

}

/// What two erases of one version leave together.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == joined(first, second)))]
fn join(first: Left, second: Left) -> Left {
    match (first, second) {
        (Left::Nothing, _) | (_, Left::Nothing) => Left::Nothing,
        (Left::Empty, _) | (_, Left::Empty) => Left::Empty,
        (Left::Whole, Left::Whole) => Left::Whole,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Masks {
    /// No erase told yet, and what every read takes of the version.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == (Masks { basis: Left::Whole, later: None, now }),
    ))]
    pub fn read(now: Left) -> Self { Self { basis: Left::Whole, later: None, now } }

    /// Whether the version was gone at the basis and is gone now.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == (self.basis == Left::Nothing && self.now == Left::Nothing),
    ))]
    pub fn hidden_at_both_ends(&self) -> bool { matches!(self.basis, Left::Nothing) && matches!(self.now, Left::Nothing) }

    /// The masks with one more erase, which `at` places before or after the basis `since`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out.now == self.now,
            at <= since ==> out.later == self.later && out.basis == joined(self.basis, left),
            at > since ==> {
                &&& out.basis == self.basis
                &&& out.later matches Some(hidden) && hidden.left == joined(left_later(self), left) && hidden.at <= at
                    && (hidden.at == at || (self.later matches Some(earlier) && hidden.at == earlier.at))
                &&& (self.later matches Some(earlier) ==> (out.later matches Some(hidden) && hidden.at <= earlier.at))
            },
    ))]
    #[must_use]
    pub fn erased(self, since: u64, at: u64, left: Left) -> Self {
        if at <= since { return Self { basis: join(self.basis, left), later: self.later, now: self.now }; }
        let later = match self.later {
            None => Hidden { left: join(Left::Whole, left), at },
            Some(earlier) => Hidden { left: join(earlier.left, left), at: if earlier.at <= at { earlier.at } else { at } },
        };
        Self { basis: self.basis, later: Some(later), now: self.now }
    }
}

/// The slices of a row that are shown at only one of the basis `since` and the predecessor. `stored` holds the row's
/// versions after the basis and those that stood there, oldest first, and `clock` is the time of the basis.
///
/// `None` where the history does not tell them: a mask that no erase explains, a version of the basis after an edit, edits
/// out of order, or, unless the change is of a version left out because it shows at neither end (`superseded`), no edit and no
/// erase at all, although the change index names the row.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        settled(stored@) == kept(stored@).len() && !superseded
            && (forall|i: int| 0 <= i < stored@.len() ==> (#[trigger] stored@[i]).masks.later is None) ==> out is None,
        out matches Some(changed) ==> {
        let history = pasts(stored@, clock);
        let basis = settled(stored@) as int;
        &&& basis <= history.len()
        &&& forall|i: int| 0 <= i < stored@.len() ==> explained((#[trigger] stored@[i]).kind, stored@[i].masks)
        &&& forall|slice: Span| #[trigger] at_basis(history, basis, slice) && !at_head(history, slice)
            ==> handed(changed@, stored@, since, slice)
        &&& forall|slice: Span| #[trigger] at_head(history, slice) && !at_basis(history, basis, slice)
            ==> handed(changed@, stored@, since, slice)
    },
))]
pub fn changed_slices<'a, W>(stored: &'a [Stored<W>], clock: i64, since: u64, superseded: bool) -> Option<Vec<Changed<'a, W>>> {
    let mut history: Vec<Past> = Vec::new();
    let mut written: Vec<&'a W> = Vec::new();
    let mut positions: Vec<u64> = Vec::new();
    let mut erased: Option<u64> = None;
    let mut basis: usize = 0;
    let mut index: usize = 0;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(stored@.take(0) =~= Seq::<Stored<W>>::empty());
        assert(history@ =~= pasts(stored@.take(0), clock));
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            index <= stored@.len(),
            basis == settled(stored@.take(index as int)),
            history@.len() <= index,
            positions@.len() + basis == history@.len(),
            history@ == pasts(stored@.take(index as int), clock),
            history@.len() == kept(stored@.take(index as int)).len(),
            written@.len() == history@.len(),
            forall|i: int| 0 <= i < written@.len() ==> *(#[trigger] written@[i]) == kept(stored@.take(index as int))[i].written,
            forall|i: int| 0 <= i < index ==> explained((#[trigger] stored@[i]).kind, stored@[i].masks),
            (forall|i: int| 0 <= i < index ==> (#[trigger] stored@[i]).masks.later is None) ==> erased is None,
        decreases stored@.len() - index,
    ))]
    while index < stored.len() {
        let version = &stored[index];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(stored@.take(index as int).push(stored@[index as int]) =~= stored@.take(index + 1));
            one_more(stored@.take(index as int), stored@[index as int], clock);
        }
        let (is_put, is_erase, expires) = match version.kind {
            Kind::Put { expires } => (true, false, expires),
            Kind::Blank => (false, false, None),
            Kind::Erase => (false, true, None),
        };
        let later = match version.masks.later {
            None => Left::Whole,
            Some(hidden) => {
                erased = match erased {
                    Some(first) if first <= hidden.at => Some(first),
                    _ => Some(hidden.at),
                };
                hidden.left
            }
        };
        if is_put && !told(version.masks.basis, later, version.masks.now) { return None; }
        let whole = matches!(version.masks.basis, Left::Whole);
        let was_gone = !is_erase && version.masks.hidden_at_both_ends();
        if !was_gone {
            match version.at {
                None => {
                    if positions.len() != 0 { return None; }
                    basis += 1;
                }
                Some(at) => {
                    let count = positions.len();
                    if count != 0 && positions[count - 1] > at { return None; }
                    positions.push(at);
                }
            }
            history.push(Past {
                lo: version.lo, hi: version.hi, shows: whole && is_put && expiry_live_at(expires, clock), erases: is_erase,
                left: if is_erase { Left::Whole } else { version.masks.now },
            });
            written.push(&version.written);
        }
        index += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(stored@.take(index as int) =~= stored@);
    }
    if positions.len() == 0 && erased.is_none() && !superseded { return None; }
    let images = row_changes(&history, basis, &positions, erased, since)?;
    let mut changed: Vec<Changed<'a, W>> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            next <= images@.len(),
            changed@.len() == next,
            written@.len() == kept(stored@).len(),
            forall|i: int| 0 <= i < written@.len() ==> *(#[trigger] written@[i]) == kept(stored@)[i].written,
            forall|j: int| 0 <= j < next ==> (#[trigger] images@[j]).slice.version < written@.len()
                && changed@[j].lo == images@[j].slice.lo && changed@[j].hi == images@[j].slice.hi
                && changed@[j].at == images@[j].at && *changed@[j].written == kept(stored@)[images@[j].slice.version as int].written,
        decreases images@.len() - next,
    ))]
    while next < images.len() {
        let image = images[next];
        if image.slice.version >= written.len() { return None; }
        changed.push(Changed { lo: image.slice.lo, hi: image.slice.hi, at: image.at, written: written[image.slice.version] });
        next += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|slice: Span| #[trigger] pictured(images@, since, slice) implies handed(changed@, stored@, since, slice) by {
            let j = choose|j: int| 0 <= j < images@.len() && (#[trigger] images@[j]).slice == slice && since < images@[j].at;
            assert(images@[j].slice.version < written@.len());
            assert(changed@[j].at == images@[j].at);
        }
    }
    Some(changed)
}

/// Which of the rows that a guard's seek found the judge is given.
#[derive(Clone, Copy)]
pub enum Sought {
    /// Every row at the guard's places.
    Any,
    /// Those that were live at the clock of the basis and that time alone can still end.
    Ending { clock: i64 },
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The judge is given a row whose place the guard admits and that expires at `expires`.
pub open spec fn is_given(sought: Sought, admitted: bool, expires: Option<i64>) -> bool {
    admitted && match sought {
        Sought::Any => true,
        Sought::Ending { clock } => expires is Some && live(expires, clock),
    }
}

/// Whether the guard admits a row's place, and when the row expires.
pub type Sight<R> = spec_fn(R) -> (bool, Option<i64>);

/// The caller reads whether the guard admits a row's place, and the row's expiry, as `seen`.
pub open spec fn reads_rows<R, Reads: Fn(&R) -> (bool, Option<i64>)>(
    reads: Reads, seen: Sight<R>,
) -> bool {
    &&& forall|row: R| #[trigger] call_requires(reads, (&row,))
    &&& forall|row: R, reply: (bool, Option<i64>)| #[trigger] call_ensures(reads, (&row,), reply) ==> reply == seen(row)
}

proof fn pushed<R>(rows: Seq<R>, last: R)
    ensures forall|row: R| #[trigger] rows.push(last).contains(row) <==> rows.contains(row) || row == last,
{
    let all = rows.push(last);
    assert forall|row: R| #[trigger] all.contains(row) implies rows.contains(row) || row == last by {
        let i = choose|i: int| 0 <= i < all.len() && all[i] == row;
        if i < rows.len() { assert(rows[i] == row); }
    }
    assert forall|row: R| rows.contains(row) || row == last implies #[trigger] all.contains(row) by {
        if rows.contains(row) {
            let i = choose|i: int| 0 <= i < rows.len() && rows[i] == row;
            assert(all[i] == row);
        } else {
            assert(all[rows.len() as int] == row);
        }
    }
}

}

/// The rows that the judge is given, in the order found: each found row that `sought` asks for, and no other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires reads_rows(reads, seen@),
    ensures forall|row: R| #[trigger] out@.contains(row)
        <==> found@.contains(row) && is_given(sought, seen@(row).0, seen@(row).1),
))]
pub fn sought_rows<R, Reads: Fn(&R) -> (bool, Option<i64>)>(
    found: Vec<R>, sought: Sought, reads: Reads,
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))] seen: Ghost<Sight<R>>,
) -> Vec<R> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = found@; }
    let mut found = found;
    let mut reversed: Vec<R> = Vec::new();
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant forall|row: R| #[trigger] all.contains(row) <==> found@.contains(row) || reversed@.contains(row),
        decreases found@.len(),
    ))]
    while found.len() > 0 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost left = found@;
            let ghost moved = reversed@;
        }
        if let Some(row) = found.pop() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(found@.push(row) =~= left);
                pushed(found@, row);
                pushed(moved, row);
            }
            reversed.push(row);
        }
    }
    let mut out: Vec<R> = Vec::new();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(found@ =~= Seq::<R>::empty()); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            reads_rows(reads, seen@),
            forall|row: R| #[trigger] all.contains(row) && is_given(sought, seen@(row).0, seen@(row).1)
                ==> reversed@.contains(row) || out@.contains(row),
            forall|row: R| #[trigger] reversed@.contains(row) ==> all.contains(row),
            forall|row: R| #[trigger] out@.contains(row)
                ==> all.contains(row) && is_given(sought, seen@(row).0, seen@(row).1),
        decreases reversed@.len(),
    ))]
    while reversed.len() > 0 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost left = reversed@;
            let ghost given = out@;
        }
        if let Some(row) = reversed.pop() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(reversed@.push(row) =~= left);
                pushed(reversed@, row);
                pushed(given, row);
                assert forall|other: R| #[trigger] reversed@.contains(other) implies all.contains(other) by {
                    assert(reversed@.push(row).contains(other));
                }
                assert(reversed@.push(row).contains(row));
            }
            let (admitted, expires) = reads(&row);
            let asked = match sought {
                Sought::Any => true,
                Sought::Ending { clock } => ends_by_time(expires, clock),
            };
            if admitted && asked { out.push(row); }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(reversed@ =~= Seq::<R>::empty()); }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(lo: i64, hi: i64, at: Option<u64>, written: char) -> Stored<char> {
        Stored { lo, hi, kind: Kind::Put { expires: None }, masks: Masks::read(Left::Whole), at, written }
    }

    fn slices(changed: Option<Vec<Changed<'_, char>>>) -> Option<Vec<(i64, i64, u64, char)>> {
        changed.map(|changed| changed.iter().map(|slice| (slice.lo, slice.hi, slice.at, *slice.written)).collect())
    }

    #[test]
    fn an_edit_hands_over_the_slice_it_took_and_the_one_it_put() {
        let mut found = slices(changed_slices(&[put(0, 9, None, 'a'), put(0, 9, Some(4), 'b')], 0, 3, false)).unwrap();
        found.sort_unstable();
        assert_eq!(found, [(0, 9, 4, 'a'), (0, 9, 4, 'b')]);
    }

    #[test]
    fn a_mask_that_no_erase_explains_tells_nothing() {
        let hidden = Stored { masks: Masks::read(Left::Nothing), ..put(0, 9, None, 'a') };
        assert_eq!(slices(changed_slices(&[hidden, put(0, 9, Some(4), 'b')], 0, 3, false)), None);
        let told = Stored { masks: Masks::read(Left::Nothing).erased(3, 5, Left::Nothing), ..hidden };
        assert_eq!(slices(changed_slices(&[told], 0, 3, false)), Some(vec![(0, 9, 5, 'a')]));
        let before = Stored { masks: Masks::read(Left::Nothing).erased(3, 2, Left::Nothing), ..hidden };
        assert_eq!(slices(changed_slices(&[before, put(0, 9, Some(4), 'b')], 0, 3, false)), Some(vec![(0, 9, 4, 'b')]));
    }

    #[test]
    fn the_judge_is_given_each_row_that_the_guard_asks_for_in_order() {
        let found = vec![(1, true, None), (2, false, Some(9)), (3, true, Some(9)), (4, true, Some(5)), (5, true, Some(8))];
        let given = |sought| sought_rows(found.clone(), sought, |row: &(u8, bool, Option<i64>)| (row.1, row.2)).iter().map(|row| row.0).collect::<Vec<_>>();
        assert_eq!(given(Sought::Any), [1, 3, 4, 5]);
        assert_eq!(given(Sought::Ending { clock: 5 }), [3, 5]);
    }

    #[test]
    fn a_named_row_without_a_change_is_told_only_for_an_earlier_generation() {
        assert_eq!(slices(changed_slices(&[put(0, 9, None, 'a')], 0, 3, false)), None);
        assert_eq!(slices(changed_slices(&[put(0, 9, None, 'a')], 0, 3, true)), Some(vec![]));
    }

    #[test]
    fn a_version_of_the_basis_after_an_edit_and_an_earlier_edit_are_refused() {
        assert_eq!(slices(changed_slices(&[put(0, 9, Some(4), 'a'), put(0, 9, None, 'b')], 0, 3, false)), None);
        assert_eq!(slices(changed_slices(&[put(0, 9, Some(5), 'a'), put(0, 9, Some(4), 'b')], 0, 3, false)), None);
    }

    #[test]
    fn a_row_that_is_dead_at_the_basis_is_no_change() {
        let dead = Stored { kind: Kind::Put { expires: Some(7) }, ..put(0, 9, None, 'a') };
        assert_eq!(slices(changed_slices(&[dead, put(0, 9, Some(4), 'b')], 7, 3, false)), Some(vec![(0, 9, 4, 'b')]));
    }
}
