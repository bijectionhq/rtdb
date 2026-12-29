//! Which of a time series block's cut-stamped retraction deltas a read at a cut sees: the one rule every
//! `VersionedRetractions` operation decides by, and the type that keeps the deltas in that order.
//!
//! The deltas ascend strictly by version, so the deltas committed at or before `cut` are exactly a prefix, and
//! [`seen_at`] is its length. The effective mask, the point and range checks, the retracted count, recording a delta,
//! compaction through a floor, fork truncation and in-place rewind all take that prefix, and [`slot_at`] decides
//! whether a recorded delta merges into the last seen one or is inserted right after the prefix. Lean
//! `RTDB.Read.Changes.seenAt` states the rule (`seen_prefix_is_filter`: on ascending versions the prefix is the
//! deltas at or before the cut; control `seen_needs_ascending`); `verification/verus/retraction_cut` mounts this
//! file, and the link area `series_slot` proves `seen_prefix` equal to it.
//!
//! [`masked_at`] decides whether one row is hidden at a cut. Its `masked` is the mask of Lean
//! `RTDB.Erase.SeriesInstant.Slot.openAt`. What a bitmap holds is the caller's answer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::{algebra::cut, coord::Version};

#[cfg(verus_keep_ghost)]
verus! {
    /// The deltas ascend strictly by version (the representation invariant of [`Deltas`]).
    pub open spec fn ascending<T>(deltas: Seq<(Version, T)>) -> bool {
        forall |i: int, j: int| 0 <= i < j < deltas.len() ==> (#[trigger] deltas[i]).0.0 < (#[trigger] deltas[j]).0.0
    }

    /// The versions of the deltas, in their order.
    pub open spec fn stamps<T>(deltas: Seq<(Version, T)>) -> Seq<u64> {
        Seq::new(deltas.len(), |i: int| deltas[i].0.0)
    }

    /// Which masks name the row.
    pub type Names<T> = spec_fn(T) -> bool;

    /// Whether each delta names the row.
    pub open spec fn naming<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool) -> Seq<bool> {
        Seq::new(deltas.len(), |i: int| names(deltas[i].1))
    }

    /// The first `seen` versions are at or before `cut`, and no other one is.
    // lean-link: series_slot = RTDB.Read.Changes.seenAt
    pub open spec fn seen_prefix(stamps: Seq<u64>, cut: u64, seen: int) -> bool {
        &&& 0 <= seen
        &&& seen <= stamps.len()
        &&& forall|i: int| 0 <= i && i < seen ==> (#[trigger] stamps[i]) <= cut
        &&& forall|i: int| seen <= i && i < stamps.len() ==> cut < (#[trigger] stamps[i])
    }

    /// The base names the row, or a delta at or before `cut` does.
    // lean-link: series_slot = RTDB.Erase.SeriesInstant.Slot.openAt
    pub open spec fn masked(base: bool, stamps: Seq<u64>, names: Seq<bool>, cut: u64) -> bool {
        base || (exists|i: int| 0 <= i && i < stamps.len() && names[i] && (#[trigger] stamps[i]) <= cut)
    }

    pub open spec fn reads_names<T, F: Fn(&T) -> bool>(names_row: F, names: Names<T>) -> bool {
        &&& forall|mask: &T| #[trigger] call_requires(names_row, (mask,))
        &&& forall|mask: &T, held: bool| #[trigger] call_ensures(names_row, (mask,), held) ==> held == names(*mask)
    }
}

/// The number of leading deltas committed at or before `cut`: every delta before it is seen at `cut`, and none
/// after it is.
#[cfg_attr(verus_keep_ghost, verus_spec(seen =>
    requires ascending(deltas@),
    ensures
        seen <= deltas@.len(),
        forall |i: int| 0 <= i < seen ==> (#[trigger] deltas@[i]).0.0 <= cut.0,
        forall |i: int| seen <= i < deltas@.len() ==> cut.0 < (#[trigger] deltas@[i]).0.0,
        seen_prefix(stamps(deltas@), cut.0, seen as int),
))]
pub fn seen_at<T>(deltas: &[(Version, T)], cut: Version) -> usize {
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (delta.0.0 <= cut.0)))]
        |delta: &(Version, T)| -> bool { delta.0.0 <= cut.0 }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|delta: (Version, T)| delta.0.0 <= cut.0) }
    let seen = cut::partition_point(deltas, test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i && i < seen implies (#[trigger] stamps(deltas@)[i]) <= cut.0 by {
            assert(deltas@[i].0.0 <= cut.0);
        }
        assert forall|i: int| seen <= i && i < stamps(deltas@).len() implies cut.0 < (#[trigger] stamps(deltas@)[i]) by {
            assert(cut.0 < deltas@[i].0.0);
        }
    }
    seen
}

/// Whether a read at `cut` finds the row hidden. `base` says that the base mask names it, and `names_row` whether the mask of
/// a delta does.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        ascending(deltas@),
        forall|mask: &T| #[trigger] call_requires(names_row, (mask,)),
    ensures forall|names: Names<T>| #[trigger] reads_names(names_row, names) ==>
        out == masked(base, stamps(deltas@), naming(deltas@, names), cut.0),
))]
pub fn masked_at<T, F: Fn(&T) -> bool>(base: bool, deltas: &[(Version, T)], cut: Version, names_row: F) -> bool {
    if base { return true; }
    let seen = seen_at(deltas, cut);
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= seen <= deltas@.len(),
            seen_prefix(stamps(deltas@), cut.0, seen as int),
            forall|mask: &T| #[trigger] call_requires(names_row, (mask,)),
            forall|names: Names<T>| #[trigger] reads_names(names_row, names) ==>
                forall|i: int| 0 <= i < at ==> !(#[trigger] naming(deltas@, names)[i]),
        decreases seen - at,
    ))]
    while at < seen {
        if names_row(&deltas[at].1) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|names: Names<T>| #[trigger] reads_names(names_row, names) implies
                    masked(base, stamps(deltas@), naming(deltas@, names), cut.0) by {
                    assert(naming(deltas@, names)[at as int]);
                    assert(stamps(deltas@)[at as int] <= cut.0);
                }
            }
            return true;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<T>| #[trigger] reads_names(names_row, names) implies
            !masked(base, stamps(deltas@), naming(deltas@, names), cut.0) by {
            assert forall|i: int| 0 <= i && i < stamps(deltas@).len() && naming(deltas@, names)[i]
                implies !((#[trigger] stamps(deltas@)[i]) <= cut.0) by {
                if i < seen { assert(!naming(deltas@, names)[i]); }
            }
        }
    }
    false
}

/// Where [`Deltas::record`] puts a delta committed at a version, and the delta it merges into, if one is already recorded
/// at that version.
pub struct DeltaSlot {
    /// [`seen_at`] at the delta's version.
    pub seen: usize,
    /// The index of the delta recorded at that version: the last seen one. When there is none, the new delta is
    /// inserted at `seen`.
    pub merge: Option<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// `deltas` with `delta` put at `at`.
    pub open spec fn inserted<T>(deltas: Seq<(Version, T)>, at: int, delta: (Version, T)) -> Seq<(Version, T)> {
        deltas.subrange(0, at).push(delta) + deltas.subrange(at, deltas.len() as int)
    }

    proof fn inserted_at<T>(deltas: Seq<(Version, T)>, at: int, delta: (Version, T))
        requires 0 <= at <= deltas.len(),
        ensures
            inserted(deltas, at, delta).len() == deltas.len() + 1,
            forall |k: int| 0 <= k <= deltas.len() ==> #[trigger] inserted(deltas, at, delta)[k]
                == (if k < at { deltas[k] } else if k == at { delta } else { deltas[k - 1] }),
    {
        let out = inserted(deltas, at, delta);
        assert(out.len() == deltas.len() + 1);
        assert forall |k: int| 0 <= k <= deltas.len() implies #[trigger] out[k] == (if k < at { deltas[k] }
            else if k == at { delta } else { deltas[k - 1] }) by {
            if k < at {
                assert(out[k] == deltas.subrange(0, at).push(delta)[k]);
            } else if k == at {
                assert(out[k] == deltas.subrange(0, at).push(delta)[k]);
            } else {
                assert(out[k] == deltas.subrange(at, deltas.len() as int)[k - at - 1]);
            }
        }
    }

    /// Putting a delta between an older and a newer one keeps the deltas ascending.
    pub proof fn inserted_ascends<T>(deltas: Seq<(Version, T)>, at: int, delta: (Version, T))
        requires
            ascending(deltas),
            0 <= at <= deltas.len(),
            at == 0 || deltas[at - 1].0.0 < delta.0.0,
            at == deltas.len() || delta.0.0 < deltas[at].0.0,
        ensures ascending(inserted(deltas, at, delta)), inserted(deltas, at, delta).len() == deltas.len() + 1,
    {
        let out = inserted(deltas, at, delta);
        inserted_at(deltas, at, delta);
        assert forall |a: int, b: int| 0 <= a < b < out.len() implies (#[trigger] out[a]).0.0 < (#[trigger] out[b]).0.0 by {
            if b < at {
                assert(deltas[a].0.0 < deltas[b].0.0);
            } else if b == at {
                if a < at - 1 {
                    assert(deltas[a].0.0 < deltas[at - 1].0.0);
                }
            } else if a < at {
                assert(deltas[a].0.0 < deltas[b - 1].0.0);
            } else if a == at {
                if b - 1 > at {
                    assert(deltas[at].0.0 < deltas[b - 1].0.0);
                }
            } else {
                assert(deltas[a - 1].0.0 < deltas[b - 1].0.0);
            }
        }
    }
}

/// Where a delta committed at `committed_at` goes. A recorded delta at that version is the last one seen, and it is
/// merged into; otherwise every seen delta is older and every other one newer, so inserting the new delta at `seen`
/// keeps the deltas ascending (`inserted_ascends`).
#[cfg_attr(verus_keep_ghost, verus_spec(slot =>
    requires ascending(deltas@),
    ensures
        slot.seen <= deltas@.len(),
        forall |i: int| 0 <= i < slot.seen ==> (#[trigger] deltas@[i]).0.0 <= committed_at.0,
        forall |i: int| slot.seen <= i < deltas@.len() ==> committed_at.0 < (#[trigger] deltas@[i]).0.0,
        slot.merge is Some ==> slot.seen > 0 && slot.merge->Some_0 == slot.seen - 1
            && deltas@[slot.seen - 1].0.0 == committed_at.0,
        slot.merge is None ==> forall |i: int| 0 <= i < deltas@.len() ==> (#[trigger] deltas@[i]).0.0 != committed_at.0,
        slot.merge is None ==> (slot.seen == 0 || deltas@[slot.seen - 1].0.0 < committed_at.0),
))]
pub fn slot_at<T>(deltas: &[(Version, T)], committed_at: Version) -> DeltaSlot {
    let seen = seen_at(deltas, committed_at);
    if seen > 0 && deltas[seen - 1].0.0 == committed_at.0 {
        return DeltaSlot { seen, merge: Some(seen - 1) };
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall |i: int| 0 <= i < deltas@.len() implies (#[trigger] deltas@[i]).0.0 != committed_at.0 by {
            if i < seen as int - 1 {
                assert(deltas@[i].0.0 < deltas@[seen - 1].0.0);
            }
        }
    }
    DeltaSlot { seen, merge: None }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// Appending a delta newer than the last keeps the deltas ascending.
    pub proof fn pushed_ascends<T>(deltas: Seq<(Version, T)>, delta: (Version, T))
        requires ascending(deltas), deltas.len() == 0 || deltas.last().0.0 < delta.0.0,
        ensures ascending(deltas.push(delta)),
    {
        let out = deltas.push(delta);
        assert forall |a: int, b: int| 0 <= a < b < out.len() implies (#[trigger] out[a]).0.0 < (#[trigger] out[b]).0.0 by {
            assert(out[a] == deltas[a]);
            if b < deltas.len() {
                assert(out[b] == deltas[b]);
            } else if a < deltas.len() - 1 {
                assert(deltas[a].0.0 < deltas[deltas.len() - 1].0.0);
            }
        }
    }
}

/// Whether a decoded delta at `version` may follow the one decoded before it (`previous`): the deltas ascend
/// strictly, so it must be newer. Every accepted sequence is `ascending` (`pushed_ascends`), the invariant every
/// other rule here requires. [`Deltas::push`] takes no other delta.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous is None || previous->Some_0.0 < version.0),
))]
pub fn follows(previous: Option<Version>, version: Version) -> bool {
    match previous {
        Some(previous) => previous.0 < version.0,
        None => true,
    }
}

/// The cut-stamped deltas of one block. Each change keeps them ascending, so no caller can break the order that every read
/// decides by.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Deltas<T> {
    held: Vec<(Version, T)>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<T> Deltas<T> {
        pub closed spec fn list(self) -> Seq<(Version, T)> { self.held@ }

        pub open spec fn well(self) -> bool { ascending(self.list()) }
    }

    /// Whether a read at `cut` finds a row hidden by the deltas alone.
    pub open spec fn hidden<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, cut: u64) -> bool {
        masked(false, stamps(deltas), naming(deltas, names), cut)
    }

    pub open spec fn merges<T, J: FnOnce(T, T) -> T>(join: J, names: Names<T>) -> bool {
        forall|held: T, more: T, joined: T| #[trigger] call_ensures(join, (held, more), joined)
            ==> names(joined) == (names(held) || names(more))
    }

    /// One insertion, or one replacement at the same version by the result of the merge.
    /// Every other delta is retained unchanged, including those later than the new delta.
    pub open spec fn recorded_at<T, J: FnOnce(T, T) -> T>(
        before: Seq<(Version, T)>, after: Seq<(Version, T)>, version: Version, delta: T, join: J, at: int,
    ) -> bool {
        &&& 0 <= at <= before.len()
        &&& (after == inserted(before, at, (version, delta)) || {
            &&& at < before.len() && at < after.len()
            &&& before[at].0 == version
            &&& call_ensures(join, (before[at].1, delta), after[at].1)
            &&& after == before.update(at, (version, after[at].1))
        })
    }

    pub open spec fn recorded<T, J: FnOnce(T, T) -> T>(
        before: Seq<(Version, T)>, after: Seq<(Version, T)>, version: Version, delta: T, join: J,
    ) -> bool {
        exists|at: int| #[trigger] recorded_at(before, after, version, delta, join, at)
    }

    pub proof fn hides<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, cut: u64, i: int)
        requires 0 <= i < deltas.len(), names(deltas[i].1), deltas[i].0.0 <= cut,
        ensures hidden(deltas, names, cut),
    {
        assert(naming(deltas, names)[i]);
        assert(stamps(deltas)[i] <= cut);
    }

    pub proof fn hidden_by<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, cut: u64) -> (i: int)
        requires hidden(deltas, names, cut),
        ensures 0 <= i < deltas.len(), names(deltas[i].1), deltas[i].0.0 <= cut,
    {
        let i = choose|i: int| 0 <= i && i < stamps(deltas).len() && naming(deltas, names)[i]
            && (#[trigger] stamps(deltas)[i]) <= cut;
        assert(naming(deltas, names)[i]);
        i
    }

    proof fn an_inserted_delta_hides<T>(
        deltas: Seq<(Version, T)>, at: int, delta: (Version, T), names: spec_fn(T) -> bool, cut: u64,
    )
        requires 0 <= at <= deltas.len(),
        ensures hidden(inserted(deltas, at, delta), names, cut)
            == (hidden(deltas, names, cut) || (names(delta.1) && delta.0.0 <= cut)),
    {
        let out = inserted(deltas, at, delta);
        inserted_at(deltas, at, delta);
        if names(delta.1) && delta.0.0 <= cut {
            assert(out[at] == delta);
            hides(out, names, cut, at);
        }
        if hidden(deltas, names, cut) {
            let i = hidden_by(deltas, names, cut);
            let k = if i < at { i } else { i + 1 };
            assert(out[k] == deltas[i]);
            hides(out, names, cut, k);
        }
        if hidden(out, names, cut) {
            let k = hidden_by(out, names, cut);
            if k < at {
                assert(out[k] == deltas[k]);
                hides(deltas, names, cut, k);
            } else if k > at {
                assert(out[k] == deltas[k - 1]);
                hides(deltas, names, cut, k - 1);
            } else {
                assert(out[k] == delta);
            }
        }
    }

    proof fn a_merged_delta_hides<T>(
        deltas: Seq<(Version, T)>, at: int, joined: T, delta: T, names: spec_fn(T) -> bool, cut: u64,
    )
        requires 0 <= at < deltas.len(), names(joined) == (names(deltas[at].1) || names(delta)),
        ensures hidden(deltas.update(at, (deltas[at].0, joined)), names, cut)
            == (hidden(deltas, names, cut) || (names(delta) && deltas[at].0.0 <= cut)),
    {
        let out = deltas.update(at, (deltas[at].0, joined));
        assert(out[at] == (deltas[at].0, joined));
        if names(delta) && deltas[at].0.0 <= cut { hides(out, names, cut, at); }
        if hidden(deltas, names, cut) {
            let i = hidden_by(deltas, names, cut);
            if i != at { assert(out[i] == deltas[i]); }
            hides(out, names, cut, i);
        }
        if hidden(out, names, cut) {
            let k = hidden_by(out, names, cut);
            if k != at {
                assert(out[k] == deltas[k]);
                hides(deltas, names, cut, k);
            } else if names(deltas[at].1) {
                hides(deltas, names, cut, at);
            }
        }
    }
}

#[allow(clippy::derivable_impls, reason = "The mounted proof needs the empty delta list contract.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Default> Default for Deltas<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.list().len() == 0))]
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Deltas<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.list() == Seq::<(Version, T)>::empty()))]
    pub fn new() -> Self {
        let out = Self { held: Vec::new() };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.list() =~= Seq::<(Version, T)>::empty()); }
        out
    }

    /// Every delta, the oldest first.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.list()))]
    pub fn all(&self) -> &[(Version, T)] { self.held.as_slice() }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.list().len() == 0)))]
    pub fn is_empty(&self) -> bool { self.held.len() == 0 }

    /// The deltas that a read at `cut` sees.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            seen_prefix(stamps(self.list()), cut.0, out@.len() as int),
            out@ == self.list().subrange(0, out@.len() as int),
    ))]
    pub fn seen(&self, cut: Version) -> &[(Version, T)] {
        let seen = seen_at(self.held.as_slice(), cut);
        let (seen, _) = self.held.as_slice().split_at(seen);
        #[cfg(verus_keep_ghost)]
        proof! { assert(seen@ =~= self.list().subrange(0, seen@.len() as int)); }
        seen
    }

    /// Adds a delta newer than every other one. False, and nothing is added, where it is not newer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out == (old(self).list().len() == 0 || old(self).list().last().0.0 < committed_at.0),
            final(self).list() == if out { old(self).list().push((committed_at, delta)) } else { old(self).list() },
    ))]
    pub fn push(&mut self, committed_at: Version, delta: T) -> bool {
        let newest = if self.held.len() == 0 { None } else { Some(self.held[self.held.len() - 1].0) };
        if !follows(newest, committed_at) { return false; }
        #[cfg(verus_keep_ghost)]
        proof! { pushed_ascends(self.held@, (committed_at, delta)); }
        self.held.push((committed_at, delta));
        true
    }

    /// Records `delta` as committed at `committed_at`. A read from that version on finds its rows hidden too, and no earlier
    /// read does. `join` gives the rows of two deltas of one version.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).well(),
            forall|held: T, more: T| #[trigger] call_requires(join, (held, more)),
        ensures
            final(self).well(),
            recorded(old(self).list(), final(self).list(), committed_at, delta, join),
            forall|names: Names<T>, cut: u64| merges(join, names) ==> #[trigger] hidden(final(self).list(), names, cut)
                == (hidden(old(self).list(), names, cut) || (names(delta) && committed_at.0 <= cut)),
    ))]
    pub fn record<F: FnOnce(T, T) -> T>(&mut self, committed_at: Version, delta: T, join: F) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.held@; }
        let slot = slot_at(self.held.as_slice(), committed_at);
        match slot.merge {
            Some(at) => {
                let (version, held) = self.held.remove(at);
                let joined = join(held, delta);
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost made = joined; }
                self.held.insert(at, (version, joined));
                #[cfg(verus_keep_ghost)]
                proof! {
                    let place = at as int;
                    assert(self.held@ =~= before.update(place, (before[place].0, made)));
                    assert(before[place].0 == committed_at);
                    assert(self.held@[place].1 == made);
                    assert(call_ensures(join, (before[place].1, delta), made));
                    assert(recorded_at(before, self.held@, committed_at, delta, join, place));
                    assert forall|i: int, j: int| 0 <= i < j < self.held@.len()
                        implies (#[trigger] self.held@[i]).0.0 < (#[trigger] self.held@[j]).0.0 by {
                        assert(before[i].0.0 < before[j].0.0);
                    }
                    assert forall|names: Names<T>, cut: u64| merges(join, names) implies #[trigger] hidden(self.held@, names, cut)
                        == (hidden(before, names, cut) || (names(delta) && committed_at.0 <= cut)) by {
                        a_merged_delta_hides(before, place, made, delta, names, cut);
                    }
                }
            }
            None => {
                self.held.insert(slot.seen, (committed_at, delta));
                #[cfg(verus_keep_ghost)]
                proof! {
                    let place = slot.seen as int;
                    assert(self.held@ =~= inserted(before, place, (committed_at, delta)));
                    assert(recorded_at(before, self.held@, committed_at, delta, join, place));
                    inserted_ascends(before, place, (committed_at, delta));
                    assert forall|names: Names<T>, cut: u64| merges(join, names) implies #[trigger] hidden(self.held@, names, cut)
                        == (hidden(before, names, cut) || (names(delta) && committed_at.0 <= cut)) by {
                        an_inserted_delta_hides(before, place, (committed_at, delta), names, cut);
                    }
                }
            }
        }
    }

    /// Drops every delta committed after `cut`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(),
        ensures
            final(self).well(),
            seen_prefix(stamps(old(self).list()), cut.0, final(self).list().len() as int),
            final(self).list() == old(self).list().subrange(0, final(self).list().len() as int),
    ))]
    pub fn rewind(&mut self, cut: Version) {
        let seen = seen_at(self.held.as_slice(), cut);
        self.held.truncate(seen);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.list() =~= old(self).list().subrange(0, seen as int)); }
    }

    /// Takes out the deltas committed at or before `floor`. The newer ones stay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            seen_prefix(stamps(old(self).list()), floor.0, out@.len() as int),
            out@ == old(self).list().subrange(0, out@.len() as int),
            final(self).list() == old(self).list().subrange(out@.len() as int, old(self).list().len() as int),
    ))]
    pub fn take_through(&mut self, floor: Version) -> Vec<(Version, T)> {
        let seen = seen_at(self.held.as_slice(), floor);
        let mut rest = self.held.split_off(seen);
        core::mem::swap(&mut self.held, &mut rest);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rest@ =~= old(self).list().subrange(0, seen as int));
            assert(self.list() =~= old(self).list().subrange(seen as int, old(self).list().len() as int));
        }
        rest
    }
}

#[cfg(test)]
mod tests {
    use super::{Deltas, masked_at, seen_at};
    use rtdb_storage_encoding::coord::Version;

    #[test]
    fn the_seen_prefix_is_every_delta_at_or_before_the_cut() {
        let deltas = [(Version(2), ()), (Version(4), ()), (Version(7), ())];
        for cut in 0..10 {
            for count in 0..=deltas.len() {
                let slice = &deltas[..count];
                let expected = slice.iter().filter(|(version, _)| version.0 <= cut).count();
                assert_eq!(seen_at(slice, Version(cut)), expected);
            }
        }
    }

    #[test]
    fn a_row_is_hidden_from_the_first_delta_that_names_it() {
        let deltas = [(Version(2), 5), (Version(4), 6), (Version(7), 5)];
        for (cut, five, six) in [(1, false, false), (2, true, false), (3, true, false), (4, true, true), (9, true, true)] {
            assert_eq!(masked_at(false, &deltas, Version(cut), |row| *row == 5), five);
            assert_eq!(masked_at(false, &deltas, Version(cut), |row| *row == 6), six);
            assert!(masked_at(true, &deltas, Version(cut), |_| false));
            assert!(!masked_at(false, &deltas, Version(cut), |_| false));
        }
    }

    #[test]
    fn a_merge_receives_the_held_mask_first_and_leaves_both_neighbors_alone() {
        let mut deltas = Deltas::new();
        assert!(deltas.push(Version(1), 1u8));
        assert!(deltas.push(Version(3), 2));
        assert!(deltas.push(Version(5), 4));
        deltas.record(Version(3), 8, |held, more| {
            assert_eq!((held, more), (2, 8));
            held | more
        });
        assert_eq!(deltas.all(), [(Version(1), 1), (Version(3), 10), (Version(5), 4)]);
    }

    #[test]
    fn a_recorded_delta_hides_its_rows_from_its_version_on() {
        let mut deltas = Deltas::new();
        for (at, row) in [(4, 1u8), (2, 2), (7, 4), (4, 8)] {
            deltas.record(Version(at), row, |held, more| held | more);
        }
        assert_eq!(deltas.all(), [(Version(2), 2), (Version(4), 9), (Version(7), 4)]);
        assert!(!deltas.push(Version(7), 16));
        assert!(deltas.push(Version(8), 16));

        let mut rewound = deltas.clone();
        rewound.rewind(Version(4));
        assert_eq!(rewound.all(), deltas.seen(Version(4)));

        assert!(deltas.take_through(Version(1)).is_empty());
        assert_eq!(deltas.take_through(Version(6)), [(Version(2), 2), (Version(4), 9)]);
        assert_eq!(deltas.all(), [(Version(7), 4), (Version(8), 16)]);
    }
}
