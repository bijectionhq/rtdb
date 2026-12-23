//! Which of a time series block's cut-stamped retraction deltas a read at a cut sees: the one rule every
//! `VersionedRetractions` operation decides by.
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

use rtdb_value::{algebra::cut, coord::Version};

#[cfg(verus_keep_ghost)]
verus! {
    /// The deltas ascend strictly by version (`VersionedRetractions`' representation invariant).
    pub open spec fn ascending<T>(deltas: Seq<(Version, T)>) -> bool {
        forall |i: int, j: int| 0 <= i < j < deltas.len() ==> (#[trigger] deltas[i]).0.0 < (#[trigger] deltas[j]).0.0
    }

    /// The versions of the deltas, in their order.
    pub open spec fn stamps<T>(deltas: Seq<(Version, T)>) -> Seq<u64> {
        Seq::new(deltas.len(), |i: int| deltas[i].0.0)
    }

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
    with Ghost(names): Ghost<spec_fn(T) -> bool>
    requires
        ascending(deltas@),
        forall|mask: &T| #[trigger] call_requires(names_row, (mask,)),
        forall|mask: &T, held: bool| #[trigger] call_ensures(names_row, (mask,), held) ==> held == names(*mask),
    ensures out == masked(base, stamps(deltas@), naming(deltas@, names), cut.0),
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
            forall|mask: &T, held: bool| #[trigger] call_ensures(names_row, (mask,), held) ==> held == names(*mask),
            forall|i: int| 0 <= i < at ==> !(#[trigger] naming(deltas@, names)[i]),
        decreases seen - at,
    ))]
    while at < seen {
        if names_row(&deltas[at].1) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(naming(deltas@, names)[at as int]);
                assert(stamps(deltas@)[at as int] <= cut.0);
            }
            return true;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i && i < stamps(deltas@).len() && naming(deltas@, names)[i]
            implies !((#[trigger] stamps(deltas@)[i]) <= cut.0) by {
            if i < seen { assert(!naming(deltas@, names)[i]); }
        }
    }
    false
}

/// Where `VersionedRetractions::record_delta` puts a delta committed at a version: the seen prefix it strips
/// against, and the delta it merges into, if one is already recorded at that version.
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
        assert(out.len() == deltas.len() + 1);
        assert forall |k: int| 0 <= k < out.len() implies #[trigger] out[k] == (if k < at { deltas[k] }
            else if k == at { delta } else { deltas[k - 1] }) by {
            if k < at {
                assert(out[k] == deltas.subrange(0, at).push(delta)[k]);
            } else if k == at {
                assert(out[k] == deltas.subrange(0, at).push(delta)[k]);
            } else {
                assert(out[k] == deltas.subrange(at, deltas.len() as int)[k - at - 1]);
            }
        }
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
        slot.merge is None ==> ascending(inserted(deltas@, slot.seen as int, (committed_at, arbitrary::<T>()))),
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
        inserted_ascends(deltas@, seen as int, (committed_at, arbitrary::<T>()));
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
/// other rule here requires.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous is None || previous->Some_0.0 < version.0),
))]
pub fn follows(previous: Option<Version>, version: Version) -> bool {
    match previous {
        Some(previous) => previous.0 < version.0,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::{masked_at, seen_at};
    use rtdb_value::coord::Version;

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
}
