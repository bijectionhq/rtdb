//! Which relationships of a join may be asked for, when each condition can be tested, and which relations a tuple holds.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an execution order runs each relationship once.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RunCheck {
    Sound,
    /// It names a relationship that is not there.
    Unknown,
    Repeated,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Bit `relation` of a tuple's mask is set.
pub open spec fn present(mask: u8, relation: u8) -> bool { (mask >> relation) & 1u8 == 1u8 }

/// The base always gives its rows, and relation `n` where relationship `n - 1` stands before `before` and shows its right side.
pub open spec fn emitted(shown: Seq<bool>, before: int, relation: int) -> bool {
    relation == 0 || (0 < relation <= before && relation <= shown.len() && shown[relation - 1])
}

}

/// How much a relationship widens its input: not at all, by nulls, or by more tuples. `alone`: a tuple without a partner is
/// kept. `unique`: a tuple has at most one partner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == 0 <==> !shows_right || (unique && !alone),
        out == 1 <==> shows_right && unique && alone,
        out == 2 <==> shows_right && !unique,
))]
pub(super) const fn widens(shows_right: bool, alone: bool, unique: bool) -> u8 {
    if !shows_right || (unique && !alone) {
        0
    } else if unique {
        1
    } else {
        2
    }
}

/// Whether there is at least one and at most `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= count && count <= most))]
pub(super) fn count_fits(count: usize, most: usize) -> bool {
    count >= 1 && count <= most
}

/// A caller names no barriers, or a list of them for each relationship.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> barriers == 0 || barriers == relationships))]
pub(super) fn barriers_fit(barriers: usize, relationships: usize) -> bool {
    barriers == 0 || barriers == relationships
}

/// Whether everything that must run before the relationship at `at` is declared before it.
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the index and the sum in range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < required@.len() ==> #[trigger] required@[i] < at,
))]
pub(super) fn all_earlier(required: &[usize], at: usize) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= required@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] required@[i] < at,
        decreases required@.len() - next,
    ))]
    while next < required.len() {
        if required[next] >= at {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(required@[next as int] < at)); }
            return false;
        }
        next += 1;
    }
    true
}

/// Whether a relation gives fields that a key or a condition can read once the relationships before `before` have run.
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the index and the difference in range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> emitted(shown@, before as int, relation as int)))]
pub(super) fn emits_rows(shown: &[bool], before: usize, relation: usize) -> bool {
    if relation == 0 {
        return true;
    }
    let step = relation - 1;
    step < before && step < shown.len() && shown[step]
}

/// The first of the places below `before` at which `run` names `step`.
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the index and the sum in range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= run@.len(),
    ensures
        out matches Some(place) ==> place < before && run@[place as int] == step
            && forall|i: int| 0 <= i < place ==> #[trigger] run@[i] != step,
        out is None ==> forall|i: int| 0 <= i < before ==> #[trigger] run@[i] != step,
))]
fn place_below(run: &[usize], before: usize, step: usize) -> Option<usize> {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= before, before <= run@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] run@[i] != step,
        decreases before - next,
    ))]
    while next < before {
        if run[next] == step {
            return Some(next);
        }
        next += 1;
    }
    None
}

/// Where `run` runs the relationship, or none where it does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(place) ==> place < run@.len() && run@[place as int] == step,
        out is None ==> forall|i: int| 0 <= i < run@.len() ==> #[trigger] run@[i] != step,
))]
pub(super) fn place_of(run: &[usize], step: usize) -> Option<usize> {
    place_below(run, run.len(), step)
}

/// The first fault of an execution order over so many relationships.
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the index and the sum in range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Sound ==> (forall|i: int| 0 <= i < run@.len() ==> #[trigger] run@[i] < steps)
            && (forall|i: int, j: int| 0 <= i < j < run@.len() ==> #[trigger] run@[i] != #[trigger] run@[j]),
        out is Unknown ==> exists|i: int| 0 <= i < run@.len() && #[trigger] run@[i] >= steps,
        out is Repeated ==> exists|i: int, j: int| 0 <= i < j < run@.len() && #[trigger] run@[i] == #[trigger] run@[j],
))]
pub(super) fn check_run(run: &[usize], steps: usize) -> RunCheck {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= run@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] run@[i] < steps,
            forall|i: int, j: int| 0 <= i < j < next ==> #[trigger] run@[i] != #[trigger] run@[j],
        decreases run@.len() - next,
    ))]
    while next < run.len() {
        let step = run[next];
        if step >= steps {
            #[cfg(verus_keep_ghost)]
            proof! { assert(run@[next as int] >= steps); }
            return RunCheck::Unknown;
        }
        if let Some(_earlier) = place_below(run, next, step) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(run@[_earlier as int] == run@[next as int]); }
            return RunCheck::Repeated;
        }
        next += 1;
    }
    RunCheck::Sound
}

/// The stage after the last join step that can fail, in the order in which they run. It is the first one where none can.
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the index and the difference in range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= fallible@.len(),
        out > 0 ==> fallible@[out - 1],
        forall|i: int| out <= i < fallible@.len() ==> !#[trigger] fallible@[i],
))]
pub(super) fn after_last_fallible(fallible: &[bool]) -> usize {
    let mut left = fallible.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= fallible@.len(),
            forall|i: int| left <= i < fallible@.len() ==> !#[trigger] fallible@[i],
        decreases left,
    ))]
    while left > 0 {
        if fallible[left - 1] {
            return left;
        }
        left -= 1;
    }
    0
}

/// The first stage at which a condition can read what it needed at `ready` and the relation that is composed at `place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires place < usize::MAX,
    ensures
        out >= ready,
        out > place,
        out == ready || out == place + 1,
))]
pub(super) fn ready_after(ready: usize, place: usize) -> usize {
    if ready > place { ready } else { place + 1 }
}

/// Whether the relation gave the tuple a row. A mask has a bit for the first eight relations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> relation < 8 && present(mask, relation as u8)))]
pub(super) fn holds_relation(mask: u8, relation: usize) -> bool {
    relation < 8 && (mask >> (relation as u8)) & 1 == 1
}

/// The mask of a tuple that `relation` extends. `matched`: it gave a row. No other relation comes or goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|other: u8| other < 8 ==>
        (#[trigger] present(out, other) <==> present(mask, other) || (matched && other == relation)),
))]
pub(super) fn with_relation(mask: u8, relation: usize, matched: bool) -> u8 {
    if !matched || relation >= 8 {
        return mask;
    }
    let bit = relation as u8;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: u8| other < 8 implies
            (#[trigger] present(mask | (1u8 << bit), other) <==> present(mask, other) || other == bit) by {
            assert(((mask | (1u8 << bit)) >> other) & 1u8 == 1u8 <==> (mask >> other) & 1u8 == 1u8 || other == bit)
                by (bit_vector) requires other < 8u8, bit < 8u8;
        }
    }
    mask | (1u8 << bit)
}

/// Whether a tuple has no key because the relation that must be there gave it no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        required is None ==> !out,
        required matches Some(relation) ==> (out <==> !(relation < 8 && present(mask, relation as u8))),
))]
pub(super) fn lacks_required(required: Option<usize>, mask: u8) -> bool {
    match required {
        Some(relation) => !holds_relation(mask, relation),
        None => false,
    }
}

/// The bytes that a window still holds once so many are given back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        dropped <= held ==> out == held - dropped,
        dropped > held ==> out == 0,
))]
pub(super) fn held_after(held: u64, dropped: u64) -> u64 {
    if dropped <= held { held - dropped } else { 0 }
}
