//! Which files a planner takes for rewrites of one file alone, and where a merge writes. Verus area `job_choice`.
//!
//! A plan takes only a few files of a kind, so a file that cannot be rewritten could stand before the others at each plan. Each
//! turn therefore begins one file later, and a plan that is not full has left out no file that is due.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) type Due<T> = spec_fn(T) -> bool;

pub(crate) open spec fn judges<T, F: Fn(&T) -> bool>(fits: F, due: Due<T>) -> bool {
    &&& forall|file: &T| #[trigger] call_requires(fits, (file,))
    &&& forall|file: &T, out: bool| #[trigger] call_ensures(fits, (file,), out) ==> out == due(*file)
}

pub(crate) open spec fn start(len: int, turn: int) -> int { if len == 0 { 0 } else { turn % len } }

/// How many files a turn that starts at `from` reads before the one at `at`.
pub(crate) open spec fn before(len: int, from: int, at: int) -> int { if at >= from { at - from } else { at + len - from } }

pub(crate) open spec fn listed(chosen: Seq<usize>, at: int) -> bool {
    exists|i: int| 0 <= i < chosen.len() && #[trigger] chosen[i] == at
}

proof fn a_place_stays(chosen: Seq<usize>, one: usize, at: int)
    ensures listed(chosen, at) ==> listed(chosen.push(one), at), listed(chosen.push(one), one as int),
{
    assert(chosen.push(one)[chosen.len() as int] == one);
    if listed(chosen, at) {
        let i = choose|i: int| 0 <= i < chosen.len() && #[trigger] chosen[i] == at;
        assert(chosen.push(one)[i] == at);
    }
}

}

/// A live file at the position where a merge writes.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct Met {
    pub(crate) epoch: u64,
    pub(crate) ordinal: u64,
    /// The merge does not take it, so it is live beside the outputs.
    pub(crate) stays: bool,
}

/// Where the outputs of a merge go: above the epoch `after`, if there is one, and from `ordinal` on.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct Place {
    pub(crate) after: Option<u64>,
    pub(crate) ordinal: u64,
}

/// The place of a merge that is planned at the version `base` and meets the files `met`. An archived file has a key that no live
/// file shows. Its epoch is at most the version that published it, so an epoch above `base` is above it too. `None` is for a
/// file that stays at the last ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(place) ==> {
            &&& place.after is None <==> met@.len() == 0
            &&& place.after matches Some(epoch) ==> base <= epoch && forall|i: int| 0 <= i < met@.len() ==> (#[trigger] met@[i]).epoch <= epoch
            &&& forall|i: int| 0 <= i < met@.len() && (#[trigger] met@[i]).stays ==> met@[i].ordinal < place.ordinal
        },
        out is None ==> exists|i: int| 0 <= i < met@.len() && (#[trigger] met@[i]).stays && met@[i].ordinal == u64::MAX,
))]
pub(crate) fn place_beside(met: &[Met], base: u64) -> Option<Place> {
    let mut place = Place { after: None, ordinal: 0 };
    let mut read: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= met@.len(),
            place.after is None <==> read == 0,
            place.after matches Some(epoch) ==> base <= epoch && forall|i: int| 0 <= i < read ==> (#[trigger] met@[i]).epoch <= epoch,
            forall|i: int| 0 <= i < read && (#[trigger] met@[i]).stays ==> met@[i].ordinal < place.ordinal,
        decreases met@.len() - read,
    ))]
    while read < met.len() {
        let one = met[read];
        let above = match place.after { Some(epoch) => epoch, None => base };
        place.after = Some(if one.epoch > above { one.epoch } else { above });
        if one.stays && one.ordinal >= place.ordinal {
            if one.ordinal == u64::MAX { return None; }
            place.ordinal = one.ordinal + 1;
        }
        read += 1;
    }
    Some(place)
}

/// Whether a rewrite may take a file alone. A roll-up takes the files of level 0, no two jobs of a plan take one file, and a
/// file from before the table's last erase is rewritten only where the job applies that erase and says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> level != 0 && !taken && (tainted ==> witnessed),
))]
pub(crate) fn may_be_rewritten(level: u32, taken: bool, tainted: bool, witnessed: bool) -> bool {
    level >= 1 && !taken && (witnessed || !tainted)
}

/// The place where a turn begins among `len` files.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == start(len as int, turn as int), len > 0 ==> out < len))]
pub(crate) fn first_of(len: usize, turn: u64) -> usize {
    if len == 0 { 0 } else { (turn % len as u64) as usize }
}

/// The places of the files that this turn takes: at most `most` of those that `fits`, in order from the first of the turn on
/// and round to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires judges(fits, due@),
    ensures
        out@.len() <= most,
        forall|i: int| 0 <= i < out@.len() ==> (#[trigger] out@[i]) < files@.len() && (due@)(files@[out@[i] as int]),
        forall|i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] != #[trigger] out@[j],
        out@.len() < most ==> forall|at: int| 0 <= at < files@.len() && (due@)(#[trigger] files@[at]) ==> listed(out@, at),
        most > 0 && files@.len() > 0 && (due@)(files@[start(files@.len() as int, turn as int)])
            ==> out@.len() > 0 && out@[0] == start(files@.len() as int, turn as int),
))]
pub(crate) fn in_turn<T, F: Fn(&T) -> bool>(
    files: &[T], turn: u64, most: usize, fits: F, #[cfg(verus_keep_ghost)] due: Ghost<Due<T>>,
) -> Vec<usize> {
    let from = first_of(files.len(), turn);
    let mut out: Vec<usize> = Vec::new();
    let mut read: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= files@.len(), files@.len() > 0 ==> from < files@.len(), judges(fits, due@), out@.len() <= most,
            from == start(files@.len() as int, turn as int),
            forall|i: int| 0 <= i < out@.len() ==> (#[trigger] out@[i]) < files@.len() && (due@)(files@[out@[i] as int])
                && before(files@.len() as int, from as int, out@[i] as int) < read,
            forall|i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] != #[trigger] out@[j],
            forall|at: int| 0 <= at < files@.len() && before(files@.len() as int, from as int, at) < read
                && (due@)(#[trigger] files@[at]) ==> listed(out@, at),
            read > 0 && (due@)(files@[from as int]) ==> out@.len() > 0 && out@[0] == from,
            read == 0 ==> out@.len() == 0,
        decreases files@.len() - read,
    ))]
    while read < files.len() && out.len() < most {
        let at = if read < files.len() - from { from + read } else { read - (files.len() - from) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(before(files@.len() as int, from as int, at as int) == read); }
        #[cfg(verus_keep_ghost)]
        let ghost held = out@;
        if fits(&files[at]) { out.push(at); }
        read += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|x: int| 0 <= x < files@.len() && before(files@.len() as int, from as int, x) < read
                && (due@)(#[trigger] files@[x]) implies listed(out@, x) by {
                if x != at { assert(before(files@.len() as int, from as int, x) != read - 1); }
                if out@.len() > held.len() { a_place_stays(held, at, x); }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_turn_begins_one_file_later_and_takes_only_what_is_due() {
        let files = [1, 2, 3, 4, 5];
        let odd = |file: &i32| file % 2 == 1;
        assert_eq!(in_turn(&files, 0, 2, odd), [0, 2]);
        assert_eq!(in_turn(&files, 1, 2, odd), [2, 4]);
        assert_eq!(in_turn(&files, 8, 9, odd), [4, 0, 2], "a plan with room takes every file that is due");
        assert!(in_turn(&files, 3, 0, odd).is_empty() && in_turn(&[], 3, 2, odd).is_empty());
    }

    #[test]
    fn a_roll_up_goes_above_every_file_it_meets_and_behind_those_that_stay() {
        let met = |epoch, ordinal, stays| Met { epoch, ordinal, stays };
        assert_eq!(place_beside(&[], 9), Some(Place { after: None, ordinal: 0 }));
        assert_eq!(place_beside(&[met(3, 4, false)], 9), Some(Place { after: Some(9), ordinal: 0 }));
        assert_eq!(place_beside(&[met(12, 4, true), met(3, 2, true)], 9), Some(Place { after: Some(12), ordinal: 5 }));
        assert_eq!(place_beside(&[met(0, u64::MAX, true)], 9), None);
        assert!(place_beside(&[met(0, u64::MAX, false)], 9).is_some());
    }

    #[test]
    fn a_file_is_rewritten_alone_only_if_no_other_job_and_no_erase_stands_against_it() {
        assert!(may_be_rewritten(1, false, false, false) && may_be_rewritten(2, false, true, true));
        assert!(!may_be_rewritten(0, false, false, true) && !may_be_rewritten(1, true, false, true) && !may_be_rewritten(1, false, true, false));
    }
}
