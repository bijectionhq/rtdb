//! Which index sections the summary of a cold manifest records, and what a reader takes from that.
//!
//! A read of a section counts the runs of a manifest without opening it. A manifest that answers for a key although one of its
//! runs lacks the section hides that run's rows from the read. The Verus area `section_status` mounts this file and holds it
//! to the rule by which a reader judges one run.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a run answers for the sections of a generation: it has the section, or each of its rows is older. `last_written` is
/// the newest position of its rows, where that is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (advertised || match last_written { Some(last) => last < generation, None => false }),
))]
pub(super) fn run_answers(advertised: bool, last_written: Option<u64>, generation: u64) -> bool {
    advertised || match last_written { Some(last) => last < generation, None => false }
}

#[cfg(verus_keep_ghost)]
verus! {

/// [`run_answers`] of what was told of a run.
pub(crate) open spec fn answers(said: (bool, Option<u64>), generation: u64) -> bool {
    said.0 || (said.1 is Some && said.1->0 < generation)
}

/// `told` said something of `run`, and by that the run answers as `answer` says.
pub(crate) open spec fn told_of<R, T: Fn(&R) -> (bool, Option<u64>)>(told: T, run: R, generation: u64, answer: bool) -> bool {
    exists|said: (bool, Option<u64>)| #[trigger] call_ensures(told, (&run,), said) && answers(said, generation) == answer
}

}

/// Whether every run of a manifest answers for a generation. `told` says of a run whether it has the section, and the newest
/// position of its rows where that is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|run: &R| #[trigger] call_requires(told, (run,)),
    ensures
        out ==> forall|i: int| 0 <= i < runs@.len() ==> told_of(told, #[trigger] runs@[i], generation, true),
        !out ==> exists|i: int| 0 <= i < runs@.len() && told_of(told, #[trigger] runs@[i], generation, false),
))]
pub(super) fn every_run_answers<R, T: Fn(&R) -> (bool, Option<u64>)>(runs: &[R], generation: u64, told: T) -> bool {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= runs@.len(),
            forall|run: &R| #[trigger] call_requires(told, (run,)),
            forall|i: int| 0 <= i < next ==> told_of(told, #[trigger] runs@[i], generation, true),
        decreases runs@.len() - next,
    ))]
    while next < runs.len() {
        let said = told(&runs[next]);
        let holds = run_answers(said.0, said.1, generation);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(told, (&runs@[next as int],), said));
            assert(told_of(told, runs@[next as int], generation, holds));
        }
        if !holds { return false; }
        next += 1;
    }
    true
}

/// Whether a manifest whose newest run ends at `through` can hold a row of a generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (generation <= through)))]
pub(super) fn reaches(through: u64, generation: u64) -> bool { generation <= through }

/// Whether a manifest answers for a key of a generation, given whether its summary records the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through < generation || recorded)))]
pub(super) fn manifest_answers(through: u64, generation: u64, recorded: bool) -> bool {
    !reaches(through, generation) || recorded
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_section_or_a_known_older_end_answers() {
        assert!(run_answers(true, None, 7) && run_answers(true, Some(9), 7) && run_answers(false, Some(6), 7));
        assert!(!run_answers(false, None, 7) && !run_answers(false, Some(7), 7));
        let runs = |ends: &[(bool, Option<u64>)]| every_run_answers(ends, 7, |run| *run);
        assert!(runs(&[]) && runs(&[(true, None), (false, Some(6))]) && !runs(&[(true, None), (false, Some(7)), (true, None)]));
        assert!(manifest_answers(6, 7, false) && manifest_answers(7, 7, true) && !manifest_answers(7, 7, false));
    }
}
