//! Each file that is due is reached, and a rewrite takes neither the erase nor the key of another file.

use super::job_step::{Met, in_turn, judged, may_be_rewritten, place_beside};
use vstd::prelude::*;

verus! {

/// JOB-CHOICE-1: at the turn that has the number of a due file, a plan takes that file first, however many others are due and
/// however few it takes.
fn every_due_file_is_first_at_its_turn(files: &[u32], at: usize, most: usize) -> (out: Vec<usize>)
    requires at < files@.len(), most > 0, files@[at as int] > 0,
    ensures out@.len() > 0, out@[0] == at,
{
    let due = |file: &u32| -> (yes: bool)
        ensures yes == (*file > 0),
    { *file > 0 };
    proof {
        vstd::arithmetic::div_mod::lemma_small_mod(at as nat, files@.len());
        assert(!judged(due, files@[at as int], false));
    }
    in_turn(files, at as u64, most, due)
}

/// JOB-CHOICE-2: the job of a file that may be taken names the erase whenever the file is older than it.
fn a_job_on_an_older_file_names_the_erase(level: u32, taken: bool, tainted: bool, witness: Option<u64>) -> (out: Option<Option<u64>>)
    ensures out matches Some(named) ==> !taken && (tainted ==> named is Some),
{
    if may_be_rewritten(level, taken, tainted, witness.is_some()) { Some(if tainted { witness } else { None }) } else { None }
}

/// JOB-CHOICE-3: no output of a merge has the ordinal of a live file that the merge leaves, and its epoch, the one after
/// `after`, is that of no file it met and of none that was published by its base.
fn the_outputs_of_a_merge_have_keys_of_their_own(met: &[Met], base: u64, Ghost(nth): Ghost<nat>, Ghost(archived): Ghost<nat>) -> (out: Option<(u64, u64)>)
    requires met@.len() > 0, archived <= base,
    ensures
        out matches Some((after, ordinal)) ==> {
            &&& archived < after + 1
            &&& forall|i: int| 0 <= i < met@.len() ==> (#[trigger] met@[i]).epoch < after + 1
            &&& forall|i: int| 0 <= i < met@.len() && (#[trigger] met@[i]).stays ==> met@[i].ordinal != ordinal + nth
        },
{
    match place_beside(met, base) {
        Some(place) => match place.after {
            Some(after) => Some((after, place.ordinal)),
            None => None,
        },
        None => None,
    }
}

}
