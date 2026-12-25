//! Nobody is told to give up an index for a failure that passes.

use super::section_step::{Step, Verdict, owes_cold, verdict};
use rtdb_value::error::AnomalyCategory;
use vstd::prelude::*;

verus! {

/// SECTION-FAILURE-1: a check that was not made, by the one judge of that, a read that failed, a failure without a row and
/// a build that lacks support are all without a final word.
fn a_passing_failure_is_never_final(stopped: bool, step: Step, category: AnomalyCategory) -> (out: Verdict)
    ensures out is Final ==> step is Row && !stopped && !(category is Unsupported) && !(category is Busy) && !(category is Unavailable)
        && !(category is Interrupted) && !(category is Fault),
{
    let passes = category.leaves_unjudged();
    let out = verdict(stopped, step, category);
    assert(!(out is Final && passes));
    out
}

/// SECTION-FAILURE-3: a failure that the next pass meets again, since the file, the rights or the build have to change first, leaves
/// its reason behind.
fn a_failure_that_lasts_is_told(step: Step, category: AnomalyCategory) -> (out: Verdict)
    requires category is Incorrect || category is Unsupported || category is Forbidden || category is Fault,
    ensures !(out is Again),
{
    verdict(false, step, category)
}

/// SECTION-FAILURE-2: once the erases of the table have been through a manifest without the section, it is asked for it.
fn a_manifest_waits_only_for_its_erases(settled: u64, last_erase: u64) -> (out: (bool, bool))
    ensures out.0 == (last_erase <= settled), out.1,
{
    (owes_cold(false, settled, last_erase), owes_cold(false, last_erase, last_erase))
}

}
