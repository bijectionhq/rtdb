use crate::production::{SectionStatus, marked, section_status, section_status_spec, segment_covers};
use crate::recorded_sections::{every_run_answers, manifest_answers, told_of};
use vstd::prelude::*;

verus! {

// LAW S4: a run with no known last position never predates a generation; it is missing until it advertises.
pub fn an_unknown_bound_is_missing(generation: u64) {
    let out = section_status(false, None, generation);
    assert(out is Missing);
}

// LAW S1: an advertised section answers whatever the run's bound.
pub fn an_advertised_run_carries_the_section(last_written: Option<u64>, generation: u64) {
    let out = section_status(true, last_written, generation);
    assert(out is Advertised);
}

// A run written at or after the generation without the section is missing.
pub fn a_run_reaching_the_generation_is_missing(last: u64, generation: u64)
    requires generation <= last,
{
    let out = section_status(false, Some(last), generation);
    assert(out is Missing);
}

// LAW S2: once a write of the generation did not derive the section, no later write makes it complete.
pub fn a_gap_stays_a_gap(last: Option<u64>, complete: bool, missed: u64, next: u64, indexed: bool, generation: u64)
    requires generation <= missed, generation <= next,
{
    let gap = marked(last, complete, false, missed, generation);
    assert(!gap);
    let after = marked(Some(missed), gap, indexed, next, generation);
    assert(!after);
}

// LAW S2: a segment without a row of the generation gets a complete section from the first write that derives it.
pub fn the_first_indexed_write_of_a_generation_is_complete(last: u64, position: u64, generation: u64)
    requires last < generation,
{
    let first = marked(Some(last), false, true, position, generation);
    assert(first);
}

// LAW S2: where the later of two segments has a row of the generation and no complete section, their merge answers for none.
pub fn a_merged_segment_has_no_gap(older: Option<u64>, held: bool, last: u64, generation: u64)
    requires generation <= last,
{
    let first = segment_covers(older, held, generation);
    let second = segment_covers(Some(last), false, generation);
    let merged = first && second;
    assert(!merged);
}

// LAW S2: a section is recorded without the mark only where the segment has a row of the generation. So a gap that
// `apply_group` carries from write to write stays one, as `a_gap_stays_a_gap` says.
pub fn a_recorded_gap_has_a_row_of_the_generation(
    last: Option<u64>, complete: bool, indexed: bool, position: u64, generation: u64,
)
    requires
        complete || indexed || (last matches Some(at) && generation <= at),
        last matches Some(at) ==> at <= position,
{
    let mark = marked(last, complete, indexed, position, generation);
    if !mark { assert(generation <= position); }
}

/// One run of a cold manifest: whether it has the section, the newest position of its rows if known, and where it ends.
pub struct Run {
    pub advertised: bool,
    pub last_written: Option<u64>,
    pub through: u64,
}

// LAW S5: where a manifest answers for a key, a reader finds no run of it missing the section, but for runs that end before the
// generation. The summary records a key where every run answers for it.
pub fn a_manifest_that_answers_has_no_missing_run(runs: &[Run], through: u64, generation: u64) -> (out: bool)
    requires forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i]).through <= through,
    ensures
        out ==> forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i]).through < generation
            || !(section_status_spec(runs@[i].advertised, runs@[i].last_written, generation) is Missing),
{
    let told = |run: &Run| -> (said: (bool, Option<u64>))
        ensures said == (run.advertised, run.last_written),
    { (run.advertised, run.last_written) };
    let ghost rule = told;
    let recorded = every_run_answers(runs, generation, told);
    proof {
        assert forall|i: int| 0 <= i < runs@.len() && recorded
            implies !(section_status_spec((#[trigger] runs@[i]).advertised, runs@[i].last_written, generation) is Missing) by {
            assert(told_of(rule, runs@[i], generation, true));
        }
    }
    manifest_answers(through, generation, recorded)
}

}
