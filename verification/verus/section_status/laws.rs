use crate::production::{SectionStatus, section_status};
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

}
