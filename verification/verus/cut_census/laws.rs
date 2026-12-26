// Which events the census of a cut counts (RTDB `Read.CutCensus`).
use crate::counted::{CensusEvent, census_counts, predates_generation, returned};
use vstd::prelude::*;

verus! {

pub fn a_later_commit_is_not_counted(put: bool, written: Option<u64>, generation: u64) {
    let answer = census_counts(CensusEvent { erase: false, put, after_cut: true, written }, generation);
    assert(!answer);
}

pub fn a_row_of_the_defining_commit_stands(generation: u64) {
    let earlier = predates_generation(generation, Some(generation));
    assert(!earlier);
    let unnamed = predates_generation(0, None);
    assert(!unnamed);
}

pub fn an_erase_is_always_counted(after_cut: bool, written: Option<u64>, generation: u64) {
    let answer = census_counts(CensusEvent { erase: true, put: false, after_cut, written }, generation);
    assert(answer);
}

pub fn a_later_erase_only_affects_the_rebuild(generation: u64, row_ended: bool, event_ended: bool) {
    let erase = CensusEvent { erase: true, put: false, after_cut: true, written: None };
    let rebuild = census_counts(erase, generation);
    let at_birth = returned(erase, generation, row_ended, event_ended);
    assert(rebuild && at_birth is Out);
}

}
