// Which events the census of a cut counts (RTDB `Read.CutCensus`).
use crate::counted::{CensusEvent, census_counts};
use vstd::prelude::*;

verus! {

pub fn a_later_commit_is_not_counted(put: bool, written: Option<u64>, generation: u64) {
    let answer = census_counts(CensusEvent { erase: false, put, after_cut: true, written }, generation);
    assert(!answer);
}

pub fn an_erase_is_always_counted(after_cut: bool, written: Option<u64>, generation: u64) {
    let answer = census_counts(CensusEvent { erase: true, put: false, after_cut, written }, generation);
    assert(answer);
}

}
