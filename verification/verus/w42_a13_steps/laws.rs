//! A refusal names the right evidence.

use crate::coord::Version;
use crate::publish::Verdict;
use crate::publish_w42_step::{FileFault, HistoryFault, Report, evidence, recorded};
use vstd::prelude::*;

verus! {

proof fn erase_refusals_share_the_table_cut(name: u64, witness: Option<Version>, erase: Option<Version>, floor: Version)
    ensures
        evidence(Verdict::Tainted(name), witness, erase, floor)
            == Report::File(FileFault::Tainted(name, recorded(erase))),
        evidence(Verdict::<u64>::ErasedSincePlan, witness, erase, floor)
            == Report::History(HistoryFault::ErasedSincePlan(recorded(erase))),
{
}

proof fn a_false_witness_never_substitutes_the_erase(witness: Version, erase: Version, floor: Version)
    requires witness != erase,
    ensures evidence(Verdict::<u64>::FalseWitness, Some(witness), Some(erase), floor)
        != Report::History(HistoryFault::FalseWitness(erase)),
{
}

}
