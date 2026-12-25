//! Which records of a held segment a new writer asks the archive for.

use crate::prefix_run::covered_through;
use vstd::prelude::*;

verus! {

fn every_covered_record_is_asked_for(base: u64, end: u64, opened: u64, at: Ghost<u64>) -> (out: Option<u64>)
    requires
        base <= at@ <= end,
        at@ <= opened,
    ensures
        out matches Some(last) && at@ <= last,
{
    covered_through(base, end, opened)
}

}
