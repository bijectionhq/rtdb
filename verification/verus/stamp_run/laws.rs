//! What stands before a stamp leaves anything at the position that it takes.

use crate::{contract::Law, stamp_run::*};
use vstd::prelude::*;

verus! {

/// Every act after the first stands behind the receipt under the order's key.
proof fn a_stamp_leaves_nothing_before_its_receipt<E>(run: StampRun, ask: Ask)
    requires
        <StampRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::awaits(&run, ask),
        !(ask is Receipt),
    ensures
        receipted(),
{
}

}
