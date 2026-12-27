//! Composition laws for the checkpoints and the registry of derivations, and for restored deadline slots.

use vstd::prelude::*;

verus! {




            == derivation_step::Retire::Standing(evidence),
{
}

    ensures derivation_step::retired::<E>(derivation_step::Held::Active { same: true, position }, later) is Write,
{
}


{
}

/// The marker that one restore leaves on a slot outlives the next restore.
proof fn a_second_restore_keeps_the_marker(own: Option<u64>, first: u64, second: u64)
    ensures
        row_deadline_w33_step::marked(Some(row_deadline_w33_step::marked(own, first)), second)
            == row_deadline_w33_step::marked(own, first),
{
}

}
