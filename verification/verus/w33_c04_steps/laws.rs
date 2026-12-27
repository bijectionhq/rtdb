//! Composition laws for the frames that a local writer signs and for the duties of a committed state.

use crate::{due_w33_step, local_receipt_step};
use vstd::prelude::*;

verus! {

/// The seal of a restore tells the reading of its cap as it was signed, and an absent one as absent.
proof fn a_sealed_cap_is_read_back(cap: Option<i64>)
    ensures
        local_receipt_step::cap_of(local_receipt_step::kind_of(true, cap is Some), local_receipt_step::stated_as(cap)) == Some(cap),
{
    match cap {
        Some(_) => {},
        None => {},
    }
}

/// No seal opens both as a commit and as a restore.
proof fn a_commit_is_never_read_as_a_restore(timed: bool, stamp: i64)
    ensures
        local_receipt_step::cap_of(local_receipt_step::kind_of(false, timed), stamp) is None,
        local_receipt_step::kind_of(true, timed) != local_receipt_step::kind_of(false, false),
{
}

/// A cap at time zero and a cap without a time give two digests of a rewind different bytes.
proof fn the_bytes_of_a_cap_name_one_cap(one: Option<i64>, other: Option<i64>)
    requires
        local_receipt_step::flag_of(one is Some) == local_receipt_step::flag_of(other is Some),
        local_receipt_step::stated_as(one) == local_receipt_step::stated_as(other),
    ensures one == other,
{
}

/// A writer signs nothing in front of its own line, whichever of its decisions is asked for.
proof fn an_inherited_position_is_never_signed(first: u64, head: u64, position: u64)
    requires position < first,
    ensures
        !local_receipt_step::signable(Some(first), head, position),
        !local_receipt_step::signable(None, head, position),
{
}

/// What a writer may sign stays its own while the log grows.
proof fn a_signable_position_stays_signable(first: Option<u64>, head: u64, later: u64, position: u64)
    requires head <= later, local_receipt_step::signable(first, head, position),
    ensures local_receipt_step::signable(first, later, position),
{
}

/// The order in which two times of one duty are found does not matter.
proof fn a_duty_ignores_the_order_of_its_times(held: Option<i64>, one: i64, other: i64)
    ensures
        due_w33_step::first_of(Some(due_w33_step::first_of(held, one)), other)
            == due_w33_step::first_of(Some(due_w33_step::first_of(held, other)), one),
{
}

/// No later finding puts a duty off.
proof fn a_duty_is_never_put_off(held: i64, due: i64)
    ensures due_w33_step::first_of(Some(held), due) <= held, due_w33_step::first_of(Some(held), due) <= due,
{
}

}
