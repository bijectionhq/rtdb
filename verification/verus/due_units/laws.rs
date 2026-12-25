//! A file is told free of closed units only when every one of them was ruled out.

use super::held_step::{Due, answered, earliest_due};
use vstd::prelude::*;

verus! {

/// DUE-UNITS-1: a file about which nothing is known is owed, by the earliest deadline of all.
fn a_file_without_evidence_is_owed_by_the_first_deadline(due: &[Due]) -> (out: Option<i64>)
    requires due@.len() > 0,
    ensures out matches Some(by) && forall|i: int| 0 <= i < due@.len() ==> by <= (#[trigger] due@[i]).erase_by,
{
    let unknown = |_unit: &[u8; 32]| -> (may: bool)
        ensures may,
    { true };
    proof {
        assert forall|i: int| 0 <= i < due@.len() implies !answered(unknown, (#[trigger] due@[i]).unit, false) by {}
        assert(!answered(unknown, due@[0].unit, false));
    }
    earliest_due(due, unknown)
}

/// DUE-UNITS-2: whatever is known of the other units, one that the file may hold keeps it owed, no later than that unit asks.
fn one_unit_keeps_a_file_owed(due: &[Due], at: usize, first: u8) -> (out: Option<i64>)
    requires at < due@.len(), due@[at as int].unit@[0] == first,
    ensures out matches Some(by) && by <= due@[at as int].erase_by,
{
    let begins = |unit: &[u8; 32]| -> (may: bool)
        ensures may == (unit@[0] == first),
    { unit[0] == first };
    proof { assert(!answered(begins, due@[at as int].unit, false)); }
    earliest_due(due, begins)
}

}
