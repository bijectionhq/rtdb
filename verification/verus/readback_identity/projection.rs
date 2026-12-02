use crate::readback::matching_present_integer;
use vstd::prelude::*;

verus! {

pub open spec fn matching_sequence(observed: Option<int>, expected: int) -> bool {
    observed == Some(expected)
}

pub fn readback_sequence_projects(observed: Option<i64>, expected: i64) -> (matched: bool)
    ensures matched == matching_sequence(
        match observed { Some(sequence) => Some(sequence as int), None => None },
        expected as int,
    ),
{
    matching_present_integer(observed, expected)
}

}
