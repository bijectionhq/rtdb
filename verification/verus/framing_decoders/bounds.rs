use crate::wire::field_end;
use vstd::prelude::*;

verus! {

pub open spec fn bounded_field_end(available: nat, body: nat, length: nat) -> Option<nat> {
    if body + length <= available { Some(body + length) } else { None }
}

pub fn framing_bounds_project(available: usize, body: usize, length: u64) -> (end: Option<usize>)
    ensures match end {
        Some(position) =>
            bounded_field_end(available as nat, body as nat, length as nat) == Some(position as nat),
        None => bounded_field_end(available as nat, body as nat, length as nat) == None,
    },
{
    field_end(available, body, length)
}

}
