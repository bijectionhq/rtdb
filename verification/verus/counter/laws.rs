use crate::counter::{next_u32, next_u64};
use vstd::prelude::*;

verus! {

/// Two numbers taken from one counter differ, and the later one is higher.
fn no_number_is_given_twice<E, F: FnOnce() -> E, G: FnOnce() -> E>(first: u32, refuse: F, again: G) -> (out: Result<(u32, u32), E>)
    requires call_requires(refuse, ()), call_requires(again, ()),
    ensures out matches Ok((one, other)) ==> first < one < other,
{
    match next_u32(first, refuse) {
        Err(refusal) => Err(refusal),
        Ok(one) => match next_u32(one, again) {
            Err(refusal) => Err(refusal),
            Ok(other) => Ok((one, other)),
        },
    }
}

/// A version is refused only at the end of its line.
fn a_line_with_room_goes_on<E, F: FnOnce() -> E>(version: u64, end: u64, refuse: F) -> (out: Result<u64, E>)
    requires version < end, call_requires(refuse, ()),
    ensures out matches Ok(next) && version < next <= end,
{
    next_u64(version, refuse)
}

}
