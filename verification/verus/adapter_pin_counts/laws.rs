use crate::pin_step::{count, holding, size};
use vstd::prelude::*;

verus! {

fn wire_round_trip(n: u32) -> (out: u32)
    ensures out == n,
{
    count(size(n))
}

fn register_round_trip(n: usize) -> (out: usize)
    ensures
        n <= u32::MAX ==> out == n,
        n > u32::MAX ==> out == u32::MAX,
{
    size(count(n))
}

fn holding_round_trip(length: usize, pins: usize) -> (out: bool)
    ensures out <==> (length > 0 && pins > 0),
{
    holding(length, register_round_trip(pins))
}

}
