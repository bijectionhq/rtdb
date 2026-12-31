use crate::pin_step::{HoldingProblem, count, holding, read_holding, size, write_holding};
use vstd::prelude::*;

verus! {

/// M59. Count saturation never changes the signed time and expiry of the oldest holder.
fn held_times_round_trip(length: usize, pins: usize, time: i64, expiry: i64)
    -> (out: Result<(usize, i64, i64), HoldingProblem>)
    ensures
        out == if length == 0 || pins == 0 {
            Err(HoldingProblem::EmptyHolding)
        } else {
            Ok((if pins <= u32::MAX { pins } else { u32::MAX as usize }, time, expiry))
        },
{
    read_holding(length, write_holding(pins, time, expiry))
}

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
