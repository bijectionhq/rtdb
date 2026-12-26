//! Composition laws for the decisions used by the six production callers.

use crate::{
    held_answers_step as held, ingress_call_step as call, maintenance_step as maintenance, move_fence_step as fence,
    vector_index_spec_step as vector, wide_step as wide,
};
use vstd::prelude::*;

verus! {

/// Two numbers of 128 bits with the same four digits are one number, digit by digit.
proof fn digits_name_one_number(a: u32, b: u32, c: u32, d: u32, e: u32, f: u32, g: u32, h: u32)
    requires wide::written(a, b, c, d) == wide::written(e, f, g, h),
    ensures a == e, b == f, c == g, d == h,
{
    assert(b + 0x1_0000_0000 * (c + 0x1_0000_0000 * d) == f + 0x1_0000_0000 * (g + 0x1_0000_0000 * h));
    assert(c + 0x1_0000_0000 * d == g + 0x1_0000_0000 * h);
}

/// A number that one limb holds leaves the two upper digits at zero.
proof fn a_limb_fills_two_digits(first: u32, second: u32, third: u32, fourth: u32)
    requires wide::written(first, second, third, fourth) <= u64::MAX,
    ensures third == 0, fourth == 0,
{
}

/// The scale of a vector does not depend on the order in which its components are read.
proof fn a_scale_ignores_the_order(held: u64, one: u64, other: u64)
    ensures vector::greater(vector::greater(held, one), other) == vector::greater(vector::greater(held, other), one),
{
}

/// One more finite component keeps a finite maximum taken from the operands.
/// A nonzero component of either sign suffices to admit division from then on.
fn finite_scale_keeps_a_component_witness(held: u64, bits: u64)
    requires held < 0x7ff0_0000_0000_0000, vector::unsigned(bits) < 0x7ff0_0000_0000_0000,
{
    let next = vector::raised(held, bits);
    let divides = vector::has_direction(next);
    assert(next == held || next == vector::unsigned(bits));
    assert(next < 0x7ff0_0000_0000_0000);
    assert(divides <==> (held != 0 || (bits != 0 && bits != 0x8000_0000_0000_0000)));
}

/// From zero, a scale stays zero exactly as long as every component is a zero of either sign.
proof fn only_zeros_have_no_scale(held: u64, bits: u64)
    ensures vector::greater(held, bits) == 0 <==> held == 0 && (bits == 0 || bits == 0x8000_0000_0000_0000),
{
}

/// The name of the method that a report writes is one that a declaration may write.
proof fn the_written_method_is_read()
    ensures vector::spells_ivf(seq![105u8, 118u8, 102u8]), vector::spells_ivf(seq![73u8, 86u8, 70u8]),
{
}

/// A control stands under one id in one database, so a head that selects another id refuses it.
proof fn a_control_stands_under_one_id(stored: u128, one: u128, other: u128, database: u128, first: u128, second: u128)
    requires fence::names(stored, one, database, first, false), fence::names(stored, other, database, second, false),
    ensures one == other, first == second,
{
}

/// A head has one end, so a control is not cut at two times.
proof fn a_control_is_cut_at_one_time(position: u64, recorded: u64, time: Option<i64>, one: Option<i64>, other: Option<i64>)
    requires fence::cut_at(position, recorded, time, one, true), fence::cut_at(position, recorded, time, other, true),
    ensures one == other,
{
}

/// A listed name has one cut, so no two passes read different cuts from it.
proof fn a_name_has_one_cut(name: Seq<u8>, one: int, other: int)
    requires held::first_slash(name, one), held::first_slash(name, other),
    ensures one == other,
{
    if one < other {
        assert(name[one] != 47);
    } else if other < one {
        assert(name[other] != 47);
    }
}

/// What a feed claims after its first request for a pin does not depend on the requests that follow.
proof fn a_claimed_pin_stays_claimed<P>(before: bool, after: bool, held: P, free: P)
    requires before ==> after, call::claim(before, held, free) != free,
    ensures call::claim(after, held, free) == held,
{
}

/// M59. Serializing the database id as its bytes and reading it keeps every bit, including leading zeroes.
fn transfer_database_round_trip(id: [u8; 16]) -> (out: Option<[u8; 16]>)
    ensures out == Some(id),
{
    let read = maintenance::database_bytes(id.as_slice());
    if let Some(decoded) = read {
        assert(decoded =~= id);
    }
    read
}

/// M59. A database named by either admin service reaches a transfer unchanged.
fn named_database_round_trip(id: [u8; 16]) {
    let named = maintenance::named_database(id.as_slice());
    if let Some(decoded) = named {
        assert(decoded =~= id);
        let transferred = transfer_database_round_trip(decoded);
        assert(transferred == Some(id));
    } else {
        assert(forall|i: int| 0 <= i < 16 ==> #[trigger] id@[i] == 0);
    }
}

/// Neither parking nor moving can report a flush.
fn transfer_preserves_its_successor(successor: Option<u64>) {
    let target = maintenance::transfer(successor);
    let flushed = maintenance::reports_flush(None);
    assert(!flushed);
    match target {
        maintenance::Transfer::To(node) => { assert(successor == Some(node)); },
        maintenance::Transfer::Parked => { assert(successor is None); },
    }
}

/// An order without a flush reports none, whatever the caller compares it with.
proof fn only_a_flush_reports_one(flushed: bool)
    ensures !maintenance::flushes(None), maintenance::flushes(Some(flushed)) == flushed,
{
}

}
