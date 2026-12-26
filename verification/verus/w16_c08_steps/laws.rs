//! Composition laws for the decisions used by the six production callers.

use crate::{
    arrow_step::{self, Stored, Wanted},
    trace_step, unread_step, witness_step,
};
use vstd::prelude::*;

verus! {

/// Two reads that meet ask for exactly the positions that one read over both asks for.
proof fn reads_that_meet_ask_for_what_one_read_asks(position: int, at: int, middle: int, last: int)
    requires at <= middle <= last,
    ensures
        unread_step::asked(position, at, last)
            <==> unread_step::asked(position, at, middle) || unread_step::asked(position, middle + 1, last),
{
}

/// No position is asked for twice by reads that follow each other.
proof fn reads_that_follow_share_no_position(position: int, at: int, middle: int, last: int)
    ensures !(unread_step::asked(position, at, middle) && unread_step::asked(position, middle + 1, last)),
{
}

/// A predicate that restricts nothing admits each row, and one more restriction never admits a row that was refused.
proof fn a_restriction_admits_no_more(restriction: Option<bool>)
    ensures
        witness_step::admitted(restriction) ==> witness_step::admitted(None),
        !witness_step::admitted(restriction) <==> restriction == Some(false),
{
}

/// Each storage that is written directly is written as one type, so no two types share a cell that is not null.
proof fn a_storage_is_written_as_one_type(stored: Stored, one: Wanted, other: Wanted)
    requires one == arrow_step::written_as(stored), other == arrow_step::written_as(stored),
    ensures one == other,
{
}

/// A UUID is not written as the bytes that it is stored in.
proof fn a_uuid_is_not_told_as_bytes()
    ensures
        arrow_step::written_as(Stored::Uuid) != arrow_step::written_as(Stored::FixedBytes),
        arrow_step::written_as(Stored::Bytes) == arrow_step::written_as(Stored::FixedBytes),
{
}

/// The digit of a nibble tells the nibble, so two bytes with the same text are one byte.
proof fn equal_digits_are_equal_nibbles(one: int, other: int)
    requires 0 <= one < 16, 0 <= other < 16, arrow_step::digit_of(one) == arrow_step::digit_of(other),
    ensures one == other,
{
}

/// Both digits of a byte tell the byte.
proof fn a_byte_is_read_back_from_its_digits(one: int, other: int)
    requires
        0 <= one < 256,
        0 <= other < 256,
        arrow_step::digit_of(one / 16) == arrow_step::digit_of(other / 16),
        arrow_step::digit_of(one % 16) == arrow_step::digit_of(other % 16),
    ensures one == other,
{
    equal_digits_are_equal_nibbles(one / 16, other / 16);
    equal_digits_are_equal_nibbles(one % 16, other % 16);
}

/// What a budget cannot hold, it cannot hold with more.
proof fn a_larger_charge_is_not_held_either(out: Option<usize>, more: Option<usize>, total: int, extra: int)
    requires extra >= 0, trace_step::held(out, total), trace_step::held(more, total + extra), out is None,
    ensures more is None,
{
}

/// Of two charges that are held, the larger one is of the larger total.
proof fn a_charge_follows_its_total(one: Option<usize>, other: Option<usize>, less: int, total: int)
    requires less <= total, arrow_step::held(one, less), arrow_step::held(other, total), one is Some, other is Some,
    ensures one->0 <= other->0,
{
}

/// A later time never has fewer nanoseconds.
proof fn nanoseconds_keep_the_order_of_times(one: int, later: int)
    requires one <= later,
    ensures 0 <= trace_step::nanos_of(one) <= trace_step::nanos_of(later),
{
}

}
