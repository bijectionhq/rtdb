//! Laws over the decisions of external scans, read replies, series reductions and packed samples.

use crate::read_admission_w40_step::stamp;
use crate::external_step::{ExternalComparison, holds};
use crate::series_step::{Reading, Source, reading_number_spec, source_number_spec};
use crate::timeseries_store_w39_step::capped;
use vstd::prelude::*;

verus! {

/// Of two inputs, each has its own number, so a reader never takes one for the other.
proof fn inputs_have_their_own_numbers(one: Source, other: Source)
    requires source_number_spec(one) == source_number_spec(other),
    ensures one == other,
{
}

proof fn methods_have_their_own_numbers(one: Reading, other: Reading)
    requires reading_number_spec(one) == reading_number_spec(other),
    ensures one == other,
{
}

/// The number of an unset enum names nothing.
proof fn zero_names_no_input_and_no_method(source: Source, reading: Reading)
    ensures source_number_spec(source) != 0, reading_number_spec(reading) != 0,
{
}

/// The two halves of a closed range, offered as two filters, keep exactly one value where they meet.
proof fn a_range_that_meets_keeps_one_value(column: int, bound: int)
    ensures
        holds(ExternalComparison::Equal, column, bound)
            == (holds(ExternalComparison::LessOrEqual, column, bound) && holds(ExternalComparison::GreaterOrEqual, column, bound)),
{
}

/// A strict comparison takes just what the opposite closed one leaves out.
proof fn less_is_what_greater_or_equal_leaves(column: int, bound: int)
    ensures holds(ExternalComparison::Less, column, bound) == !holds(ExternalComparison::GreaterOrEqual, column, bound),
{
}

/// Two continuations of one position past the first commit agree on the time only if they name the same one.
proof fn a_continuation_pins_the_time_of_its_cut(position: u64, one: i64, other: i64)
    requires position > 0, stamp(position, one) == stamp(position, other),
    ensures one == other,
{
}

/// The charge of two samples does not depend on which is packed first, also past the greatest number.
proof fn packing_ignores_the_order_of_samples(held: int, one: int, other: int)
    requires 0 <= held, 0 <= one, 0 <= other,
    ensures capped(capped(held + one) + other) == capped(capped(held + other) + one),
{
}

/// A sample never makes a block cheaper.
proof fn packing_never_shrinks_a_block(held: u64, sample: int)
    requires 0 <= sample,
    ensures held <= capped(held + sample),
{
}

}
