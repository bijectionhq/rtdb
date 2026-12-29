//! Composition laws for the decisions of the binary float array.

use crate::float_array_step::{self, Header, bounds_hold, header, is_null};
use vstd::prelude::*;

verus! {

/// Bounds that hold leave the bound after each element on the wire too, so no prefix of the array overflows.
proof fn every_shorter_array_keeps_its_bounds(count: int, shorter: int, lower: int)
    requires
        0 <= shorter <= count,
        i32::MIN <= lower,
        float_array_step::ends_on_wire(count, lower),
    ensures float_array_step::ends_on_wire(shorter, lower),
{
}

/// A header that is read names one of two forms, and never both.
proof fn a_read_header_has_one_form(header: Header)
    requires float_array_step::is_read(header),
    ensures header is Empty <==> !(header is OneDimension),
{
}

/// The header that this codec writes for an empty array is read as empty.
fn the_standard_empty_header_is_read() {
    let read = header(0, 0, true);
    assert(read is Empty);
}

/// The one length that says null is none that a present element can have.
fn no_present_element_reads_as_null(length: i32)
    requires length >= 0,
{
    let null = is_null(length);
    assert(!null);
}

/// An array of no elements holds its bounds wherever it starts.
fn an_empty_dimension_starts_anywhere(lower: i32) {
    let holds = bounds_hold(0, lower);
    assert(holds);
}

}
