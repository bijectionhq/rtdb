// What the decoder does with the counts that pass.

use crate::counts::{next_room, node, part, rows};
use vstd::prelude::*;

verus! {

/// A reader that asks for room step by step ends with exactly the stated bytes, and at each step holds at most 64 KiB more
/// than twice what has arrived.
fn a_stated_length_is_reached_as_it_arrives(stated: usize) -> (held: usize)
    ensures held == stated,
{
    let mut held: usize = 0;
    while held < stated
        invariant held <= stated,
        decreases stated - held,
    {
        let room = next_room(held, stated);
        assert(held + room <= 2 * held + 65_536);
        held = held + room;
    }
    held
}

/// An accepted column has a length, and its nulls are among its rows.
fn a_column_that_is_accepted_has_its_sizes(length: i64, nulls: i64) {
    if node(length, nulls) {
        let sizes = (rows(length), rows(nulls));
        assert(sizes.0 is Some && sizes.1 is Some && sizes.1.unwrap() <= sizes.0.unwrap());
    }
}

/// A part of a message ends at the same byte whether its bytes arrive together or cut in two.
fn a_part_ends_alike_however_it_is_cut(held: usize, first: usize, second: usize, whole: usize)
    requires held <= whole, first + second <= usize::MAX,
{
    let one = part(held, first, whole);
    let two = part(held + one, second, whole);
    let together = part(held, first + second, whole);
    assert(one + two == together);
}

}
