use crate::byte_bound::{addressable, ByteBound};
use vstd::prelude::*;

verus! {

/// The funding of a page copy: a reservation is made exactly when the whole sum can be addressed, and it is that sum.
fn a_reservation_is_the_whole_sum(rows: usize, width: usize, extra: usize) -> (out: Option<usize>)
    requires width > 0,
    ensures out == addressable(rows as nat * width as nat + extra as nat),
{
    let rows_bytes = ByteBound::of(rows).times(width);
    assert(rows_bytes.stands_for(rows as nat * width as nat));
    rows_bytes.plus(extra).get()
}

}
