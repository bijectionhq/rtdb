// What an `Int64` column of a series block relies on.

use crate::{int_step::{follow, followed, step}, varint};
use vstd::prelude::*;

verus! {

/// Two values one after the other are read back as they were written.
fn a_column_reads_back(before: i64, first: i64, second: i64) {
    let (a, b) = (step(before, first), step(first, second));
    let read = follow(before, a);
    assert(read == Some(first));
    let next = follow(first, b);
    assert(next == Some(second));
}

/// Two stored distances from one value never read as the same value, so a column has one form.
proof fn a_value_has_one_distance(before: i64, a: u128, b: u128)
    requires followed(before, a) == followed(before, b), followed(before, a) is Some,
    ensures a == b,
{
    let (x, y) = (varint::decoded_signed_u128(a), varint::decoded_signed_u128(b));
    assert(x == y);
    assert(a % 2 == b % 2);
    assert(a / 2 == b / 2);
}

}
