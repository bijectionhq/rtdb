// What an erasure relies on when it looks for the units of a delete.

use crate::unit_set::{admits, encode, encoded, listed, one_encoding, read, units_read_back};
use vstd::prelude::*;

verus! {

/// What the writer takes, the reader admits, and it reads the same units.
fn written_units_are_admitted(units: &[&[u8]])
    requires units@.len() > 0,
{
    if let Some(bytes) = encode(units) {
        proof {
            units_read_back(listed(units@));
            assert(read(bytes@) == Some(listed(units@)));
        }
        let taken = admits(bytes.as_slice());
        assert(taken);
    }
}

/// Two stored forms that are admitted and hold the same units are the same bytes, so a fingerprint of either is one.
proof fn admitted_units_have_one_form(left: Seq<u8>, right: Seq<u8>)
    requires read(left) is Some, read(left) == read(right),
    ensures left == right,
{
    one_encoding(left);
    one_encoding(right);
    assert(encoded(read(left)->0) == left);
}

}
