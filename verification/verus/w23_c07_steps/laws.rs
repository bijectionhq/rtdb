//! What an IID filter may take for granted of the halves that it marks.

use vstd::prelude::*;

verus! {

/// Two IIDs with the same halves are one IID, so a filter mixes no two of them up before it hashes.
proof fn halves_tell_every_number_apart(one: (u64, u64), other: (u64, u64))
    requires whole_of(one) == whole_of(other),
    ensures one == other,
{
    assert(one.1 == other.1);
    assert(one.0 == other.0);
}

/// Any two halves are those of some IID.
proof fn any_two_halves_are_of_a_number(halves: (u64, u64))
    ensures 0 <= whole_of(halves) <= u128::MAX,
{
}

}
