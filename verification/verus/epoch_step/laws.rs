// What a reader of the epochs relies on.

use crate::advance_step::{Entry, domain_advance, in_range, leaves, moves_erasure, next_epoch, reaches};
use vstd::{array::array_as_slice, prelude::*};

verus! {

/// A row write or an erase always advances a whole domain.
pub fn a_whole_domain_misses_no_row(key: u8)
    requires key < 64,
{
    let values: [Option<u8>; 0] = [];
    let put = domain_advance(Entry::Row, false, key, array_as_slice(&values));
    let erased = domain_advance(Entry::Erases, false, key, array_as_slice(&values));
    proof {
        assert(reaches(put, key));
        assert(reaches(erased, key));
    }
    assert(put is Some && erased is Some);
}

/// A put advances the bucket of its key and of each value that it leaves, whatever the other values are.
pub fn a_put_reaches_its_key_and_its_values(key: u8, values: &[Option<u8>], at: Ghost<int>, bucket: Ghost<u8>)
    requires
        key < 64, in_range(values@),
        0 <= at@ < values@.len(), values@[at@] == Some(bucket@), bucket@ < 64,
{
    let out = domain_advance(Entry::Row, true, key, values);
    proof {
        assert(leaves(values@, bucket@));
        assert(reaches(out, key) && reaches(out, bucket@));
    }
}

/// A closed unit always advances the erasure epoch.
pub fn a_closure_is_told() {
    let told = moves_erasure(Entry::Closes, false);
    assert(told);
}

/// An epoch below its limit that a record moved is another epoch.
pub fn a_moved_epoch_differs(epoch: u64)
    requires epoch < u64::MAX,
{
    let next = next_epoch(epoch, true);
    assert(next != epoch);
}

}
