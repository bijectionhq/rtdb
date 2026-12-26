// What the reader of a domain relies on.

use crate::advance_step::DomainAdvance;
use crate::declared::{DomainBucket, DomainShape, PartitionValue, row_string, value_string};
use crate::domain_epoch::{DomainEpoch, epoch_at};
use crate::epoch_step::{BucketOutOfRange, aligned, read_bucket, write_bucket};
use crate::expected::{EpochExpectation, ObservedEpochs, entry_moved};
use vstd::{prelude::*, utf8::encode_utf8};

verus! {

/// M59: an accepted coordinate already has its canonical wire form.
fn canonical_bucket(wire: Option<u32>) -> (out: Result<Option<u32>, BucketOutOfRange>)
    ensures
        out is Err <==> (wire is Some && wire->0 >= 64),
        out is Ok ==> out == Ok(wire),
{
    match read_bucket(wire) {
        Ok(bucket) => Ok(write_bucket(bucket)),
        Err(problem) => Err(problem),
    }
}

/// M59: opening a written coordinate aligns with its own named domain and bucket.
fn written_coordinate(name: &crate::declared::DomainName, bucket: Option<DomainBucket>) -> (out: bool)
    ensures out,
{
    let wire = write_bucket(bucket);
    match read_bucket(wire) {
        Ok(read) => aligned(name, bucket, name, read),
        Err(_) => false,
    }
}

// LAW: a row and a value never hash the same string, so one of them stands for the other only by a collision.
pub proof fn a_row_shares_no_string_with_a_value(key: Seq<u8>, column: Seq<u8>, value: PartitionValue)
    ensures row_string(key) != value_string(column, value),
{
    assert(row_string(key)[0] == 0u8);
    assert(value_string(column, value)[0] == 1u8);
}

// LAW: a write of a row moves the epoch that a reader of that row depends on, unless it is at its limit.
pub fn a_written_row_moves_its_bucket(key: &[u8]) -> (out: (Option<u64>, Option<u64>))
    ensures out.0 == Some(0u64), out.1 == Some(1u64),
{
    let mut epoch = DomainEpoch::zero(DomainShape::Partitioned);
    let bucket = DomainBucket::of_row(key);
    let number = bucket.number();
    let before = epoch.bucket(bucket);
    proof { assert(epoch_at(epoch, number) == 0); }
    epoch.advance(DomainAdvance::bucket(bucket));
    proof { assert(epoch_at(epoch, number) == 1); }
    (before, epoch.bucket(bucket))
}

// LAW: an advance of a domain in the wrong shape moves every epoch of it.
pub fn a_mismatched_advance_moves_all(epoch: &mut DomainEpoch, at: Ghost<u8>)
    requires at@ < 64, epoch_at(*old(epoch), at@) < u64::MAX,
    ensures epoch_at(*final(epoch), at@) == epoch_at(*old(epoch), at@) + 1,
{
    epoch.advance(DomainAdvance::Whole);
    proof { assert(epoch_at(*epoch, at@) == epoch_at(*old(epoch), at@) + 1); }
}

// LAW: a refused expectation names each domain entry that moved.
pub fn a_moved_entry_is_named(expected: &EpochExpectation, observed: &ObservedEpochs, at: Ghost<int>)
    requires
        expected.entries().len() <= 256, 0 <= at@ < expected.entries().len(),
        expected.entries().len() == observed.domains@.len(),
        entry_moved(expected.entries(), observed.domains@, at@),
{
    let change = expected.changes(observed);
    if let Some(change) = change {
        assert(change.domains@.contains(at@ as u32));
        assert(change.domains@.len() > 0);
        let empty = change.is_empty();
        assert(!empty);
    }
}

}
