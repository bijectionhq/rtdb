// What the reader of a domain relies on.

use crate::advance_step::DomainAdvance;
use crate::declared::{DomainBucket, DomainShape, PartitionValue, row_string, value_string};
use crate::domain_epoch::{DomainEpoch, epoch_at};
use crate::epoch_step::{BucketOutOfRange, TimeProblem, aligned, cut_time, exact_frame, read_bucket, write_bucket, write_cut_time};
use crate::expected::{EpochChange, EpochExpectation, ObservedEpochs, aligned as observations_align, entry_moved};
use crate::mismatch_step::{ChangeProblem, InputProblem, changed, read_inputs, same_claim, write_mismatch};
use vstd::{prelude::*, utf8::encode_utf8};

verus! {

/// M59. Genesis is canonically undated. Every later position retains its exact signed time.
fn cut_time_round_trip(position: u64, time: i64) {
    let encoded = write_cut_time(position, time);
    let decoded = cut_time(position, encoded);
    match decoded {
        Ok(actual) => assert(actual == if position == 0 { 0i64 } else { time }),
        Err(TimeProblem::DatedGenesis) => assert(false),
        Err(TimeProblem::UndatedCommit) => assert(false),
    }
}

fn accepted_cut_time_reencodes(position: u64, wire: Option<i64>) {
    if let Ok(time) = cut_time(position, wire) {
        let encoded = write_cut_time(position, time);
        assert(encoded == wire);
    }
}

/// M59. Neither direction can consume a prefix of either list and discard the rest.
fn observation_frame_round_trip<'a, E, O>(entries: &'a [E], seen: &'a [O])
    -> (out: Option<(&'a [E], &'a [O])>)
    ensures
        out is None <==> entries@.len() != seen@.len(),
        out matches Some(pair) ==> pair.0@ == entries@ && pair.1@ == seen@,
{
    match exact_frame(entries, seen) {
        None => None,
        Some((keys, values)) => exact_frame(keys, values),
    }
}

/// An emitted claim carries at least one real difference even when its only difference is a domain.
fn emitted_change_is_nonempty(change: Option<EpochChange>, claim: &EpochChange) -> (out: bool)
    ensures
        out ==> claim.catalog || claim.erasure || claim.domains@.len() > 0,
        out ==> change is Some,
{
    match changed(change) {
        Ok(decoded) => same_claim(&decoded, claim),
        Err(_) => false,
    }
}

/// M59. Both evidence fields survive. The optional cut and explicit truncation bit are independent.
fn mismatch_fields_round_trip<E, O, C>(
    expected: E, observed: O, cut: Option<C>, truncated: bool,
) -> (out: (Result<(E, O), InputProblem>, Option<C>, Option<bool>))
    ensures out == (Ok((expected, observed)), cut, Some(truncated)),
{
    let fields = write_mismatch(expected, observed, cut, truncated);
    (read_inputs(fields.0, fields.1), fields.2, fields.3)
}

/// A changed domain in a complete observation remains named by the admitted refusal.
fn moved_domain_survives_refusal(expected: &EpochExpectation, observed: &ObservedEpochs, at: Ghost<int>)
    -> (out: Result<EpochChange, ChangeProblem>)
    requires
        expected.entries().len() <= 256,
        observations_align(*expected, *observed),
        0 <= at@ < expected.entries().len(),
        entry_moved(expected.entries(), observed.domains@, at@),
    ensures
        out is Ok,
        out matches Ok(change) ==> change.domains@.contains(at@ as u32),
{
    let changes = expected.changes(observed);
    proof {
        assert(changes is Some);
        let change = changes.unwrap();
        assert(change.domains@.contains(at@ as u32));
        assert(change.domains@.len() > 0);
    }
    changed(changes)
}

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
