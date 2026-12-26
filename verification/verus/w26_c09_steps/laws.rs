//! Composition laws for the decisions used by the six production callers.

use crate::{counts, plaintext_hold_step, sources_step};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// Even an EOF with an embedded anomaly keeps the original value.
/// A raw failure retains the original error and is damage exactly at EOF.
fn typed_failure_precedes_eof<T>(anomaly: T, error: T, ended_early: bool) {
    let typed: Result<T, (crate::errors_step::FailedRead, T)> =
        crate::errors_step::read_failure(Ok(anomaly), true);
    assert(typed == Ok(anomaly));
    let raw: Result<T, (crate::errors_step::FailedRead, T)> =
        crate::errors_step::read_failure(Err(error), ended_early);
    assert(raw is Err);
    if let Err((kind, original)) = raw {
        assert(original == error);
        assert((kind is Short) == ended_early);
    }
}

/// A positive average is usable and nonzero. A negative weight may still contribute.
/// Both signs of zero are excluded by both decisions.
fn averaging_and_weight_use_the_same_bits(bits: u64) {
    let average = counts::normalizer(Some(bits));
    let weight = counts::nonzero_weight(bits);
    let positive = counts::positive_average(bits);
    assert((average is Some) == positive);
    assert(positive ==> average == weight && weight == Some(bits));
    assert((weight is None) == (bits == 0 || bits == 0x8000_0000_0000_0000u64));
    assert((weight is None) ==> average is None);
    assert((average is Some) == (0 < bits <= 0x7ff0_0000_0000_0000u64));
}

/// Lag between independently published totals cannot make the numerator count negative.
fn missing_documents_are_clamped(documents: i128, frequency: i128)
    requires frequency >= 0,
{
    let adjusted = counts::idf_documents(documents, frequency);
    let absent = adjusted - frequency;
    assert(absent >= 0);
    assert((absent == 0) == (documents <= frequency));
    assert(documents > frequency ==> absent == documents - frequency);
}

/// Reading back the two halves of a kept binding gives the salt and the request that were joined.
proof fn a_binding_is_read_back(salt: Seq<u8>, request: Seq<u8>)
    requires salt.len() == 32, request.len() == 32,
    ensures
        (salt + request).subrange(0, 32) == salt,
        (salt + request).subrange(32, 64) == request,
{
    assert((salt + request).subrange(0, 32) =~= salt);
    assert((salt + request).subrange(32, 64) =~= request);
}

/// Of two reads of one tick, at most one is after the other, so no order of arrival moves a date back.
proof fn two_reads_never_redate_each_other(one: Option<u128>, other: Option<u128>)
    ensures
        !(plaintext_hold_step::dated_later(Ordering::Equal, one, other)
            && plaintext_hold_step::dated_later(Ordering::Equal, other, one)),
{
}

/// A read that dated the rows does not date them again.
proof fn a_read_redates_once(read: Option<u128>)
    ensures !plaintext_hold_step::dated_later(Ordering::Equal, read, read),
{
}

/// A source that took a record takes no other at or before its version.
proof fn a_taken_record_closes_its_past(last: Option<u64>, at: u64, later: u64)
    requires
        sources_step::taken(true, last, at),
        sources_step::taken(true, Some(at), later),
    ensures at < later, sources_step::taken(true, last, later),
{
}

/// The negative of an image has the opposite sign, so what agrees in one owner's record agrees in the record that takes it back.
proof fn a_negative_image_agrees_as_its_positive(length: i128, documents: i128)
    requires length > i128::MIN, documents > i128::MIN,
    ensures
        (sources_step::sign_of(length) == sources_step::sign_of(documents))
            <==> (sources_step::sign_of((-length) as i128) == sources_step::sign_of((-documents) as i128)),
{
}



}
