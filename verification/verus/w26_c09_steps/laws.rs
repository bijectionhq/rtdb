//! Composition laws for the decisions used by the six production callers.

use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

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
