//! Which region the ARN of a domain key names, and what the posture of the key says.
//!
//! `verification/verus/w25_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the first `end` bytes are colons.
#[verifier::opaque]
pub open spec fn colons(bytes: Seq<u8>, end: int) -> int
    decreases end,
{
    if end <= 0 { 0 } else { colons(bytes, end - 1) + if bytes[end - 1] == 58 { 1int } else { 0int } }
}

/// `[start, end)` is the part of an ARN that follows `before` colons, up to the next colon or the end.
pub open spec fn is_part(bytes: Seq<u8>, before: int, start: int, end: int) -> bool {
    &&& 0 <= start <= end <= bytes.len()
    &&& colons(bytes, start) == before
    &&& start == 0 || bytes[start - 1] == 58
    &&& forall|j: int| start <= j < end ==> #[trigger] bytes[j] != 58
    &&& end < bytes.len() ==> bytes[end] == 58
}

}

/// Where the part after `before` colons starts, unless there are fewer.
#[allow(clippy::indexing_slicing, reason = "The loop returns at the end of the bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(start) ==> start <= bytes@.len() && colons(bytes@, start as int) == before
            && (start == 0 || bytes@[start - 1] == 58),
        out is None ==> colons(bytes@, bytes@.len() as int) < before,
))]
fn part_start(bytes: &[u8], before: usize) -> Option<usize> {
    let mut at = 0usize;
    let mut seen = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(colons(bytes@, 0) == 0) by { reveal(colons); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            seen <= before,
            colons(bytes@, at as int) == seen,
            seen == before ==> at == 0 || bytes@[at - 1] == 58,
        decreases bytes@.len() - at,
    ))]
    while seen < before {
        if at == bytes.len() {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(colons(bytes@, at + 1) == seen + if bytes@[at as int] == 58 { 1int } else { 0int })
                by { reveal(colons); }
        }
        if bytes[at] == 58 {
            seen += 1;
        }
        at += 1;
    }
    Some(at)
}

/// Where the part that starts at `start` ends.
#[allow(clippy::indexing_slicing, reason = "The loop stops at the end of the bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= bytes@.len(),
    ensures
        start <= out <= bytes@.len(),
        forall|j: int| start <= j < out ==> #[trigger] bytes@[j] != 58,
        out < bytes@.len() ==> bytes@[out as int] == 58,
))]
fn part_end(bytes: &[u8], start: usize) -> usize {
    let mut at = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= at <= bytes@.len(),
            forall|j: int| start <= j < at ==> #[trigger] bytes@[j] != 58,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] == 58 {
            return at;
        }
        at += 1;
    }
    at
}

/// The place of the region in an ARN: its fourth part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(span) ==> is_part(arn@, 3, span.0 as int, span.1 as int),
        out is None ==> colons(arn@, arn@.len() as int) < 3,
))]
pub(crate) fn region_span(arn: &[u8]) -> Option<(usize, usize)> {
    match part_start(arn, 3) {
        Some(start) => Some((start, part_end(arn, start))),
        None => None,
    }
}

/// A key spans regions only where KMS says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told == Some(true)))]
pub(crate) fn spans_regions(told: Option<bool>) -> bool {
    match told {
        Some(told) => told,
        None => false,
    }
}

/// A key serves only while its switch is on and its state agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (switched_on && state_enabled)))]
pub(crate) fn serves(switched_on: bool, state_enabled: bool) -> bool {
    switched_on && state_enabled
}

/// A key that seals and opens with one secret: made for encryption, of the symmetric default kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (encrypts && default_spec)))]
pub(crate) fn is_symmetric(encrypts: bool, default_spec: bool) -> bool {
    encrypts && default_spec
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_region_is_the_fourth_part_of_an_arn() {
    for arn in ["arn:aws:kms:eu-west-1:1:key/mrk", "arn:aws:kms:eu-west-1", "arn:aws:kms:", "arn:aws:kms::1", "arn:aws:kms", "", ":::"] {
        let region = region_span(arn.as_bytes()).and_then(|(start, end)| arn.get(start..end));
        assert_eq!(region, arn.split(':').nth(3), "{arn}");
    }
    assert!(spans_regions(Some(true)) && !spans_regions(Some(false)) && !spans_regions(None));
}
