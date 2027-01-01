//! Which segments, nonces and certificates an idle opening may name.
//!
//! A nonce is given by whether it is the zero one, which nobody chose.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Somebody chose the nonce, so the round answers a question.
pub(crate) open spec fn chosen(zero: Option<bool>) -> bool { zero == Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> segment == own))]
pub(super) fn is_own(segment: u128, own: u128) -> bool {
    segment == own
}

/// Whether the opening has to carry the header of a round's segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> segment != own))]
pub(super) fn is_older(segment: u128, own: u128) -> bool {
    !is_own(segment, own)
}

/// Whether the asked round is of the Beacon's own segment and the headers are exactly those of the older segments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (asked == own && same_headers)))]
pub(super) fn memberships_named(asked: u128, own: u128, same_headers: bool) -> bool {
    is_own(asked, own) && same_headers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> chosen(zero)))]
pub(super) fn is_asked(zero: Option<bool>) -> bool {
    match zero { Some(zero) => !zero, None => false }
}

/// Whether a round can stand among the appends, which answer no nonce.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !chosen(zero)))]
pub(super) fn is_append(zero: Option<bool>) -> bool {
    !is_asked(zero)
}

/// Whether the stored asked round is of the Beacon's own segment and answers a chosen nonce.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (segment == own && !zero)))]
pub(super) fn asked_stands(segment: u128, own: u128, zero: bool) -> bool {
    is_own(segment, own) && is_asked(Some(zero))
}

/// Whether a digest stands behind the one before it. `previous` is how that one compares with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous matches Some(order) ==> order is Less),
))]
pub(super) fn digest_follows(previous: Option<Ordering>) -> bool {
    match previous {
        None | Some(Ordering::Less) => true,
        Some(Ordering::Equal | Ordering::Greater) => false,
    }
}

/// Whether the opening names each header and certificate that it needs, and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_headers && !unused_certificate)))]
pub(super) fn is_whole(same_headers: bool, unused_certificate: bool) -> bool {
    same_headers && !unused_certificate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !valid_count || wrong_nonce,
))]
pub(crate) fn vote_set(valid_count: bool, wrong_nonce: bool) -> bool {
    valid_count && !wrong_nonce
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> tag == 0,
    out == Some(true) <==> tag == 1 && count == 1,
    out == None <==> tag > 1 || (tag == 1 && count != 1),
))]
pub(crate) fn raw_credential(tag: u8, count: usize) -> Option<bool> {
    match tag { 0 => Some(false), 1 => if count == 1 { Some(true) } else { None }, _ => None }
}
