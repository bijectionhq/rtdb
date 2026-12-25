//! Whether a stored object holds the content that a caller expects of it. Verus area `blob_evidence`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the metadata of an object says of its content.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) enum ByHead {
    Same,
    Other,
    /// The provider states no digest, so only the bytes can say.
    Unsaid,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn fits(length: Option<u64>, size: u64) -> bool {
    length matches Some(length) ==> length == size
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
fn same_digest(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let equal = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(left@ =~= right@); }
    }
    equal
}

/// Whether content of `digest` and `size` is the expected one. `length` is `None` where the caller expects no length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (digest@ == wanted@ && fits(length, size))))]
pub(crate) fn holds(wanted: &[u8; 32], length: Option<u64>, digest: &[u8; 32], size: u64) -> bool {
    let fits = match length {
        None => true,
        Some(length) => length == size,
    };
    fits && same_digest(digest, wanted)
}

/// What a head answer says: the `size` of the object, and the digest that the provider states of its bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Same <==> fits(length, size) && (stated matches Some(digest) && digest@ == wanted@),
    out is Unsaid <==> fits(length, size) && stated is None,
))]
pub(crate) fn by_head(wanted: &[u8; 32], length: Option<u64>, stated: Option<&[u8; 32]>, size: u64) -> ByHead {
    match stated {
        Some(digest) => if holds(wanted, length, digest, size) { ByHead::Same } else { ByHead::Other },
        None => match length {
            Some(length) if length != size => ByHead::Other,
            _ => ByHead::Unsaid,
        },
    }
}

/// Whether a response that says it holds the bytes `first..=last`, of an object of `total` bytes where it states that, is
/// the answer to a request for `start..end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (start < end && first == start && last + 1 == end && (total matches Some(total) ==> end <= total)),
))]
pub(crate) fn answers_range(start: u64, end: u64, first: u64, last: u64, total: Option<u64>) -> bool {
    start < end && first == start && last == end - 1 && match total {
        None => true,
        Some(total) => end <= total,
    }
}
