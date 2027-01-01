//! Whether a stored object holds the content that a caller expects of it. Verus area `blob_evidence`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the metadata of an object says of its content.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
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

/// Whether the metadata alone settles the content. `None` asks for the bytes, and `reread` asks for them where the
/// metadata agrees. A stated difference stands without a read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> head is Other,
    out == Some(true) <==> head is Same && !reread,
))]
pub(crate) fn settled_by_head(head: ByHead, reread: bool) -> Option<bool> {
    match head {
        ByHead::Other => Some(false),
        ByHead::Same => if reread { None } else { Some(true) },
        ByHead::Unsaid => None,
    }
}

/// A foreign handle supplies no comparison. Only an explicit match releases the reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if request_mismatch == Some(false) { Some(outcome) } else { None },
))]
pub(crate) fn fork_reply<T>(request_mismatch: Option<bool>, outcome: T) -> Option<T> {
    match request_mismatch {
        Some(false) => Some(outcome),
        Some(true) | None => None,
    }
}

/// A receipt for identical content at another key or from another transfer cannot be reused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_token && same_key && wanted@ == digest@ && length == size),
))]
pub(crate) fn matches_transfer(
    same_token: bool, same_key: bool, wanted: &[u8; 32], length: u64, digest: &[u8; 32], size: u64,
) -> bool {
    same_token && same_key && holds(wanted, Some(length), digest, size)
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
