//! A cached cut size depends on both the entry and the basis used to encode it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.sameEncoding
pub(super) open spec fn same_encoding(current: bool, left_first: bool, right_first: bool, prior: Option<bool>) -> bool {
    current && left_first == right_first && (left_first || prior == Some(true))
}

}

/// The predecessor comparison exists exactly when both entries were encoded as edits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (prior is Some) <==> (!left_first && !right_first),
    ensures out == same_encoding(current, left_first, right_first, prior),
))]
pub(super) fn reusable(current: bool, left_first: bool, right_first: bool, prior: Option<bool>) -> bool {
    current && match prior {
        Some(equal) => equal,
        None => left_first && right_first,
    }
}
