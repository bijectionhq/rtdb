//! A kept proof must round-trip exactly. A page must also name the version requested.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn canonical_encoding(encoded: Seq<u8>, kept: Seq<u8>) -> bool {
    encoded == kept
}

pub(super) open spec fn requested_cut(actual: u64, requested: u64) -> bool {
    requested == actual
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> canonical_encoding(encoded@, kept@),
))]
pub(super) fn canonical(encoded: &[u8], kept: &[u8]) -> bool {
    let same = encoded == kept;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(encoded@ =~= kept@); } }
    same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested_cut(actual, requested),
))]
pub(super) fn at_version(actual: u64, requested: u64) -> bool {
    actual == requested
}
