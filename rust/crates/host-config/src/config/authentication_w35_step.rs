//! What an issuer, its clients and a login rule have to state before a node lets anybody in.
//!
//! `verification/verus/w35_c09_steps` mounts this file and `rust/crates/host-config` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an issuer URL names an HTTPS host and nothing beside it that a token's issuer could not repeat.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (https && host && !(credentials || query || fragment)),
))]
pub(super) fn issuer_admitted(https: bool, host: bool, credentials: bool, query: bool, fragment: bool) -> bool {
    https && host && !credentials && !query && !fragment
}

/// Whether the pinned certificates of an issuer take at most 64 KiB.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= 65_536,
))]
pub(super) fn bundle_fits(bytes: usize) -> bool {
    bytes <= 65_536
}

/// How old a proof of the issuer may be, in seconds: stated, and at most a day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (stated matches Some(seconds) && 1 <= seconds <= 86_400),
        out matches Some(age) ==> (stated matches Some(seconds) && age as int == seconds as int),
))]
pub(super) fn proof_age(stated: Option<i32>) -> Option<u64> {
    match stated {
        Some(seconds) => if 1 <= seconds && seconds <= 86_400 { Some(seconds as u64) } else { None },
        None => None,
    }
}

/// Whether a client id of the list names a client that no earlier one named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(blank || !new),
))]
pub(super) fn names_a_client(blank: bool, new: bool) -> bool {
    !blank && new
}

/// Whether a login rule says from where it lets a name in, if it does so without a proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (trusts ==> addressed),
))]
pub(super) fn trust_is_bounded(trusts: bool, addressed: bool) -> bool {
    !trusts || addressed
}
