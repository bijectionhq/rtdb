//! How the names of signing domains are told apart.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/crypto` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn fits(prefix: int, bytes: int) -> bool { prefix <= bytes }

/// No name of an envelope ends in a NUL, so none is taken for the front of a raw statement.
pub(super) open spec fn ends(raw: bool, last: u8) -> bool { raw <==> last == 0 }

}

/// Whether a name of `prefix` bytes can begin one of `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fits(prefix as int, bytes as int)))]
pub(super) const fn can_begin(prefix: usize, bytes: usize) -> bool {
    prefix <= bytes
}

/// A domain begins with a prefix exactly when every byte of the prefix agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prefix@.len() <= bytes@.len()
        && forall|i: int| 0 <= i < prefix@.len() ==> #[trigger] prefix@[i] == bytes@[i]),
))]
#[allow(clippy::indexing_slicing, reason = "The prefix fits and at is below its length.")]
pub(super) const fn begins(bytes: &[u8], prefix: &[u8]) -> bool {
    if !can_begin(prefix.len(), bytes.len()) {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= prefix@.len() <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] prefix@[i] == bytes@[i],
        decreases prefix@.len() - at,
    ))]
    while at < prefix.len() {
        if bytes[at] != prefix[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(prefix@[at as int] != bytes@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a name ends as its kind does: that of a statement signed as `raw` bytes in a NUL, and no other one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ends(raw, last)))]
pub(super) const fn ends_as_signed(raw: bool, last: u8) -> bool {
    raw == (last == 0)
}

#[cfg(test)]
#[test]
fn a_domain_prefix_can_be_empty_or_the_whole_name() {
    assert!(begins(b"rtdb", b""));
    assert!(begins(b"rtdb", b"rtdb"));
    assert!(begins(b"rtdb/x", b"rtdb"));
    assert!(!begins(b"rtdb", b"rtdb/x"));
    assert!(!begins(b"rtdb/x", b"rtdb/y"));
}
