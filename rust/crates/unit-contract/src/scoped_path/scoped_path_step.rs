//! Which keys lie in the directory of one database, and where the name of such a key begins.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/unit-contract` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn begins(key: Seq<u8>, directory: Seq<u8>) -> bool {
    directory.len() <= key.len() && key.subrange(0, directory.len() as int) == directory
}

/// The key goes on behind the directory with a slash. The directory itself holds no name, nor does a longer component.
pub open spec fn holds(directory: Seq<u8>, key: Seq<u8>) -> bool {
    begins(key, directory) && directory.len() < key.len() && key[directory.len() as int] == 47
}

}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> begins(key@, directory@)))]
pub(super) fn begins_with(key: &[u8], directory: &[u8]) -> bool {
    if key.len() < directory.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= directory@.len(), directory@.len() <= key@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] key@[i] == directory@[i],
        decreases directory@.len() - at,
    ))]
    while at < directory.len() {
        if key[at] != directory[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(key@.subrange(0, directory@.len() as int)[at as int] == key@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@.subrange(0, directory@.len() as int) =~= directory@); }
    true
}

/// Where the name of `key` begins, or none for a key that the directory does not hold.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> holds(directory@, key@),
        out matches Some(name) ==> name == directory@.len() + 1 && name <= key@.len(),
))]
pub(super) fn name_start(key: &[u8], directory: &[u8]) -> Option<usize> {
    if key.len() <= directory.len() || key[directory.len()] != b'/' { return None; }
    if begins_with(key, directory) { Some(directory.len() + 1) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_name_begins_behind_the_slash_of_its_own_directory() {
        assert_eq!(name_start(b"a/b/c", b"a/b"), Some(4));
        assert_eq!(name_start(b"a/b/", b"a/b"), Some(4));
        for outside in [&b""[..], b"a/b", b"a/bc", b"a/c/c", b"a"] {
            assert_eq!(name_start(outside, b"a/b"), None);
        }
    }
}
