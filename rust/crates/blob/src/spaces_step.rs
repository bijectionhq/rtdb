//! Pure verified state-decision steps for `spaces.rs`.
//!
//! Covers upload-completion identity verification, mount prefix checks, listing
//! prefix mode selection, fork token and completion validation, pending lease
//! marker sizing, child-listing unreadable accounting, retirement extent and
//! coverage checks, and lease-store namespace parity.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/blob` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a completed-upload metadata record names the exact object staged by the upload token.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_key,
))]
pub fn completion_key_matches(same_key: bool) -> bool {
    same_key
}

/// Whether an upload token's key lies strictly inside the mounted space prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> has_prefix,
))]
pub fn upload_token_in_mount(has_prefix: bool) -> bool {
    has_prefix
}

/// Selection of the physical prefix used to list a mounted space.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ListPrefixMode {
    MountRoot,
    Subprefix,
}

/// Selects between listing the mount root itself and qualifying a caller-supplied subprefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MountRoot <==> !has_subprefix,
        out is Subprefix <==> has_subprefix,
))]
pub fn list_prefix_mode(has_subprefix: bool) -> ListPrefixMode {
    if has_subprefix {
        ListPrefixMode::Subprefix
    } else {
        ListPrefixMode::MountRoot
    }
}

/// Whether a fork upload token matches both the admitted upload ID and qualified object key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id_matches && key_matches),
))]
pub fn fork_token_matches(id_matches: bool, key_matches: bool) -> bool {
    id_matches && key_matches
}

/// Whether a fork completion's metadata contradicts the admitted upload's key or content digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!key_matches || head_is_other),
))]
pub fn fork_completion_contradicts(key_matches: bool, head_is_other: bool) -> bool {
    !key_matches || head_is_other
}

/// Whether a candidate lease marker has the exact length of `marker_len + nonce_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes_len as int == marker_len as int + nonce_len as int),
))]
pub fn pending_marker_len_valid(bytes_len: usize, marker_len: usize, nonce_len: usize) -> bool {
    match marker_len.checked_add(nonce_len) {
        Some(expected) => bytes_len == expected,
        None => false,
    }
}

/// Increment to the unreadable-key counter when a listed register key fails mount unqualification.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_logical ==> out == 0u64,
        !is_logical ==> out == 1u64,
))]
pub fn child_key_unreadable_inc(is_logical: bool) -> u64 {
    if is_logical {
        0
    } else {
        1
    }
}

/// Whether a mounted space's physical prefix extent fits within the maximum addressable size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size <= max_size),
))]
pub fn space_extent_fits(size: usize, max_size: usize) -> bool {
    size <= max_size
}

/// Whether a retirement handle covers a mounted space (matching namespace and root prefix).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_ns && prefix_covered),
))]
pub fn retirement_covers_space(same_ns: bool, prefix_covered: bool) -> bool {
    same_ns && prefix_covered
}

/// Whether a probed lease store shares the leaf store's namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_ns,
))]
pub fn lease_namespace_matches(same_ns: bool) -> bool {
    same_ns
}
