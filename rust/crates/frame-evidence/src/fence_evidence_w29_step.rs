//! What a fork's resolution and its discard have to match before they say anything about publication.
//!
//! `verification/verus/w29_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a fork names a child and a parent, and they are two databases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !same && !no_parent && !no_child))]
pub(crate) fn names_fork(same: bool, no_parent: bool, no_child: bool) -> bool {
    !same && !no_parent && !no_child
}

/// Whether a resolution answers the target that was asked about. One for any other target says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> exact,
    out ==> fork,
    exact && fork ==> out,
))]
pub(crate) fn resolves(exact: bool, fork: bool) -> bool {
    exact && fork
}

/// Whether a discard order names its home and its fork, and the supplied digests are its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !no_cell && !no_pool && fork && own_digests))]
pub(crate) fn order_stands(no_cell: bool, no_pool: bool, fork: bool, own_digests: bool) -> bool {
    !no_cell && !no_pool && fork && own_digests
}

/// Whether a claim of the local directory is the one that the order discards. `own_feed` is `None` for a claim that names no feed,
/// and that one is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own_key && own_source && own_feed == Some(true)))]
pub(crate) fn claim_answers(own_key: bool, own_source: bool, own_feed: Option<bool>) -> bool {
    match own_feed {
        Some(own_feed) => own_key && own_source && own_feed,
        None => false,
    }
}

/// The caller supplies the writer epoch independently of the checkpoint.
/// The two triples give the epoch, database and last position in the same order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> canonical && sealed && same_genesis_log && same_chain && claimed.0 != 0 && claimed == observed,
))]
pub(crate) fn checkpoint_matches(
    claimed: (u64, u128, u64), observed: (u64, u128, u64),
    canonical: bool, sealed: bool, same_genesis_log: bool, same_chain: bool,
) -> bool {
    canonical && sealed && same_genesis_log && same_chain
        && claimed.0 != 0 && claimed.0 == observed.0 && claimed.1 == observed.1 && claimed.2 == observed.2
}

/// A checkpoint is tagged even when its byte string is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match checkpoint {
        None => seq![0u8],
        Some(bytes) => seq![1u8] + bytes@,
    },
))]
pub(crate) fn point_bytes(checkpoint: Option<&[u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    match checkpoint {
        None => out.push(0),
        Some(bytes) => {
            out.push(1);
            out.extend_from_slice(bytes);
        }
    }
    out
}

/// Only a matching, present root warrants serializing the fence.
/// The proof must be the entire tagged checkpoint, including the leading one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(checkpoint, ()),
    ensures
        if has_root && digest@ == root@ {
            exists|bytes: Vec<u8>| #[trigger] call_ensures(checkpoint, (), bytes) && (out <==> supplied@ == seq![1u8] + bytes@)
        } else {
            !out
        },
))]
pub(crate) fn head_matches(
    has_root: bool, digest: &[u8], root: &[u8], supplied: &[u8], checkpoint: impl FnOnce() -> Vec<u8>,
) -> bool {
    if !has_root || digest != root { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digest@ =~= root@); }
    let bytes = checkpoint();
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(checkpoint, (), bytes)); }
    let expected = point_bytes(Some(bytes.as_slice()));
    let same = supplied == expected.as_slice();
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(supplied@ =~= expected@); } }
    same
}
