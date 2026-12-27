//! The signed scope, field order and exact digest of a delegated member read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn width() -> u64 { 4 }

pub open spec fn admits_header(count: u64) -> bool { count == width() }

pub open spec fn copied(bytes: Seq<u8>, digest: [u8; 32]) -> bool {
    bytes.len() == 32 && forall|i: int| 0 <= i < 32 ==> #[trigger] digest[i] == bytes[i]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(),
))]
pub(super) fn statement_items() -> u64 {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admits_header(count)),
))]
pub(super) fn statement_header(count: u64) -> bool {
    count == statement_items()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell, pool, version),
))]
pub(super) fn signing_scope<T>(cell: T, pool: T, version: u64) -> (T, T, u64) {
    (cell, pool, version)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (scope.0, scope.1, binding.0, binding.1),
))]
pub(super) fn wire_fields<T, D>(scope: (T, T), binding: (u64, D)) -> (T, T, u64, D) {
    (scope.0, scope.1, binding.0, binding.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes == 32),
))]
pub(super) fn digest_width(bytes: usize) -> bool {
    bytes == 32
}

#[allow(clippy::indexing_slicing, reason = "The digest width is checked before copying.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 32,
    ensures copied(bytes@, out),
))]
pub(super) fn copy_digest(bytes: &[u8]) -> [u8; 32] {
    let mut digest = [0u8; 32];
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 32,
            at <= 32,
            forall|i: int| 0 <= i < at ==> #[trigger] digest[i] == bytes@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        digest[at] = bytes[at];
        at += 1;
    }
    digest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => bytes@.len() != 32,
        Some(digest) => copied(bytes@, digest),
    },
))]
pub(super) fn read_digest(bytes: &[u8]) -> Option<[u8; 32]> {
    if !digest_width(bytes.len()) { return None; }
    Some(copy_digest(bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if finished { Some(statement) } else { None },
))]
pub(super) fn complete<T>(statement: T, finished: bool) -> Option<T> {
    if finished { Some(statement) } else { None }
}
