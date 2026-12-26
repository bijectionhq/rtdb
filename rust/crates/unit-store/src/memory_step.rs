//! Memory leaf selection, publication identity and recovery image traversal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn slot(at: int, count: usize) -> Option<usize> {
    if 0 <= at < count { Some(at as usize) } else { None }
}

pub open spec fn seals(source: [u8; 32], staged: [u8; 32]) -> ([u8; 32], [u8; 32]) {
    (source, staged)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if recovery { "recovery-image"@ } else { "memory-units"@ },
))]
pub(crate) fn leaf_namespace(recovery: bool) -> &'static str {
    if recovery { "recovery-image" } else { "memory-units" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == 0x5a,
))]
pub(crate) const fn writer_lineage() -> [u8; 16] {
    [0x5a; 16]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match database { Some(id) => id, None => 0 },
))]
pub(crate) fn writer_database(database: Option<u128>) -> u128 {
    match database { Some(id) => id, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slot(0, count),
))]
pub(crate) fn first_unit(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < count,
    ensures out == slot(at + 1, count),
))]
pub(crate) fn following_unit(at: usize, count: usize) -> Option<usize> {
    if at + 1 < count { Some(at + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@,
))]
pub(crate) fn image_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut copied = Vec::with_capacity(bytes.len());
    copied.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copied@ =~= bytes@); }
    copied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seals(certified, replacement),
))]
pub(crate) fn recovery_seals(certified: [u8; 32], replacement: [u8; 32]) -> ([u8; 32], [u8; 32]) {
    (certified, replacement)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result { Ok(_) => Ok(()), Err(error) => Err(error) },
))]
pub(crate) fn retired<T, E>(result: Result<T, E>) -> Result<(), E> {
    match result { Ok(_) => Ok(()), Err(error) => Err(error) }
}
