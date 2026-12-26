//! Which refusals belong to a PrimaryRows request and which permit a smaller page.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NOT_APPLIED: i32 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PAGE_BYTES: i32 = 4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MESSAGE_SIZE: i32 = 18;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (effect == NOT_APPLIED && !recorded && work == 0),
))]
pub(super) fn read_envelope(effect: i32, recorded: bool, work: usize) -> bool {
    effect == NOT_APPLIED && !recorded && work == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && !placed),
))]
pub(super) fn single_log_owner(named: bool, placed: bool) -> bool {
    named && !placed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind == PAGE_BYTES || kind == MESSAGE_SIZE),
))]
pub(super) fn smaller_page(kind: i32) -> bool {
    kind == MESSAGE_SIZE || kind == PAGE_BYTES
}
