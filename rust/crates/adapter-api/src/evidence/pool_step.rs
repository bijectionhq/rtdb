//! Scope and lifetime of evidence authenticated by a pool signer.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cell && pool && activation == selected),
))]
pub(super) fn in_scope(cell: bool, pool: bool, activation: u64, selected: u64) -> bool {
    cell && pool && activation == selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (signed_digest && member && request),
))]
pub(super) fn delegated(signed_digest: bool, member: bool, request: bool) -> bool {
    signed_digest && member && request
}

/// The upper endpoint is inclusive, even when adding skew saturates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (now == i64::MIN || now <= not_after + skew),
))]
pub(super) fn live(now: i64, not_after: i64, skew: i64) -> bool {
    let end = not_after as i128 + skew as i128;
    now == i64::MIN || now as i128 <= end
}
