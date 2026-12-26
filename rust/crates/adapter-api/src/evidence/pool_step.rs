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

/// The scalar payload of the pool statement in signed field order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut.0, cut.1, bounds.0, bounds.1, bounds.2),
))]
pub(super) fn write_clock(
    cut: (u64, Option<i64>), bounds: (u64, u64, u32),
) -> (u64, Option<i64>, u64, u64, u32) {
    let (position, time) = cut;
    let (behind, ahead, rate) = bounds;
    (position, time, behind, ahead, rate)
}

/// A missing timestamp must agree too, including when a timestamp of zero was signed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        same_database && (signed.0, signed.1) == cut && (signed.2, signed.3, signed.4) == bounds
    ),
))]
pub(super) fn binds_clock(
    same_database: bool,
    signed: (u64, Option<i64>, u64, u64, u32),
    cut: (u64, Option<i64>),
    bounds: (u64, u64, u32),
) -> bool {
    same_database && signed.0 == cut.0 && signed.1 == cut.1
        && signed.2 == bounds.0 && signed.3 == bounds.1 && signed.4 == bounds.2
}

/// Widths of a publication commitment before it can be signed or opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        database == 16 && receipt == 32 && manifest == 32 && reply == 32 && request == 32 && length > 0
    ),
))]
pub(super) fn commitment_shape(
    database: usize, receipt: usize, manifest: usize, reply: usize, request: usize, length: u64,
) -> bool {
    database == 16 && receipt == 32 && manifest == 32
        && reply == 32 && request == 32 && length != 0
}

/// Both the full byte count and the digest must agree before protobuf decoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared == received && digest_matches),
))]
pub(super) fn complete_payload(declared: u64, received: usize, digest_matches: bool) -> bool {
    declared == received as u64 && digest_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && has_outcome),
))]
pub(super) fn publication_reply(same_database: bool, has_outcome: bool) -> bool {
    same_database && has_outcome
}
