//! Scope and lifetime of evidence authenticated by a pool signer.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell && pool && activation == selected),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.signerScope
pub(super) fn in_scope(cell: bool, pool: bool, activation: u64, selected: u64) -> bool {
    cell && pool && activation == selected
}

/// A selection covers a position explicitly named on the certified database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (width == 16 && position == Some(version)),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.namedCut
pub(super) fn selection_cut(width: usize, position: Option<u64>, version: u64) -> bool {
    width == 16 && Some(version) == position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bindings > 0 && !already_bound),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.sealable
pub(super) fn can_seal(bindings: usize, already_bound: bool) -> bool {
    bindings != 0 && !already_bound
}

/// A zip of signed bindings with the request must consume both, and cover a real query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (queries > 0 && bindings == queries),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.complete
pub(super) fn bound_queries(queries: usize, bindings: usize) -> bool {
    queries != 0 && queries == bindings
}

/// Adjacent half-open windows may touch. An unbounded window cannot have a successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ordered && end <= start),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.successor
pub(super) fn ordered_windows(ordered: bool, end: u128, start: u64) -> bool {
    ordered && end <= start as u128
}

/// Only a strict scan has an expected window, and it must be the whole request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (exact_window is None && !certified)
        || (exact_window == Some(true) && certified && queries == 1)
    ),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.scanEvidence
pub(super) fn scan_window(exact_window: Option<bool>, certified: bool, queries: usize) -> bool {
    match exact_window {
        None => !certified,
        Some(exact) => exact && certified && queries == 1,
    }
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

/// The cause of an End, with the time, order, successor and shared cut carried intact.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndCause<T, O, D, C> {
    /// Dropped, discarded or expired.
    Dropped {
        /// By when its data is unreadable.
        unreadable_by: Option<T>,
        /// The drop was admitted at this time or later.
        dropped_at: Option<T>,
        /// The order that made this End, or that nobody ordered it.
        /// Whoever acts on what the order stood on compares it to the order on the head.
        ordered: Option<O>,
    },
    /// A terminal seal or a split ended it.
    Ended,
    /// Declared lost. The successor carries on what they share.
    Lost { successor: D, shared: Option<C> },
}

pub(super) type EndFields<T, O, D, C> = (u8, Option<T>, Option<T>, Option<O>, Option<D>, Option<C>);

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn fields<T, O, D, C>(cause: EndCause<T, O, D, C>) -> EndFields<T, O, D, C> {
    match cause {
        EndCause::Dropped { unreadable_by, dropped_at, ordered } =>
            (1u8, unreadable_by, dropped_at, ordered, None, None),
        EndCause::Ended => (2u8, None, None, None, None, None),
        EndCause::Lost { successor, shared } => (3u8, None, None, None, Some(successor), shared),
    }
}

pub(super) open spec fn end_shape<T, O, D, C>(wire: EndFields<T, O, D, C>) -> bool {
    (wire.0 == 1 && wire.4 is None && wire.5 is None)
    || (wire.0 == 2 && wire.1 is None && wire.2 is None && wire.3 is None && wire.4 is None && wire.5 is None)
    || (wire.0 == 3 && wire.1 is None && wire.2 is None && wire.3 is None && wire.4 is Some)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fields(cause),
))]
pub(super) fn write_end<T, O, D, C>(cause: EndCause<T, O, D, C>) -> EndFields<T, O, D, C> {
    match cause {
        EndCause::Dropped { unreadable_by, dropped_at, ordered } =>
            (1, unreadable_by, dropped_at, ordered, None, None),
        EndCause::Ended => (2, None, None, None, None, None),
        EndCause::Lost { successor, shared } => (3, None, None, None, Some(successor), shared),
    }
}

/// Each tag admits only its own fields. A loss must also name the successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end_shape(wire),
        out matches Some(cause) ==> fields(cause) == wire,
))]
pub(super) fn read_end<T, O, D, C>(wire: EndFields<T, O, D, C>) -> Option<EndCause<T, O, D, C>> {
    match wire {
        (1, unreadable_by, dropped_at, ordered, None, None) =>
            Some(EndCause::Dropped { unreadable_by, dropped_at, ordered }),
        (2, None, None, None, None, None) => Some(EndCause::Ended),
        (3, None, None, None, Some(successor), shared) => Some(EndCause::Lost { successor, shared }),
        _ => None,
    }
}
