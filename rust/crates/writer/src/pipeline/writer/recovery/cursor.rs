#![allow(unexpected_cfgs)]

//! The decisions a recovering writer takes on its fresh head, in the order `recover_prefix` takes them.
//! Reservation distance is the same in physical and logical coordinates.
//! The caller maps the head and the selected successor on the same line.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (head < u64::MAX && head + through < current + u64::MAX),
        out matches Some((decided, next)) ==> {
            &&& decided == if through > current { through } else { current }
            &&& next + current == head + decided + 1
            &&& head < next
        },
))]
pub(super) fn after(head: u64, current: u64, through: u64) -> Option<(u64, u64)> {
    let decided = through.max(current);
    let next = head.checked_add(decided - current)?.checked_add(1)?;
    Some((decided, next))
}

/// The end a fresh head lost: the larger of the acknowledged end and a settled installation, when the head falls below
/// it. Recovery withdraws before replay whenever this is `Some`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (acknowledged <= head && (installed matches Some(end) ==> end <= head)),
        out matches Some(protected) ==> head < protected
            && (protected == acknowledged || installed == Some(protected))
            && acknowledged <= protected
            && (installed matches Some(end) ==> end <= protected),
))]
pub(super) fn lost(acknowledged: u64, installed: Option<u64>, head: u64) -> Option<u64> {
    let protected = match installed {
        Some(end) => end.max(acknowledged),
        None => acknowledged,
    };
    if head < protected { Some(protected) } else { None }
}

/// Whether a replayed prefix may serve the recovering writer: written under no newer authority, and retaining every
/// position above the writer's acknowledged end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix_epoch <= writer_epoch && floor <= acknowledged + 1),
))]
pub(super) fn serves(writer_epoch: u64, prefix_epoch: u64, acknowledged: u64, floor: u64) -> bool {
    prefix_epoch <= writer_epoch && floor <= acknowledged.saturating_add(1)
}
