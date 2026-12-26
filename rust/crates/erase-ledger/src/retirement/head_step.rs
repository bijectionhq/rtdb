//! What the head of the retirement journal says of one erase, and when the head may move.
//!
//! Entries retire in the order of their positions, with consecutive numbers (`window::following`). So every erase at or below the
//! head is retired, and the head needs no record of it. The head only moves up, so a retired erase stays retired.
//!
//! Verus area `erase_relatives`.
#![allow(unexpected_cfgs)]

use rtdb_value::algebra::join;
use super::record::{Retirement, through};
#[cfg(verus_keep_ghost)]
use {super::record::frontier_of, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_retired(head: Option<Retirement>, position: u64) -> bool {
    frontier_of(head) matches Some(through) && position <= through
}

// lean-link: retirement_mask = RTDB.Erase.RetirementMask.routerEvidence
pub open spec fn router_evidence_matches_spec(has_models: bool, has_line: bool, line_matches: bool) -> bool {
    (!has_models && !has_line) || (has_models && has_line && line_matches)
}

// lean-link: retirement_mask = RTDB.Erase.RetirementMask.admitted
pub open spec fn settled_mask_admitted_spec(
    same_issuer: bool, same_position: bool, is_settled: bool, covers_entry: bool, routers_ok: bool, digest_matches: bool,
) -> bool {
    same_issuer && same_position && is_settled
        && covers_entry && routers_ok && digest_matches
}

// lean-link: retirement_mask = RTDB.Erase.RetirementMask.exclusive
pub open spec fn record_floor_valid_spec(through: u64, floor: u64) -> bool { through < floor }

}

/// Whether the erase at `position` is retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_retired(head, position)))]
pub(crate) fn reached(head: Option<Retirement>, position: u64) -> bool {
    join::reaches(through(head), Some(position))
}

/// Whether the head may move from what `observed` says to `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !is_retired(observed, next.through)))]
pub(crate) fn advances(observed: Option<Retirement>, next: Retirement) -> bool {
    !reached(observed, next.through)
}

/// Whether the router-surface evidence in a purge receipt matches the entry's erased router models.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == router_evidence_matches_spec(has_models, has_line, line_matches),
))]
pub(crate) fn router_evidence_matches(has_models: bool, has_line: bool, line_matches: bool) -> bool {
    if !has_models && !has_line {
        true
    } else {
        has_models && has_line && line_matches
    }
}

/// Whether an archived receipt satisfies every condition to admit a retirement mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == settled_mask_admitted_spec(same_issuer, same_position, is_settled, covers_entry, routers_ok, digest_matches),
))]
pub(crate) fn settled_mask_admitted(
    same_issuer: bool, same_position: bool, is_settled: bool, covers_entry: bool, routers_ok: bool, digest_matches: bool,
) -> bool {
    same_issuer && same_position && is_settled && covers_entry && routers_ok && digest_matches
}

/// Whether a decoded retirement record has its exclusive floor strictly above `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record_floor_valid_spec(through, floor)))]
pub(crate) fn record_floor_valid(through: u64, floor: u64) -> bool {
    through < floor
}
