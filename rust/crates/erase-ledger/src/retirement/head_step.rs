//! What the head of the retirement journal says of one erase, and when the head may move.
//!
//! Entries retire in the order of their positions, with consecutive numbers (`window::following`). So every erase at or below the
//! head is retired, and the head needs no record of it. The head only moves up, so a retired erase stays retired.
//!
//! Verus area `erase_relatives`.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::join;
use super::record::{Retirement, through};
#[cfg(verus_keep_ghost)]
use {super::record::frontier_of, vstd::prelude::*};

/// A prefix answers the retirement question, but only its endpoint supplies an exact record.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lookup {
    Outside,
    Head(Retirement),
    Earlier(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: retirement_mask = RTDB.Erase.RetirementMask.retired
pub open spec fn reached_spec(boundary: Option<u64>, position: u64) -> bool {
    match boundary { None => false, Some(last) => position <= last }
}

// lean-link: retirement_mask = RTDB.Erase.RetirementMask.needsJournal
pub open spec fn needs_journal(boundary: Option<u64>, position: u64) -> bool {
    match boundary { None => false, Some(last) => position < last }
}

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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == is_retired(head, position),
    out == reached_spec(frontier_of(head), position),
))]
pub(crate) fn reached(head: Option<Retirement>, position: u64) -> bool {
    join::reaches(through(head), Some(position))
}

/// Whether a frontier that was read before retires `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reached_spec(boundary, position)))]
pub(crate) fn passed(boundary: Option<u64>, position: u64) -> bool {
    join::reaches(boundary, Some(position))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Outside <==> !is_retired(head, position),
    out is Earlier <==> needs_journal(frontier_of(head), position),
    out matches Lookup::Earlier(at) ==> at == position,
    out matches Lookup::Head(record) ==> head == Some(record) && record.through == position,
))]
pub(crate) fn locate(head: Option<Retirement>, position: u64) -> Lookup {
    match head {
        None => Lookup::Outside,
        Some(record) => {
            if position > record.through { return Lookup::Outside; }
            if position == record.through { Lookup::Head(record) } else { Lookup::Earlier(position) }
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_older_erase_needs_its_own_record_even_when_the_basis_is_retired() {
        let head = Retirement { through: 11, floor: 19, digest: [3; 32], entries: 2 };
        assert!(matches!(locate(None, 0), Lookup::Outside));
        assert!(matches!(locate(Some(head), 7), Lookup::Earlier(7)));
        assert!(matches!(locate(Some(head), 11), Lookup::Head(record) if record == head));
        assert!(matches!(locate(Some(head), 12), Lookup::Outside));
        assert!(reached(Some(head), 7) && reached(Some(head), 11));
        assert!(!reached(Some(head), 12));
    }
}
