//! Decisions for the reply stream to one Submit.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A unary transaction carries its result in the outcome alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keys == 0 && !basis && !timed && !replayed && !erasure)
))]
// lean-link: submit_order = RTDB.Transaction.Submission.unaryFields
pub(super) fn unary_fields(keys: usize, basis: bool, timed: bool, replayed: bool, erasure: bool) -> bool {
    !(keys != 0 || basis || timed || replayed || erasure)
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: submit_order = RTDB.Transaction.Submission.progressFloor
pub(super) open spec fn progress_floor_spec(basis: Option<u64>) -> u64 {
    match basis { Some(at) => at, None => 0 }
}

pub(super) open spec fn progress_header_spec(already_decided: bool, has_refusal_fields: bool) -> bool {
    !already_decided && !has_refusal_fields
}

pub(super) open spec fn same_generation_spec(same_incarnation: bool, generation: u64, basis: u64) -> bool {
    same_incarnation && generation == basis
}

pub(super) open spec fn progress_advances_spec(position: u64, floor: u64) -> bool {
    position > floor
}

pub(super) open spec fn decision_spec(
    header_ok: bool,
    generation_ok: bool,
    advances: bool,
    position: u64,
) -> Option<u64> {
    if header_ok && generation_ok && advances { Some(position) } else { None }
}

// lean-link: submit_order = RTDB.Transaction.Submission.progressDecision
pub(super) open spec fn progress_decision_spec(
    previous: Option<u64>, has_refusal_fields: bool, position: u64, floor: Option<u64>,
    generation: u64, basis: Option<(bool, u64)>,
) -> Option<u64> {
    if previous.is_none() && !has_refusal_fields && progress_floor_spec(floor) < position
        && (basis.is_none() || basis == Some((true, generation)))
    { Some(position) } else { None }
}

// lean-link: submit_order = RTDB.Transaction.Submission.recordedAt
pub(super) open spec fn position_matches_spec(decided: u64, cut: Option<u64>) -> bool {
    match cut { Some(at) => at == decided, None => false }
}

// lean-link: submit_order = RTDB.Transaction.Submission.terminalCut
pub(super) open spec fn terminal_consistent_spec(decided: Option<u64>, cut: Option<u64>) -> bool {
    match decided {
        None => true,
        Some(at) => position_matches_spec(at, cut),
    }
}

// lean-link: submit_order = RTDB.Transaction.Submission.canValidate
pub(super) open spec fn can_validate_spec(decided: Option<u64>) -> bool {
    match decided { None => true, Some(_) => false }
}

// lean-link: submit_order = RTDB.Transaction.Submission.exceptionalRefusal
pub(super) open spec fn exceptional_refusal_spec(generation_ended: bool, withdrawn: bool) -> bool {
    generation_ended || withdrawn
}

pub(super) open spec fn refusal_permitted_spec(recorded_here: bool, exceptional: bool) -> bool {
    recorded_here || exceptional
}

// lean-link: submit_order = RTDB.Transaction.Submission.recordedRefusal
pub(super) open spec fn recorded_refusal_spec(decided: u64, cut: Option<u64>, ended: bool, withdrawn: bool) -> bool {
    cut == Some(decided) || ended || withdrawn
}

// lean-link: submit_order = RTDB.Transaction.Submission.refusalFollows
pub(super) open spec fn refusal_follows_spec(
    announced: Option<u64>, cut: Option<u64>, definite: bool, ended: bool, withdrawn: bool,
) -> bool {
    match announced {
        None => true,
        Some(at) => definite && recorded_refusal_spec(at, cut, ended, withdrawn),
    }
}

// lean-link: submit_order = RTDB.Transaction.Submission.requiresStatusEvidence
pub(super) open spec fn requires_status_evidence_spec(position: Option<u64>) -> bool {
    match position { Some(_) => true, None => false }
}

// lean-link: submit_order = RTDB.Transaction.Submission.singleReply
pub(super) open spec fn single_reply_complete_spec(extra: bool) -> bool {
    !extra
}

// lean-link: submit_order = RTDB.Transaction.Submission.outsideLate
pub(super) open spec fn late_time_spec(upper: i64, assigned: i64) -> bool {
    upper <= assigned
}

// lean-link: submit_order = RTDB.Transaction.Submission.recordedCut
pub(super) open spec fn recorded_cut_spec(same_database: bool, position: u64, timed: bool, definite: bool, bound: bool) -> bool {
    same_database && position > 0 && timed && definite && bound
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == recorded_cut_spec(same_database, position, timed, definite, bound),
))]
pub(super) fn recorded_cut(same_database: bool, position: u64, timed: bool, definite: bool, bound: bool) -> bool {
    same_database && position > 0 && timed && definite && bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == progress_floor_spec(basis),
))]
pub(super) fn progress_floor(basis: Option<u64>) -> u64 {
    match basis { Some(at) => at, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == progress_header_spec(already_decided, has_refusal_fields),
))]
pub(super) fn progress_header(already_decided: bool, has_refusal_fields: bool) -> bool {
    !already_decided && !has_refusal_fields
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == same_generation_spec(same_incarnation, generation, basis),
))]
pub(super) fn same_generation(same_incarnation: bool, generation: u64, basis: u64) -> bool {
    same_incarnation && generation == basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == progress_advances_spec(position, floor),
))]
pub(super) fn progress_advances(position: u64, floor: u64) -> bool {
    position > floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decision_spec(header_ok, generation_ok, advances, position),
))]
pub(super) fn decision(header_ok: bool, generation_ok: bool, advances: bool, position: u64) -> Option<u64> {
    if header_ok && generation_ok && advances { Some(position) } else { None }
}

/// One progress notice before any terminal reply. A speculative basis
/// names both an incarnation and a generation, independently of the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == progress_decision_spec(previous, has_refusal_fields, position, floor, generation, basis),
))]
pub(super) fn progress_decision(
    previous: Option<u64>, has_refusal_fields: bool, position: u64, floor: Option<u64>,
    generation: u64, basis: Option<(bool, u64)>,
) -> Option<u64> {
    let generation_ok = match basis {
        None => true,
        Some((same, expected)) => same_generation(same, generation, expected),
    };
    decision(
        progress_header(previous.is_some(), has_refusal_fields),
        generation_ok,
        progress_advances(position, progress_floor(floor)),
        position,
    )
}

/// A body refusal must name the announced cut unless the generation ended
/// or the writer was withdrawn.
#[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures
    ok == recorded_refusal_spec(decided, cut, ended, withdrawn),
))]
pub(super) fn recorded_refusal(decided: u64, cut: Option<u64>, ended: bool, withdrawn: bool) -> bool {
    refusal_permitted(position_matches(decided, cut), exceptional_refusal(ended, withdrawn))
}

/// An exception to the cut check never excuses an uncertain effect after publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == refusal_follows_spec(announced, cut, definite, ended, withdrawn),
))]
pub(super) fn refusal_follows(
    announced: Option<u64>, cut: Option<u64>, definite: bool, ended: bool, withdrawn: bool,
) -> bool {
    let Some(position) = announced else { return true };
    definite && recorded_refusal(position, cut, ended, withdrawn)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == position_matches_spec(decided, cut),
))]
pub(super) fn position_matches(decided: u64, cut: Option<u64>) -> bool {
    match cut { Some(at) => at == decided, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == terminal_consistent_spec(decided, cut),
))]
pub(super) fn terminal_consistent(decided: Option<u64>, cut: Option<u64>) -> bool {
    match decided {
        None => true,
        Some(at) => position_matches(at, cut),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == can_validate_spec(decided),
))]
pub(super) fn can_validate(decided: Option<u64>) -> bool {
    match decided { None => true, Some(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == exceptional_refusal_spec(generation_ended, withdrawn),
))]
pub(super) fn exceptional_refusal(generation_ended: bool, withdrawn: bool) -> bool {
    generation_ended || withdrawn
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == refusal_permitted_spec(recorded_here, exceptional),
))]
pub(super) fn refusal_permitted(recorded_here: bool, exceptional: bool) -> bool {
    recorded_here || exceptional
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == requires_status_evidence_spec(position),
))]
pub(super) fn requires_status_evidence(position: Option<u64>) -> bool {
    match position { Some(_) => true, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == single_reply_complete_spec(extra),
))]
pub(super) fn single_reply_complete(extra: bool) -> bool {
    !extra
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == late_time_spec(upper, assigned),
))]
pub(super) fn late_time(upper: i64, assigned: i64) -> bool {
    upper <= assigned
}
