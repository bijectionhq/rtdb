use crate::changes::{
    Basis, GroupAdmission, Refusal, admit_window, expected_visibility, expected_window,
    group_visible,
};
use vstd::prelude::*;

verus! {

pub open spec fn changes(
    trimmed: u64, floor: u64, entries: u64, after: u64, through: u64, seen: u64,
) -> nat {
    if after < trimmed || after < floor {
        1
    } else if through < after || seen < through {
        2
    } else if entries as int != seen as int - trimmed as int {
        3
    } else {
        0
    }
}

pub proof fn changes_projects_window(
    trimmed: u64, floor: u64, entries: u64, after: u64, through: u64, seen: u64,
)
    ensures changes(trimmed, floor, entries, after, through, seen) ==
        match expected_window(trimmed, floor, entries, after, through, seen) {
            Ok(_) => 0nat,
            Err(Refusal::CursorExpired) => 1nat,
            Err(Refusal::Regressed) => 2nat,
            Err(Refusal::IncompleteHistory) => 3nat,
            Err(_) => 4nat,
        },
{}

pub open spec fn changes_erasure_masks(
    at_position: u64, seen: u64, erasure: Option<u64>, visible: bool, withheld: bool,
) -> bool {
    visible && !withheld
        && (erasure matches Some(position) && at_position < position && position <= seen)
}

pub proof fn erasure_mask_projects(
    cut: u64, seen: u64, at: u64, erasure: Option<u64>, visible: bool, withheld: bool,
)
    ensures changes_erasure_masks(at, seen, erasure, visible, withheld) ==
        (visible && !withheld && expected_visibility(Basis { cut, seen }, at,
            GroupAdmission { visible, withheld, latest_erasure: erasure }) == Ok(false)),
{}

pub fn group_inside_the_latest_erasure_is_masked(
    cut: u64, seen: u64, at: u64, erasure: u64,
)
    requires at <= cut < erasure <= seen,
{
    let decision = group_visible(
        Basis { cut, seen }, at,
        GroupAdmission { visible: true, withheld: false, latest_erasure: Some(erasure) },
    );
    assert(decision == Ok(false));
}

pub fn group_before_an_applied_erasure_is_elided(
    cut: u64, seen: u64, at: u64, erasure: u64,
)
    requires at < erasure <= cut <= seen,
{
    let decision = group_visible(
        Basis { cut, seen }, at,
        GroupAdmission { visible: true, withheld: false, latest_erasure: Some(erasure) },
    );
    assert(decision == Ok(false));
}

pub fn a_group_at_or_after_an_admitted_erase_remains_visible(cut: u64, seen: u64, at: u64, erasure: u64)
    requires erasure <= at <= cut <= seen,
{
    let decision = group_visible(
        Basis { cut, seen }, at,
        GroupAdmission { visible: true, withheld: false, latest_erasure: Some(erasure) },
    );
    assert(decision == Ok(true));
}

pub fn an_erase_beyond_the_observed_head_cannot_mask(cut: u64, seen: u64, at: u64, erasure: u64)
    requires at <= cut <= seen < erasure,
{
    let decision = group_visible(
        Basis { cut, seen }, at,
        GroupAdmission { visible: true, withheld: false, latest_erasure: Some(erasure) },
    );
    assert(decision == Ok(true));
}

pub fn admission_needs_every_position_through_the_observed_head(
    trimmed: u64, floor: u64, entries: u64, after: u64, through: u64, seen: u64,
) {
    let candidate = admit_window(trimmed, floor, entries, after, through, seen);
    assert(candidate matches Ok(basis) ==>
        trimmed <= after <= through <= seen && floor <= after &&
        entries == seen - trimmed && basis.cut == through && basis.seen == seen);
}

}
