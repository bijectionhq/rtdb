//! Which sections a root renders beside those of its roles, and in which order.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/iam` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A section that only the cell root renders.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellSection {
    ControlBreakGlass,
    Bucket,
    LogBucket,
    Issuer,
    MemberNode,
    MemberWorker,
    MemberFollower,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Where a section stands behind those of the roles.
pub(super) open spec fn place(section: CellSection) -> int {
    match section {
        CellSection::ControlBreakGlass => 0,
        CellSection::Bucket => 1,
        CellSection::LogBucket => 2,
        CellSection::Issuer => 3,
        CellSection::MemberNode => 4,
        CellSection::MemberWorker => 5,
        CellSection::MemberFollower => 6,
    }
}

pub(super) open spec fn resource_word(all_but: bool) -> Seq<char> {
    if all_but { "NotResource"@ } else { "Resource"@ }
}

}

/// The section at `at` behind those of the roles. A pool root has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> cell && at < 7,
    out matches Some(section) ==> place(section) == at,
))]
pub(super) fn cell_section(cell: bool, at: usize) -> Option<CellSection> {
    if !cell {
        return None;
    }
    match at {
        0 => Some(CellSection::ControlBreakGlass),
        1 => Some(CellSection::Bucket),
        2 => Some(CellSection::LogBucket),
        3 => Some(CellSection::Issuer),
        4 => Some(CellSection::MemberNode),
        5 => Some(CellSection::MemberWorker),
        6 => Some(CellSection::MemberFollower),
        _ => None,
    }
}

/// Whether the section of a role also gets the statements that only the control role of a cell has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cell && control))]
pub(super) fn takes_control(cell: bool, control: bool) -> bool {
    cell && control
}

/// The key under which a statement lists its resources. `all_but` says that it covers every resource but those.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == resource_word(all_but)))]
pub(super) fn resource_key(all_but: bool) -> &'static str {
    if all_but { "NotResource" } else { "Resource" }
}
