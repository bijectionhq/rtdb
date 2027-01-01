//! Which sections a root renders beside those of its roles, and in which order.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/iam` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A section that only the cell root renders.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum SectionBody<P> { BreakGlass, Bucket, LogBucket, Issuer, Member(P) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match section {
    CellSection::ControlBreakGlass => out.0@ == "control_break_glass"@ && out.1 is BreakGlass,
    CellSection::Bucket => out.0@ == "bucket"@ && out.1 is Bucket,
    CellSection::LogBucket => out.0@ == "log_bucket"@ && out.1 is LogBucket,
    CellSection::Issuer => out.0@ == "issuer"@ && out.1 is Issuer,
    CellSection::MemberNode => out.0@ == "member_node"@ && out.1 == SectionBody::Member(node),
    CellSection::MemberWorker => out.0@ == "member_worker"@ && out.1 == SectionBody::Member(worker),
    CellSection::MemberFollower => out.0@ == "member_follower"@ && out.1 == SectionBody::Member(follower),
}))]
pub(super) fn section_body<P>(section: CellSection, node: P, worker: P, follower: P) -> (&'static str, SectionBody<P>) {
    match section {
        CellSection::ControlBreakGlass => ("control_break_glass", SectionBody::BreakGlass),
        CellSection::Bucket => ("bucket", SectionBody::Bucket),
        CellSection::LogBucket => ("log_bucket", SectionBody::LogBucket),
        CellSection::Issuer => ("issuer", SectionBody::Issuer),
        CellSection::MemberNode => ("member_node", SectionBody::Member(node)),
        CellSection::MemberWorker => ("member_worker", SectionBody::Member(worker)),
        CellSection::MemberFollower => ("member_follower", SectionBody::Member(follower)),
    }
}
