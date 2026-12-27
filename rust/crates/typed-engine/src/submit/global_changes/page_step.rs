//! Which selections a subscription to named globals may ask for, and what the cursor of one meets.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::resume::{Resume, resume};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a cursor cannot go on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal {
    Reopened,
    Retired,
    Ahead,
}

/// What a page does. Positions are those of the cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Plan {
    /// A new subscription starts at the head and is told nothing older.
    Head,
    Read(u64),
    Refuse(Refusal, u64),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn judgement(same_incarnation: bool, after: u64, floor: u64, head: u64) -> Option<Refusal> {
    if !same_incarnation { Some(Refusal::Reopened) }
        else if after < floor { Some(Refusal::Retired) }
        else if head < after { Some(Refusal::Ahead) }
        else { None }
}

pub(super) open spec fn planned(cursor: Option<(bool, u64)>, floor: u64, head: u64) -> Plan {
    match cursor {
        None => Plan::Head,
        Some((same_incarnation, after)) => match judgement(same_incarnation, after, floor, head) {
            None => Plan::Read(after),
            Some(refusal) => Plan::Refuse(refusal, after),
        },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (1 <= count <= most)))]
pub(super) fn count_valid(count: usize, most: usize) -> bool {
    1 <= count && count <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (0 < length <= most)))]
pub(super) fn key_valid(length: usize, most: usize) -> bool {
    length != 0 && length <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (1 <= count <= most && every_key)))]
pub(super) fn selection_valid(count: usize, most: usize, every_key: bool) -> bool {
    count_valid(count, most) && every_key
}

/// How many versions to read of one key: one more than a page has positions, which shows whether the page is the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires per_page < usize::MAX,
    ensures out == per_page + 1,
))]
pub(super) fn versions_read(per_page: usize) -> usize {
    per_page + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match met {
    Resume::Reads => None,
    Resume::Reopened => Some(Refusal::Reopened),
    Resume::Retired => Some(Refusal::Retired),
    Resume::Ahead => Some(Refusal::Ahead),
}))]
pub(super) fn refusal(met: Resume) -> Option<Refusal> {
    match met {
        Resume::Reads => None,
        Resume::Reopened => Some(Refusal::Reopened),
        Resume::Retired => Some(Refusal::Retired),
        Resume::Ahead => Some(Refusal::Ahead),
    }
}

/// Only a cursor below the floor is told both positions: a client can compare them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> refusal is Retired))]
pub(super) fn tells_positions(refusal: Refusal) -> bool {
    match refusal {
        Refusal::Retired => true,
        Refusal::Reopened | Refusal::Ahead => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judgement(same_incarnation, after, floor, head)))]
pub(super) fn judged(same_incarnation: bool, after: u64, floor: u64, head: u64) -> Option<Refusal> {
    refusal(resume(same_incarnation, after, floor, head))
}

/// `cursor` says whether it is of the incarnation that is read, and its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == planned(cursor, floor, head)))]
pub(super) fn plan(cursor: Option<(bool, u64)>, floor: u64, head: u64) -> Plan {
    match cursor {
        None => Plan::Head,
        Some((same_incarnation, after)) => match judged(same_incarnation, after, floor, head) {
            None => Plan::Read(after),
            Some(refusal) => Plan::Refuse(refusal, after),
        },
    }
}
