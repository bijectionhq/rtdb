//! A family member must answer the fixed ceiling and advance on either execution profile.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the reply says that the scan of the member goes on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Next {
    /// The member is read to its end.
    End,
    Further,
    /// The position that the page was asked from, or none that can be read.
    Stuck,
}

/// The reply of a member, as far as the scan judges it.
#[derive(Clone, Copy)]
pub struct Reply {
    pub of_member: bool,
    pub ceiling: u64,
    pub hits: usize,
    pub next: Next,
    /// Each hit is of the member and lies in the routes that were asked for.
    pub hits_fit: bool,
}

/// A fixed ceiling, bounded disclosure and exclusive progress on both profiles.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reply.of_member && (ceiling is None || ceiling->0 == reply.ceiling)
        && reply.hits <= limit && !(reply.next is Stuck) && reply.hits_fit),
))]
pub fn answers(reply: Reply, ceiling: Option<u64>, limit: usize) -> bool {
    let at_ceiling = match ceiling {
        None => true,
        Some(ceiling) => reply.ceiling == ceiling,
    };
    let goes_on = match reply.next {
        Next::End | Next::Further => true,
        Next::Stuck => false,
    };
    reply.of_member && at_ceiling && reply.hits <= limit && goes_on && reply.hits_fit
}

/// Every scan accounts for examined candidates, including rows hidden by a mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reply.of_member && (ceiling is None || ceiling->0 == reply.ceiling) && scanned <= rows
        && reply.hits <= scanned && reply.hits <= limit && !(reply.next is Stuck)
        && (rows == 0 ==> reply.next is End) && reply.hits_fit),
))]
pub fn routed(reply: Reply, ceiling: Option<u64>, scanned: u32, rows: u32, limit: usize) -> bool {
    answers(reply, ceiling, limit) && scanned <= rows && reply.hits as u64 <= scanned as u64
        && (rows != 0 || matches!(reply.next, Next::End))
}

/// The part of an asked budget that one page may spend.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if asked < most { asked } else { most })))]
pub fn page_budget(asked: u32, most: u32) -> u32 {
    if asked < most { asked } else { most }
}

/// The rows left after a member page. None is left to a page that read more than it was given.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> scanned <= rows,
    out matches Some(left) ==> left + scanned == rows,
))]
pub fn rows_left(rows: u32, scanned: u32) -> Option<u32> {
    if scanned <= rows { Some(rows - scanned) } else { None }
}

/// Whether a page may say that it is the last one: every member was read, and no budget ended first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (drained && visits > 0 && rows > 0)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.completed
pub fn completes(drained: bool, visits: u32, rows: u32) -> bool {
    drained && visits > 0 && rows > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn disclosing_a_hit_costs_a_candidate_and_finishing_requires_both_grants() {
    let reply = Reply { of_member: true, ceiling: 5, hits: 1, next: Next::End, hits_fit: true };
    assert!(!routed(reply, Some(5), 0, 3, 1));
    assert!(routed(reply, Some(5), 1, 3, 1));
    assert!(!completes(false, 1, 2));
    assert!(!completes(true, 0, 2));
    assert!(!completes(true, 1, 0));
    assert!(completes(true, 1, 2));
}
