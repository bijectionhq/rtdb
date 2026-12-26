//! Which predicate a scan may test before it gathers its rows, and what the test costs.
//!
//! A predicate is pushed down whole where it folds a range or where no value makes it fail.
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One term of a predicate, as far as the two questions tell terms apart.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Term {
    /// A conjunction or an order comparison.
    Ranges,
    /// A column, a literal or a parameter. `total`: no value of its type makes a comparison fail.
    Operand { typed: bool, total: bool },
    /// An equality, a disjunction, a negation or a test for null.
    Decides,
    Other,
}

/// What the terms seen so far leave of the two reasons to push a predicate down.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Pushable {
    /// Every term belongs to a range.
    pub(super) ranged: bool,
    /// No term can fail.
    pub(super) total: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn in_range(term: Term) -> bool {
    match term {
        Term::Ranges => true,
        Term::Operand { typed, total } => typed,
        Term::Decides => false,
        Term::Other => false,
    }
}

pub(super) open spec fn cannot_fail(term: Term) -> bool {
    match term {
        Term::Ranges => true,
        Term::Operand { typed, total } => total,
        Term::Decides => true,
        Term::Other => false,
    }
}

}

/// Before any term is seen. Only a comparison can be a range, and only where the caller takes ranges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.ranged == (takes_ranges && comparison), out.total))]
pub(super) fn unseen(takes_ranges: bool, comparison: bool) -> Pushable {
    Pushable { ranged: takes_ranges && comparison, total: true }
}

/// A reason that one term takes away does not come back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.ranged == (held.ranged && in_range(term)),
        out.total == (held.total && cannot_fail(term)),
))]
pub(super) fn after(held: Pushable, term: Term) -> Pushable {
    match term {
        Term::Ranges => held,
        Term::Operand { typed, total } => Pushable { ranged: held.ranged && typed, total: held.total && total },
        Term::Decides => Pushable { ranged: false, total: held.total },
        Term::Other => Pushable { ranged: false, total: false },
    }
}

/// Whether there is any reason to push the predicate down. `text`: a text index can answer a part of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held.ranged || held.total || text))]
pub(super) fn may_push(held: Pushable, text: bool) -> bool {
    held.ranged || held.total || text
}

/// Whether the predicate reads some columns and leaves others, whose cells a dropped row then never costs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < referenced && referenced < columns))]
pub(super) fn narrows(referenced: usize, columns: usize) -> bool {
    referenced > 0 && referenced < columns
}

/// Whether the columns that were found can be tested: all that the predicate reads, and outside of a range only total ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == referenced && (ranged || total_columns)))]
pub(super) fn is_testable(found: usize, referenced: usize, ranged: bool, total_columns: bool) -> bool {
    found == referenced && (ranged || total_columns)
}

/// The bytes that a filter holds, or none where they cannot be counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == schema + compiled + expression + own,
        out is None <==> schema + compiled + expression + own > usize::MAX,
))]
pub(super) fn filter_bytes(schema: usize, compiled: usize, expression: usize, own: usize) -> Option<usize> {
    if compiled > usize::MAX - schema {
        return None;
    }
    let bound = schema + compiled;
    if expression > usize::MAX - bound {
        return None;
    }
    let read = bound + expression;
    if own > usize::MAX - read {
        return None;
    }
    Some(read + own)
}

/// Whether a scan without memory for its filter goes on without one. A range was promised, so its refusal is told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !ranged && exhausted))]
pub(super) fn goes_unfiltered(ranged: bool, exhausted: bool) -> bool {
    !ranged && exhausted
}

/// Whether an instant is of the one type whose comparisons cannot fail: microseconds in UTC.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> micros && utc))]
pub(super) fn is_total_instant(micros: bool, utc: bool) -> bool {
    micros && utc
}

/// The bytes of so many files and one more. A size below zero counts for nothing, and the sum stays at its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        size <= 0 ==> out == total,
        size > 0 && total + size <= u64::MAX ==> out == total + size,
        size > 0 && total + size > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn with_file(total: u64, size: i64) -> u64 {
    if size <= 0 {
        return total;
    }
    let size = size as u64;
    if size > u64::MAX - total { u64::MAX } else { total + size }
}

/// Whether a bound of a temporal filter names no time, so that its default stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> null || undefined))]
pub(super) fn is_open_bound(null: bool, undefined: bool) -> bool {
    null || undefined
}
