//! The access that a transaction opens with where its client declared none, and the writes that open one by themselves.
//!
//! `verification/verus/session_access` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Opens {
    ReadOnly,
    ReadWrite,
    /// Its first statement fixes it.
    Undeclared,
}

/// What a front end opens a transaction for that its client did not begin.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Lone {
    Reads,
    Writes,
    /// Statements that are not known yet.
    Unknown,
}

/// The access of a transaction that declares none. `read_only` is what the session set for its transactions. A pinned clock
/// writes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ReadOnly <==> clock_pinned || read_only == Some(true),
    out is ReadWrite <==> !clock_pinned && read_only == Some(false),
))]
pub(crate) fn opens(clock_pinned: bool, read_only: Option<bool>) -> Opens {
    match (clock_pinned, read_only) {
        (true, _) | (false, Some(true)) => Opens::ReadOnly,
        (false, Some(false)) => Opens::ReadWrite,
        (false, None) => Opens::Undeclared,
    }
}

/// The access of a transaction that its client did not begin, or `None` where it is for a write that the session does not
/// take. It never has more access than a BEGIN alone would give.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> work is Writes && (clock_pinned || read_only == Some(true)),
    work is Reads ==> out == Some(Opens::ReadOnly),
    work is Writes && out is Some ==> out == Some(Opens::ReadWrite),
    work is Unknown && (clock_pinned || read_only == Some(true)) ==> out == Some(Opens::ReadOnly),
    work is Unknown && !clock_pinned && read_only == Some(false) ==> out == Some(Opens::ReadWrite),
    work is Unknown && !clock_pinned && read_only is None ==> out == Some(Opens::Undeclared),
))]
pub(crate) fn lone_opens(work: Lone, clock_pinned: bool, read_only: Option<bool>) -> Option<Opens> {
    match (work, opens(clock_pinned, read_only)) {
        (Lone::Reads, _) => Some(Opens::ReadOnly),
        (Lone::Unknown, access) => Some(access),
        (Lone::Writes, Opens::ReadOnly) => None,
        (Lone::Writes, _) => Some(Opens::ReadWrite),
    }
}

/// Whether a transaction of this access takes a write, and commits one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(access is ReadOnly)))]
pub(crate) fn takes_writes(access: Opens) -> bool { !matches!(access, Opens::ReadOnly) }

#[cfg(test)]
#[test]
fn a_session_that_only_reads_opens_no_transaction_for_a_write() {
    for clock_pinned in [false, true] {
        assert_eq!(opens(clock_pinned, Some(true)), Opens::ReadOnly);
        assert_eq!(lone_opens(Lone::Writes, clock_pinned, Some(true)), None);
        assert_eq!(lone_opens(Lone::Unknown, clock_pinned, Some(true)), Some(Opens::ReadOnly));
        assert!(!takes_writes(opens(clock_pinned, Some(true))));
    }
    assert_eq!((opens(false, None), opens(false, Some(false)), opens(true, None)), (Opens::Undeclared, Opens::ReadWrite, Opens::ReadOnly));
    for read_only in [None, Some(false)] {
        assert_eq!(lone_opens(Lone::Writes, false, read_only), Some(Opens::ReadWrite));
        assert_eq!(lone_opens(Lone::Writes, true, read_only), None);
        assert_eq!(lone_opens(Lone::Reads, false, read_only), Some(Opens::ReadOnly));
    }
    assert_eq!(lone_opens(Lone::Unknown, false, None), Some(Opens::Undeclared));
}
