//! Failure attribution, safe operation labels and removal diagnostics.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum FileEvidence {
    Aside,
    Again,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allowed(byte: u8) -> bool {
    97 <= byte <= 122 || byte == 95 || byte == 45
}

pub open spec fn label(bytes: Seq<u8>) -> bool {
    bytes.len() > 0 && forall|i: int| 0 <= i < bytes.len() ==> allowed(#[trigger] bytes[i])
}

pub open spec fn actionable(transient: bool, exhausted: bool, closed: bool) -> bool {
    !transient && !exhausted && !closed
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (allowed(byte)),
))]
pub(super) fn operation_byte(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || byte == b'_' || byte == b'-'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (label(bytes@)),
))]
pub(super) fn operation_label(bytes: &[u8]) -> bool {
    if bytes.is_empty() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < bytes@.len(),
            i <= bytes@.len(),
            forall|j: int| 0 <= j < i ==> allowed(#[trigger] bytes@[j]),
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if !operation_byte(bytes[i]) { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page,
))]
pub(super) fn page_number(page: usize) -> u64 {
    page as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unread > 0 && actionable(transient, exhausted, closed)),
))]
pub(super) fn can_blame(unread: usize, transient: bool, exhausted: bool, closed: bool) -> bool {
    unread > 0 && !transient && !exhausted && !closed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (files > 0 || stays_warm),
))]
pub(super) fn specific_refusal(files: usize, stays_warm: bool) -> bool {
    files > 0 || stays_warm
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Aside) <==> unjudged,
        (out is Again) <==> !unjudged,
))]
pub(super) const fn file_evidence(unjudged: bool) -> FileEvidence {
    if unjudged { FileEvidence::Aside } else { FileEvidence::Again }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unread || tables_refused),
))]
pub(super) fn unjudged_removal(unread: bool, tables_refused: bool) -> bool {
    unread || tables_refused
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if tables == 0 { None } else { Some(deadline) },
))]
pub(super) fn unread_details(tables: usize, deadline: Option<i64>) -> Option<Option<i64>> {
    if tables == 0 { None } else { Some(deadline) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (files != 0),
))]
pub(super) fn report_refusals(files: usize) -> bool {
    files != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if column is None { units } else { value },
))]
pub(super) fn unjudged_reason<C, T>(column: Option<C>, units: T, value: T) -> T {
    match column { None => units, Some(_) => value }
}

/// How far the physical removal of a database's closed units is behind its legal deadlines.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RemovalState {
    /// At the configured rate every rewrite ends in time, and at the measured rate one does not.
    Slow { measured: u64 },
    /// At the configured rate a rewrite ends too late. The rewrites run before every other job.
    Late,
    /// They ran first and still end too late, so the database's writes are refused. Its erases pass.
    WritesRefused,
    /// All that could be read is in time, and some table could not be read.
    Unread,
    /// The same after the database had refused its writes. It takes them again, but not those to the tables that were unread then.
    TablesRefused,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RemovalState {
    /// The throttle metric counts both database-wide and table-specific write refusals.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> (self is WritesRefused || self is TablesRefused),
    ))]
    pub(crate) fn throttled(self) -> bool {
        match self {
            Self::Slow { .. } | Self::Late | Self::Unread => false,
            Self::WritesRefused | Self::TablesRefused => true,
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn throttle_reports_both_scopes_of_refusal_but_no_projection() {
    assert!(RemovalState::WritesRefused.throttled());
    assert!(RemovalState::TablesRefused.throttled());
    assert!(!RemovalState::Unread.throttled());
    assert!(!RemovalState::Late.throttled());
    assert!(!RemovalState::Slow { measured: 1 }.throttled());
}
