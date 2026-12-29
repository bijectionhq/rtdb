//! When an opened writer has its seat, and when it asks for it again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a writer does after a write of its seat that did not say that it landed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum After {
    /// The record names it.
    Seated,
    /// Nothing that the seat was judged over changed, so it asks again over the record as it is now.
    Again,
    /// Another fact stands in the record, which nobody judged for this seat.
    Moved,
    /// No read settled the write.
    Unsettled,
}

/// `named`: the record names this writer. `same`: what the seat was judged over still stands. `left` more writes are allowed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Seated <==> named,
        out is Again <==> (!named && same && left > 0),
        out is Moved <==> (!named && !same),
        out is Unsettled <==> (!named && same && left == 0),
))]
pub(super) fn after_write(named: bool, same: bool, left: u32) -> After {
    if named { After::Seated } else if !same { After::Moved } else if left > 0 { After::Again } else { After::Unsettled }
}

/// Whether a writer covers records of earlier writers above the newest root, as after a failover or a move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> root < found,
))]
pub(super) fn has_tail(root: u64, found: u64) -> bool {
    root < found
}

/// Whether the due of the next writer is armed. A database that could not be read may owe one, so it is armed then too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> owed == Some(false),
))]
pub(super) fn arms_next(owed: Option<bool>) -> bool {
    match owed {
        Some(owes) => owes,
        None => true,
    }
}

/// Whether this node owes a database its writer: the record names this node, and the database is served and not under quarantine.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (here && serving && !quarantined),
))]
pub(super) fn owes_seat(here: bool, serving: bool, quarantined: bool) -> bool {
    here && serving && !quarantined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= standing, out >= selected, out == standing || out == selected,
))]
pub(super) fn admission_floor(standing: u64, selected: u64) -> u64 {
    if standing >= selected { standing } else { selected }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !corrupted && !regressed,
))]
pub(super) fn quarantine_fault(corrupted: bool, regressed: bool) -> bool {
    corrupted || regressed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if left == 0 { 0int } else { left as int - 1 },
))]
pub(super) fn remaining_retries(left: u32) -> u32 {
    left.saturating_sub(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if tenure == Some(true) { writer } else { None },
))]
pub(super) fn held_answer<A>(tenure: Option<bool>, writer: Option<A>) -> Option<A> {
    match tenure { Some(true) => writer, Some(false) | None => None }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeatWrite {
    Serve,
    /// Completes the pending Resume.
    Resume,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Resume <==> resuming,
))]
pub(super) fn seat_write(resuming: bool) -> SeatWrite {
    if resuming { SeatWrite::Resume } else { SeatWrite::Serve }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_writer_asks_again_only_over_what_it_was_judged_over() {
        assert_eq!(after_write(true, false, 0), After::Seated, "a landed write counts whatever came after it");
        assert_eq!((after_write(false, true, 1), after_write(false, true, 0)), (After::Again, After::Unsettled));
        assert_eq!(after_write(false, false, 3), After::Moved);
    }
}

/// Only a settled ledger read can supply a refusal. Opening checks the ledgers again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match read { Ok(refusal) => refusal, Err(_) => None },
))]
pub(super) fn ledger_evidence<T, E>(read: Result<Option<T>, E>) -> Option<T> {
    match read {
        Ok(Some(reason)) => Some(reason),
        Ok(None) | Err(_) => None,
    }
}
