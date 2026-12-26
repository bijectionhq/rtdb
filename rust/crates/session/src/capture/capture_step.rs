//! Which statement a held read stopped, and when its failure calls for a new transaction.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The held read and the work the session can still stop under the same lock.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Watched<H, W> {
    pub(super) held: H,
    /// Absent once a write is with its writer.
    pub(super) work: Option<W>,
    pub(super) stopped: bool,
}

/// Both a new watch and a handoff to the writer leave no statement to cancel.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.held == detached, out.work is None, !out.stopped,
))]
pub(super) fn cleared<H, W>(detached: H) -> Watched<H, W> {
    Watched { held: detached, work: None, stopped: false }
}

/// Replacing the read cannot cancel or restart the current statement.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(watched).held == held,
        final(watched).work == old(watched).work,
        final(watched).stopped == old(watched).stopped,
))]
pub(super) fn keep<H, W>(watched: &mut Watched<H, W>, held: H) {
    watched.held = held;
}

/// The new statement inherits the read, but only its own cancellation token.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(watched).held == old(watched).held,
        final(watched).work == Some(work),
        final(watched).stopped == stop_after(old(watched).stopped, Change::Begin),
        !final(watched).stopped,
))]
pub(super) fn begin<H, W>(watched: &mut Watched<H, W>, work: W) {
    watched.work = Some(work);
    watched.stopped = is_stopped(watched.stopped, Change::Begin);
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(super) enum Change {
    Begin,
    Stop { has_work: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: transaction_basis = RTDB.Query.ExplicitSession.watchStopped
pub(super) open spec fn stop_after(previous: bool, change: Change) -> bool {
    match change {
        Change::Begin => false,
        Change::Stop { has_work } => has_work || previous,
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.keptRefusal
pub(super) open spec fn kept_refusal(held_stop: Option<bool>) -> bool {
    held_stop == Some(true)
}
}

/// Beginning a statement clears its predecessor's stop.
/// A refusal only stops work that the watch still owns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == stop_after(previous, change),
    change is Begin ==> !out,
    change == (Change::Stop { has_work: false }) ==> out == previous,
    change == (Change::Stop { has_work: true }) ==> out,
))]
pub(super) fn is_stopped(previous: bool, change: Change) -> bool {
    match change {
        Change::Begin => false,
        Change::Stop { has_work } => previous || has_work,
    }
}

/// A renewed snapshot has no held stop to report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == kept_refusal(held_stop),
    out <==> held_stop == Some(true),
))]
pub(super) fn asks_anew(held_stop: Option<bool>) -> bool {
    match held_stop {
        Some(stopped) => stopped,
        None => false,
    }
}

#[cfg(test)]
#[test]
fn replacing_the_read_preserves_a_stop_until_the_next_statement() {
    let mut watch = cleared(1);
    begin(&mut watch, 31);
    watch.stopped = is_stopped(watch.stopped, Change::Stop { has_work: watch.work.is_some() });
    keep(&mut watch, 2);
    assert_eq!((watch.held, watch.work, watch.stopped), (2, Some(31), true));
    begin(&mut watch, 32);
    assert_eq!((watch.held, watch.work, watch.stopped), (2, Some(32), false));
}
