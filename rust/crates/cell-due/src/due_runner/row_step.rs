//! What the fire of a row deadline does, and which copies of a deadline go.
//!
//! The head names the deadlines that a database owes. A pool keeps a timer for each armed one, and an entry for each fired one
//! that nobody has claimed yet. So a copy goes only if the head does not name it. `verification/verus/due_row` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a timer that was listed before the head was read goes. `readable`: its payload was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (readable && !named)))]
pub(crate) fn timer_goes(readable: bool, named: bool) -> bool { readable && !named }

/// Whether a fired entry goes. The head names it as `pending`, or names the event as `armed`: a fire writes its entry before the
/// head that publishes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!pending && !armed)))]
pub(crate) fn entry_goes(pending: bool, armed: bool) -> bool { !pending && !armed }

/// Whether the timer of a database whose head is in another pool ends here. `routed` says whether the route names the pool of the
/// head, and `None` that there is no route. Until it does, an arm can still reach this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (routed == Some(true))))]
pub(crate) fn ends_with_the_move(routed: Option<bool>) -> bool {
    match routed {
        Some(named) => named,
        None => false,
    }
}

/// Whether a fire comes before its deadline. `now` is the lower bound of the time that the keepers witnessed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < at)))]
pub(crate) fn is_early(now: i64, at: i64) -> bool { now < at }

/// Whether what a move staged in its destination is given back. `staged`: every write succeeded. `selected`: the head still
/// selects the move after the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(staged && selected)))]
pub(crate) fn is_given_back(staged: bool, selected: bool) -> bool { !staged || !selected }

/// What tells the copies of one pool that may go.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Clearing {
    /// The head is in another pool or ended, so every listed copy goes.
    All,
    /// What the head does not name goes. A selected move holds the head still.
    Unnamed,
    /// As `Unnamed`, once the head moved: a publication can have armed what the head does not name yet.
    UnnamedAfterMove,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is All <==> (elsewhere || ended),
        out is Unnamed <==> (!elsewhere && !ended && selected),
        out is UnnamedAfterMove <==> (!elsewhere && !ended && !selected),
))]
pub(crate) fn clearing(elsewhere: bool, ended: bool, selected: bool) -> Clearing {
    if elsewhere || ended {
        Clearing::All
    } else if selected {
        Clearing::Unnamed
    } else {
        Clearing::UnnamedAfterMove
    }
}

#[test]
fn a_named_copy_stays_and_an_early_deadline_does_not_fire() {
    assert!(timer_goes(true, false) && !timer_goes(true, true) && !timer_goes(false, false));
    assert!(entry_goes(false, false) && !entry_goes(true, false) && !entry_goes(false, true));
    assert!(is_early(4, 5) && !is_early(5, 5));
    assert_eq!([None, Some(false), Some(true)].map(ends_with_the_move), [false, false, true]);
    assert!(!is_given_back(true, true) && is_given_back(true, false) && is_given_back(false, true));
    assert_eq!([clearing(true, false, true), clearing(false, false, true), clearing(false, false, false)],
        [Clearing::All, Clearing::Unnamed, Clearing::UnnamedAfterMove]);
}
