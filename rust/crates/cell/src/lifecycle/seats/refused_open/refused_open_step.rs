//! Which refused opens are told to an operator, when, and what ends the trouble that they belong to.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A refusal is told: one that lasts at once, and one that passes by itself after `within` of failing tries.
pub(super) open spec fn told(says: Says, lasted: Option<u128>, within: u128) -> bool {
    says is Lasting || (says is Passing && lasted is Some && lasted->0 >= within)
}

}

/// What a refused open says of its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Says {
    /// The database is meant to have no writer here: it ended, moved, is suspended or is quarantined. Or its newest root
    /// is damaged, which `Seats::report_damaged_root` tells.
    ToldElsewhere,
    /// Another try may open it: its head moves, something is busy, or something does not answer.
    Passing,
    /// The same database is refused again.
    Lasting,
}

/// What a roll leaves to do for its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterRoll {
    /// A fresh writer serves, which ends the trouble.
    Opened,
    /// No writer is left, as after a refused open.
    Refused,
    /// The writer serves on, or another node took over.
    Quiet,
}

/// What a refusal says. Some codes speak for themselves, by the first list that names one, and `kind` for every other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        elsewhere ==> out is ToldElsewhere,
        !elsewhere && lasts ==> out is Lasting,
        !elsewhere && !lasts && moved ==> out is Passing,
        !elsewhere && !lasts && !moved ==> out == kind,
))]
pub(super) fn says_of(elsewhere: bool, lasts: bool, moved: bool, kind: Says) -> Says {
    if elsewhere {
        Says::ToldElsewhere
    } else if lasts {
        Says::Lasting
    } else if moved {
        Says::Passing
    } else {
        kind
    }
}

/// Whether the tries at the database are timed, because another one may open it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> says is Passing))]
pub(super) fn may_pass(says: Says) -> bool {
    matches!(says, Says::Passing)
}

/// Whether a refused open is told. `lasted` is how long the tries fail, and none if they are not timed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told(says, lasted, within)))]
pub(super) fn is_told(says: Says, lasted: Option<u128>, within: u128) -> bool {
    match says {
        Says::ToldElsewhere => false,
        Says::Lasting => true,
        Says::Passing => match lasted {
            Some(lasted) => lasted >= within,
            None => false,
        },
    }
}

/// What a roll leaves to do. `held` says that the node still has a writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Opened <==> reseated,
        out is Refused <==> !reseated && refused && !held,
        out is Quiet <==> !reseated && (refused ==> held),
))]
pub(super) fn after_roll(reseated: bool, refused: bool, held: bool) -> AfterRoll {
    if reseated {
        AfterRoll::Opened
    } else if refused && !held {
        AfterRoll::Refused
    } else {
        AfterRoll::Quiet
    }
}

/// Whether the refusal of a declared loss is told beside its answer: it lasts, and has a series of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (says is Lasting && named)))]
pub(super) fn tells_loss(says: Says, named: bool) -> bool {
    matches!(says, Says::Lasting) && named
}

/// Whether what was told stays told when a database opens: it is of another one, or of a fork, which no open repairs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (same && !fork)))]
pub(super) fn stays_told(same: bool, fork: bool) -> bool {
    !same || fork
}

/// The whole minutes in `seconds`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 60 * out <= seconds, seconds < 60 * out + 60,
))]
pub(super) fn minutes(seconds: u64) -> u64 {
    seconds / 60
}

/// Whether the incident says not to declare a loss. One that is told only after a time names that time in its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lasted_minutes is None))]
pub(super) fn warns_of_loss(lasted_minutes: Option<u64>) -> bool {
    match lasted_minutes {
        Some(_) => false,
        None => true,
    }
}
