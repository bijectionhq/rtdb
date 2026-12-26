//! Which failures belong to a row.
//!
//! A failure of a row counts only where the answer needs the value: a conjunct that is false, or another row of a join, can
//! let it go. A failure that says that the query cannot go on leaves at once. The kind of a failure cannot say that it is of a
//! row, because a value that is refused and a batch that is broken are both `Incorrect`; `row_codes.rs` lists the codes that
//! are. This rule rules out what no list can let go. `verification/verus/row_failure` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::error::{IncorrectKind, Kind, LimitKind};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a failure of the kind `kind` can say that an expression has no value for a row, and nothing of the query.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // Every value that a function or a cast refuses is of its row, and so is a form that it does not support.
    kind is Unsupported ==> out,
    kind matches Kind::Incorrect(why) ==> out == (why != IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)),
    // Memory, a cancelled query, a read that failed, a right that is missing and a broken invariant stop the query.
    out ==> kind is Incorrect || kind is Unsupported,
))]
pub(crate) fn can_be_of_a_row(kind: &Kind) -> bool {
    match kind {
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)) => false,
        Kind::Incorrect(_) | Kind::Unsupported(_) => true,
        Kind::NotFound(_) | Kind::Forbidden(_) | Kind::Conflict(_) | Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_)
        | Kind::Fault(_) | Kind::Route(_) => false,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Scope { Row, Statement }

/// Listing a code cannot make memory exhaustion or a statement failure suppressible.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Row) <==> (listed && (kind is Unsupported ||
        (kind matches Kind::Incorrect(why) && why != IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)))),
))]
pub(crate) fn scope(kind: &Kind, listed: bool) -> Scope {
    if listed && can_be_of_a_row(kind) { Scope::Row } else { Scope::Statement }
}

/// Only an inner error can be discarded by a later predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    scope is Row ==> out == Ok::<Result<T, E>, E>(Err::<T, E>(failure)),
    scope is Statement ==> out == Err::<Result<T, E>, E>(failure),
))]
pub(crate) fn place_failure<T, E>(scope: Scope, failure: E) -> Result<Result<T, E>, E> {
    match scope {
        Scope::Row => Ok(Err(failure)),
        Scope::Statement => Err(failure),
    }
}
