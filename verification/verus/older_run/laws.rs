//! What "nothing older is left" says of one key.

use crate::{contract::Law, older_run::*};
use vstd::prelude::*;

verus! {

/// A key that still stands is never among the segments that such a walk met. It lies below the start of the log or below a
/// segment through which the journal settled all.
proof fn a_standing_key_is_never_passed<E>(standing: u64)
    requires
        <OlderRun as Law<Ask, Told<E>, Result<bool, Refusal<E>>>>::meets((), Ok(false)),
        standing >= 1,
        !gone(standing),
    ensures
        exists|at: u64| at < standing && #[trigger] ends(at, false),
{
    let at = choose|at: u64| #[trigger] ends(at, false);
    assert(at < standing);
}

}
