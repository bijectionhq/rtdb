//! What is told to whoever gives a restore up.

use crate::{contract::Law, give_up_run::*};
use vstd::prelude::*;

verus! {

/// A restore that was given up has its word under its key, where its receipt would stand, and hides no head.
proof fn a_restore_given_up_stays_so<E>(hidden: bool)
    requires
        <GiveUpRun as Law<Ask, Told<E>, Result<bool, Refusal<E>>>>::meets(hidden, Ok(true)),
    ensures
        worded(), hidden ==> released(),
{
}

}
