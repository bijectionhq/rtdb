//! What a rewind that is told as done leaves behind.

use crate::{contract::Law, show_run::*};
use vstd::prelude::*;

verus! {

/// Whoever hears that the restore is done finds a head whose receipt, opening and pack are stored under durable keys, and
/// timers for everything that came back.
proof fn a_shown_restore_rests_on_nothing_missing<E>(scoped: bool)
    requires
        <ShowRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets(scoped, Ok(())),
    ensures
        shown(), parked(), archived(), receipt_stored(), opening_stored(), keys_durable(), receipt_read(), stages_armed(),
{
}

}
