//! What a restore that is told as ended leaves behind.

use crate::{contract::Law, settle_run::*};
use vstd::prelude::*;

verus! {

/// Whoever hears that a restore has ended finds a decided head, and a restored one has its timers.
proof fn an_ended_restore_has_its_timers<E>(job: Job)
    requires <SettleRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets(job, Ok(())),
    ensures decided(false) || nothing_pending() || decided(true) && in_step(),
{
}

/// A new restore replaced the parked head that its order was judged on, under the suspension that the order names, and that
/// head held no commit that the order did not see. The fork that keeps the undone state has every one of them.
proof fn a_new_restore_replaces_the_judged_head<E>(expected: u64, ends: bool, timed: bool, kept: Option<u64>)
    requires
        <SettleRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets(Job::New { expected, ends, timed, kept }, Ok(())),
    ensures
        head_is(expected, true), standing_is(true, ends), covered(), copied(kept),
{
}

}
