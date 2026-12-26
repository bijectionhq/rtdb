//! Composition laws for the decisions of the local writer, its installed submissions, settings and unit columns.

use crate::{decided_w29_step as decided, settings_w29_step as settings, writer_w29_step as writer};
use vstd::prelude::*;

verus! {

/// A later erase never lets the writer off a checkpoint that it owes.
proof fn a_later_erase_keeps_the_checkpoint_owed(newest: u64, later: u64, replaced: u64, settles: bool)
    requires
        newest <= later,
        writer::owes_replacement(Some(newest), replaced, settles),
    ensures writer::owes_replacement(Some(later), replaced, settles),
{
}

/// A checkpoint at the newest erase leaves only the erases that can still settle.
proof fn a_checkpoint_at_the_newest_erase_owes_only_what_settles(newest: u64, settles: bool)
    ensures writer::owes_replacement(Some(newest), newest, settles) == settles,
{
}

/// Installed decisions have times that only rise, whatever lies between two of them.
proof fn times_of_a_log_only_rise(first: i64, second: i64, third: i64)
    requires
        decided::follows(Some(first), second),
        decided::follows(Some(second), third),
    ensures
        decided::follows(Some(first), third),
        !decided::follows(Some(third), first),
{
}

/// A custody position reaches the host only from a decision that stamps no state, and unchanged.
proof fn a_residual_cover_is_the_one_that_was_bound(applied: bool, stamps: bool, cover: Option<u64>)
    ensures
        decided::residual(applied, stamps, cover) is Some ==> !stamps && decided::residual(applied, stamps, cover) == cover,
        decided::residual(true, false, cover) == cover,
{
}

/// A reset returns to the value that the session opened with, whatever was set in between.
proof fn a_reset_undoes_every_set<T>(opened: T, first: T, second: T)
    ensures
        settings::chosen(None, opened) == opened,
        settings::chosen(Some(second), settings::chosen(Some(first), opened)) == second,
{
}

/// A setting without a value stays without one only when none is given.
proof fn a_given_value_is_never_lost<T>(given: Option<T>, stands: Option<T>)
    ensures
        settings::chosen_or(given, stands) is None <==> given is None && stands is None,
        given is Some ==> settings::chosen_or(given, stands) == given,
{
}

/// The three answers to a Boolean of the access mode differ, so an unreadable text is never taken for `off`.
proof fn an_unreadable_mode_is_not_off<T>(on: T)
    ensures
        settings::default_of(None, on) is None,
        settings::default_of(Some(false), on) == Some(None::<T>),
        settings::default_of(Some(true), on) == Some(Some(on)),
{
}

}
