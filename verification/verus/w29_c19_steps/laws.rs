//! Session settings and their admission bounds.

use crate::settings_w29_step as settings;
use vstd::prelude::*;

verus! {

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
