//! Composition laws for the decisions used by the six production callers.

use crate::{
    asked_passes_step::{self as asked, Asked}, family_step::{self as family, Moment}, reservation_limits_step as limits,
    served_watch_step as served, taint_step as taint,
};
use vstd::prelude::*;

verus! {

/// A turn that got a sequence is one that a reader takes, whatever came before it.
proof fn a_turn_is_always_readable(before: u64)
    ensures family::following(before) matches Some(sequence) ==> family::published(sequence) && sequence > before,
{
}

/// Two turns in a row never carry one sequence, also around the last number.
proof fn no_sequence_is_used_twice(before: u64)
    ensures
        family::following(before) matches Some(next) ==> family::following(next) != Some(next)
            && family::following(next) != Some(before),
{
}

/// An owner that is certain again has either opened its directory or landed a turn.
proof fn only_a_known_image_ends_a_doubt(moment: Moment)
    ensures !family::uncertain(moment) <==> moment is Opened || moment is Landed,
{
}

/// A whole turn without a database is written as the membership alone, and its reader then needs no key.
proof fn a_family_without_a_member_reads_back(members: usize, keys: usize, known: usize)
    requires family::whole(members, keys, known), family::form(keys) is Directory,
    ensures family::whole(0, 0, known), members == 0,
{
}

/// What an erase owes over several findings is one entry: the first that it owed.
proof fn an_erase_owes_one_entry<T>(owed: Option<T>, one: T, other: T)
    ensures
        taint::entry(Some(taint::entry(owed, one)), other) == taint::entry(owed, one),
{
}

/// An erase of a subject keeps its rows when its versions and units join the entry.
proof fn an_erase_of_a_subject_keeps_its_rows<T>(subjects: usize, rows: T, empty: T)
    ensures
        subjects > 0 ==> taint::entry(taint::owing(subjects, rows), empty) == rows,
        subjects == 0 ==> taint::entry(taint::owing(subjects, rows), empty) == empty,
{
}

/// Different works exclude each other only where both run catalog jobs.
proof fn only_catalog_jobs_share_a_slot(one: Asked, other: Asked)
    requires one != other,
    ensures asked::slot(one) == asked::slot(other) <==> asked::runs_jobs(one) && asked::runs_jobs(other),
{
}

/// A forgotten failure is not remembered again as time goes on.
proof fn a_forgotten_failure_stays_forgotten(age: u128, later: u128, limit: u128)
    requires age <= later, !asked::kept(Some(age), limit),
    ensures !asked::kept(Some(later), limit), asked::kept(None, limit),
{
}

/// Once the operator knows a break, nobody is told of it again, and the node may say how long it lasts.
proof fn a_known_break_is_told_once(number: u64, lasted: u128, after: u128)
    ensures
        served::knows(Some((number, true)), number),
        !served::owes(lasted, after, served::knows(Some((number, true)), number)),
        served::telling(served::knows(Some((number, true)), number), number, lasted) == Some((number, lasted)),
{
}

/// A new break is news again, also where an operator knew the one before.
proof fn a_new_break_is_told_again(before: u64, number: u64, told: bool, lasted: u128, after: u128)
    requires before != number, lasted >= after,
    ensures served::owes(lasted, after, served::knows(Some((before, told)), number)),
{
}

/// Only a database born with a dedicated ordering has limits to stay within, and they are those of its birth.
proof fn limits_come_from_the_birth_alone<T>(birth: Option<Option<T>>)
    ensures
        limits::ceiling(limits::provision(birth)) is Some <==> birth matches Some(Some(_)),
        birth matches Some(Some(born)) ==> limits::ceiling(limits::provision(birth)) == Some(born),
{
}

/// An edit goes through only for a routed database and within its birth.
proof fn an_edit_needs_a_route_and_room(routed: bool, permitted: bool)
    ensures limits::fault(routed, permitted) is None <==> routed && permitted,
{
}

}
