//! What a crash and a barrier leave of the publication of a simulated site.

use crate::simulation_step::{Publication, after_barrier, after_crash, creation, opening, owner, strikes};
use vstd::prelude::*;

verus! {

/// A crash gives the site to no other storage kind.
proof fn a_crash_keeps_the_owner<P>(held: Publication<P>)
    ensures owner(after_crash(held)) == owner(held),
{
}

/// What a crash leaves is settled: a second one changes nothing.
proof fn a_second_crash_changes_nothing<P>(held: Publication<P>)
    ensures after_crash(after_crash(held)) == after_crash(held), !(after_crash(held) is Uncertain),
{
}

/// Whatever became of its barrier, a publication keeps its kind, and only a held barrier survives a crash.
proof fn only_a_held_barrier_survives_a_crash<P>(kind: P, uncertain: Option<bool>)
    ensures
        owner(after_barrier(kind, uncertain)) == Some(kind),
        after_crash(after_barrier(kind, uncertain)) is Ready <==> uncertain is None,
{
}

/// No site is both created and opened.
fn a_site_is_created_or_opened<P>(held: &Publication<P>, own: bool, vacant: bool) {
    let made = creation(held, own, vacant);
    let opened = opening(held, own);
    assert(made is Occupied || opened is Absent);
}

/// A rate of zero never strikes, and one of a thousand always does.
fn the_ends_of_a_rate(draw: u32) {
    let never = strikes(draw, 0);
    let always = strikes(draw, 1_000);
    assert(!never && always);
}

}
