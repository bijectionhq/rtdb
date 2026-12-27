//! When a writer register is current for a member, what it may bind, and which orders it takes.
//!
//! `verification/verus/w31_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A register speaks for a member that is still leased, and only while the member carries the version it was given.
pub(super) open spec fn stands(leased: bool, same_version: bool) -> bool {
    leased && same_version
}

/// A leased member without a version takes the one register that has its stored stamp.
pub(super) open spec fn openable(same_stamp: Option<bool>, versioned: bool, leased: bool) -> bool {
    &&& same_stamp == Some(true)
    &&& !versioned
    &&& leased
}

/// The writer after `held` in the same database.
pub(super) open spec fn succeeds(same_database: bool, held: u64, next: u64) -> bool {
    same_database && next == held + 1
}

}

/// Whether a register is current for its member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(leased, same_version)))]
pub(super) fn is_current(leased: bool, same_version: bool) -> bool {
    leased && same_version
}

/// Whether an expiry publishes in the control turn that planned its page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_turn && live)))]
pub(super) fn in_planned_turn(same_turn: bool, live: bool) -> bool {
    same_turn && live
}

/// Whether an unopened register names the member that it is to be bound to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && !opened)))]
pub(super) fn may_bind(same_database: bool, opened: bool) -> bool {
    same_database && !opened
}

/// Whether a register opens a member. `same_stamp` compares it with the stamp that the member has, where it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> openable(same_stamp, versioned, leased)))]
pub(super) fn opens(same_stamp: Option<bool>, versioned: bool, leased: bool) -> bool {
    match same_stamp {
        Some(same) => same && !versioned && leased,
        None => false,
    }
}

/// Whether a head still takes orders of its writer. A sealed database takes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (current && !terminal)))]
pub(super) fn takes_orders(current: bool, terminal: bool) -> bool {
    current && !terminal
}

/// Whether a resumed register names the next writer of the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> succeeds(same_database, held, next)))]
pub(super) fn is_next_writer(same_database: bool, held: u64, next: u64) -> bool {
    same_database && held < next && next - held == 1
}
