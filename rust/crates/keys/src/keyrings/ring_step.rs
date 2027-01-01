//! What a keyring's slot in the key home says, and which ordinal may take a name.
//!
//! A keyring is destroyed when both regions hold its tombstone. A key home that gave no answer says neither that a keyring
//! is destroyed nor that there is none.
//! `verification/verus/ring_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::swap_answer::HomeRefusal;
use crate::key_state::KeyState;

/// What a caller that offered a new keyring uses.
#[derive(Clone, Copy)]
pub(super) enum Created {
    /// The offered one, which stands in both regions.
    Offered,
    /// The one that stood before it.
    Stored,
    Punctured,
    Missing,
}

/// `found` is what both regions agree on, and `won` says that the offer was the write that made the slot what it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Offered <==> found is Live && won,
        out is Stored <==> found is Live && !won,
        out is Punctured <==> found is Destroyed,
))]
pub(super) fn created(found: KeyState, won: bool) -> Created {
    match found {
        KeyState::Live => if won { Created::Offered } else { Created::Stored },
        KeyState::Destroyed => Created::Punctured,
        KeyState::Absent => Created::Missing,
    }
}

/// Only a live slot has bytes to compare and a revision that can become the next base.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Compared<T> {
    Live(bool, T),
    Retired,
    Absent,
}

/// What an answered change of a keyring came to.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Landed<T> {
    InStep,
    Other(T),
    Punctured,
    Missing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InStep <==> (held matches Compared::Live(true, _)),
        out is Punctured <==> held is Retired,
        out is Missing <==> held is Absent,
        held matches Compared::Live(false, latest) ==> out == Landed::Other(latest),
))]
pub(super) fn landed<T>(held: Compared<T>) -> Landed<T> {
    match held {
        Compared::Live(same, latest) => if same { Landed::InStep } else { Landed::Other(latest) },
        Compared::Retired => Landed::Punctured,
        Compared::Absent => Landed::Missing,
    }
}

#[cfg(test)]
#[test]
fn a_competing_revision_is_returned_intact_for_the_next_edit() {
    assert!(matches!(landed(Compared::Live(false, String::from("winner"))), Landed::Other(base) if base == "winner"));
    assert!(matches!(landed(Compared::Live(true, 7)), Landed::InStep));
    assert!(matches!(landed(Compared::<u64>::Retired), Landed::Punctured));
    assert!(matches!(landed(Compared::<u64>::Absent), Landed::Missing));
}

/// What a refusal of the key home says about the two copies of a keyring.
#[derive(Clone, Copy)]
pub(super) enum Copies {
    /// The serving region holds no such keyring.
    Absent,
    /// The two may differ, and a later look tells.
    Behind,
    /// The refusal goes to the caller.
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Absent <==> refusal is Missing,
        out is Behind <==> refusal is Busy || refusal is Unanswered,
))]
pub(super) fn copies(refusal: HomeRefusal) -> Copies {
    match refusal {
        HomeRefusal::Missing => Copies::Absent,
        HomeRefusal::Busy | HomeRefusal::Unanswered => Copies::Behind,
        HomeRefusal::Retired | HomeRefusal::Other => Copies::Refused,
    }
}

/// What a keyring does with a name for an ordinal that a publication sealed under.
#[derive(Clone, Copy)]
pub(super) enum Bind {
    /// The ordinal has this name.
    Keep,
    Name,
    /// Another object has the ordinal.
    Taken,
    /// The ordinal opens nothing more.
    Gone,
}

/// `held` is whether the name that the ordinal has is this one, `None` for an ordinal without a name. `gone` says that the
/// ordinal is punctured as a whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Name <==> held is None && !gone,
        out is Keep <==> held == Some(true),
        out is Taken <==> held == Some(false),
))]
pub(super) fn bind(held: Option<bool>, gone: bool) -> Bind {
    match held {
        Some(true) => Bind::Keep,
        Some(false) => Bind::Taken,
        None => if gone { Bind::Gone } else { Bind::Name },
    }
}

/// Whether an object opens no more once a withdrawal landed. `named` says that the keyring has its name, at ordinals that the
/// withdrawal all punctures, and `unnamed_go` that the withdrawal punctures every ordinal without a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named || unnamed_go)))]
pub(super) fn withdrawn(named: bool, unnamed_go: bool) -> bool { named || unnamed_go }

pub(super) enum Rejected { Gone, Taken }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(ordinal) <==> binding is Keep || binding is Name,
        out == Err(Rejected::Gone) <==> binding is Gone,
        out == Err(Rejected::Taken) <==> binding is Taken,
))]
pub(super) fn reservation(ordinal: u16, binding: Bind) -> Result<u16, Rejected> {
    match binding {
        Bind::Keep | Bind::Name => Ok(ordinal),
        Bind::Gone => Err(Rejected::Gone),
        Bind::Taken => Err(Rejected::Taken),
    }
}

/// Only the creator may retire the empty base. A competing live creation invalidates the inventory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(None) <==> held is Retired,
        out is Err <==> held is Absent || (held matches Compared::Live(false, _)),
        held matches Compared::Live(true, base) ==> out == Ok(Some(base)),
))]
pub(super) fn retirement_base<T>(held: Compared<T>) -> Result<Option<T>, ()> {
    match held {
        Compared::Retired => Ok(None),
        Compared::Live(true, base) => Ok(Some(base)),
        Compared::Absent | Compared::Live(false, _) => Err(()),
    }
}
