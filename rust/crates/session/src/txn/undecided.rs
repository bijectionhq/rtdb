//! What a commit does after an answer to its send that decided nothing.
//!
//! `verification/verus/transaction_basis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_value::outcome::turn_spec;
use rtdb_value::outcome::{Fate, Turn};

/// Why the writer decided nothing, as far as the commit acts on it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Cause {
    /// The writer compared the key and found another write decided under it.
    KeyTaken,
    /// An erase must go further first, and the caller waits for it.
    EraseHeld,
    Other,
}

/// What the commit does next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Next {
    /// Answers with the decision of the write that holds the key.
    TakenKey,
    /// Ends with the reason.
    Stop,
    /// Sends the write again after a wait. The answered send did nothing.
    Again,
    /// Sends the write again after a wait. The answered send may have applied, and the key is in doubt from here on.
    InDoubt,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn follows(fate: Fate, cause: Cause) -> Next {
    if fate is Refused && cause is KeyTaken {
        Next::TakenKey
    } else if fate is Transient && cause is EraseHeld {
        Next::Stop
    } else {
        match turn_spec(fate) {
            Turn::Stop => Next::Stop,
            Turn::Again => Next::Again,
            Turn::SameKey => Next::InDoubt,
        }
    }
}

}

/// Only a definite refusal attests a taken key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == follows(fate, cause)))]
pub(crate) fn after_undecided(fate: Fate, cause: Cause) -> Next {
    match (fate, cause) {
        (Fate::Refused, Cause::KeyTaken) => Next::TakenKey,
        (Fate::Transient, Cause::EraseHeld) => Next::Stop,
        _ => match fate.turn() {
            Turn::Stop => Next::Stop,
            Turn::Again => Next::Again,
            Turn::SameKey => Next::InDoubt,
        },
    }
}

#[cfg(test)]
#[test]
fn only_a_definite_refusal_attests_a_taken_key() {
    use rtdb_value::outcome::Recourse;

    let resend = Fate::Unknown { recourse: Recourse::SameKey };
    assert_eq!(after_undecided(Fate::Refused, Cause::KeyTaken), Next::TakenKey);
    assert_eq!(after_undecided(resend, Cause::KeyTaken), Next::InDoubt);
    assert_eq!(after_undecided(Fate::Unknown { recourse: Recourse::Resolve }, Cause::KeyTaken), Next::Stop);
    assert_eq!(after_undecided(Fate::Transient, Cause::EraseHeld), Next::Stop);
    assert_eq!(after_undecided(resend, Cause::EraseHeld), Next::InDoubt);
    assert_eq!(after_undecided(Fate::Transient, Cause::Other), Next::Again);
}
