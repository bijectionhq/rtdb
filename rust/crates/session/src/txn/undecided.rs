//! What a commit does after an answer to its send that decided nothing.
//!
//! `verification/verus/transaction_basis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_value::outcome::turn_spec;
use rtdb_value::outcome::{Fate, Outcome, Standing, Turn};

/// Why the writer decided nothing, as far as the commit acts on it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// The writer compared the key and found another write decided under it.
    KeyTaken,
    /// An erase must go further first, and the caller waits for it.
    EraseHeld,
    Other,
}

/// What the commit does next.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Save the standing that a definite miss can restore, arming doubt before lookup can suspend.
#[cfg_attr(verus_keep_ghost, verus_spec(before => ensures
    before == *old(standing),
    *final(standing) == Standing::InDoubt,
))]
pub(super) fn begin_lookup(standing: &mut Standing) -> Standing {
    standing.mark_uncertain()
}

/// A miss discharges only the doubt introduced by this lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    *final(standing) == before,
))]
pub(super) fn lookup_missed(standing: &mut Standing, before: Standing) {
    *standing = before;
}

/// Apply the answer to the standing from before polling, not the temporary in-flight doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    *final(standing) == if *answer is UnknownFate { Standing::InDoubt } else { before },
))]
pub(super) fn answered_send<T, E>(standing: &mut Standing, before: Standing, answer: &Outcome<T, E>) {
    *standing = before.after(answer);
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
