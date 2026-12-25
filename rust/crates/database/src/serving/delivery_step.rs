//! Whether an answer may still leave under the admission that it was read with.
//!
//! `verification/verus/answer_delivery` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why an answer may no longer leave.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Withheld<E> {
    /// The caller lost its access or its authority, which says so itself.
    Refused(E),
    Interrupted,
    /// The name no longer has the attachment that the answer was read from.
    Replaced,
}

/// The caller hears of its own lost right before anything about the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> access is Ok && authority is Ok && !interrupted && current,
        access matches Err(error) ==> out == Err::<(), _>(Withheld::Refused(error)),
        access is Ok && authority is Err ==> out == Err::<(), _>(Withheld::Refused(authority->Err_0)),
        out matches Err(Withheld::Refused(_)) ==> access is Err || authority is Err,
        out == Err::<(), Withheld<E>>(Withheld::Replaced) ==> !current,
))]
pub fn may_leave<E>(access: Result<(), E>, authority: Result<(), E>, interrupted: bool, current: bool) -> Result<(), Withheld<E>> {
    match (access, authority) {
        (Err(error), _) => Err(Withheld::Refused(error)),
        (Ok(()), Err(error)) => Err(Withheld::Refused(error)),
        (Ok(()), Ok(())) => {
            if interrupted {
                Err(Withheld::Interrupted)
            } else if !current {
                Err(Withheld::Replaced)
            } else {
                Ok(())
            }
        }
    }
}
