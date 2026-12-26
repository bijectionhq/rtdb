//! Whether a worker builds for a writer, by what the pool's membership says of it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a worker builds nothing for a writer.
pub(super) enum Refused<E> {
    /// The pool holds no live entry of it.
    Unheld,
    /// Its entry could not be read.
    Unread(E),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn admits<E>(read: Result<bool, E>) -> bool {
    match read {
        Ok(live) => live,
        Err(_) => false,
    }
}
}

/// Only an entry that was read and is live admits its writer. A read that failed admits nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) <==> admits(read),
        (read is Err) ==> out == Err::<(), Refused<E>>(Refused::Unread(read->Err_0)),
        read == Ok::<bool, E>(false) ==> out == Err::<(), Refused<E>>(Refused::Unheld),
))]
pub(super) fn admitted<E>(read: Result<bool, E>) -> Result<(), Refused<E>> {
    match read {
        Ok(true) => Ok(()),
        Ok(false) => Err(Refused::Unheld),
        Err(error) => Err(Refused::Unread(error)),
    }
}
