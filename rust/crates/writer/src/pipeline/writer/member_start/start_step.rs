//! Which evidence an unkeyed reaction needs before it can advance its host's cursor.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_wake
pub(super) enum Start {
    OwnCursor,
    OwesEarlier(u64),
    CheckAfter(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.quietCheckpoint
pub(super) open spec fn quiet_checkpoint_spec<R, E>(root: R, occupied: Result<bool, E>) -> Result<Option<R>, E> {
    match occupied {
        Err(reason) => Err(reason),
        Ok(pending) => if pending { Ok(None) } else { Ok(Some(root)) },
    }
}

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.priorProgress
pub(super) open spec fn prior_progress_spec<T, E>(progress: Result<Option<T>, E>, initial: T) -> Result<T, E> {
    match progress {
        Err(reason) => Err(reason),
        Ok(prior) => match prior {
            None => Ok(initial),
            Some(consumed) => Ok(consumed),
        },
    }
}

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.memberStart
pub(super) open spec fn member_start_spec(retained: bool, consumed: u64, complete: u64, enrolled_at: u64) -> Start {
    if !retained { Start::OwnCursor }
    else if complete < consumed { Start::OwesEarlier(consumed) }
    else { Start::CheckAfter(if complete < enrolled_at { enrolled_at } else { complete }) }
}

}

/// The progress read must use the exact checkpoint that showed an empty reaction slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == quiet_checkpoint_spec(root, occupied)))]
pub(super) fn quiet_checkpoint<R, E>(root: R, occupied: Result<bool, E>) -> Result<Option<R>, E> {
    match occupied {
        Ok(false) => Ok(Some(root)),
        Ok(true) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Missing progress starts at enrollment. An unread checkpoint gives no such evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == prior_progress_spec(progress, initial)))]
pub(super) fn prior_progress<T, E>(progress: Result<Option<T>, E>, initial: T) -> Result<T, E> {
    match progress {
        Ok(Some(prior)) => Ok(prior),
        Ok(None) => Ok(initial),
        Err(failure) => Err(failure),
    }
}

/// Only a retained wake can prove progress, and the enrollment already knew its own definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == member_start_spec(retained, consumed, complete, enrolled_at),
))]
pub(super) fn member_start(retained: bool, consumed: u64, complete: u64, enrolled_at: u64) -> Start {
    if !retained { return Start::OwnCursor; }
    if complete < consumed { return Start::OwesEarlier(consumed); }
    Start::CheckAfter(complete.max(enrolled_at))
}
