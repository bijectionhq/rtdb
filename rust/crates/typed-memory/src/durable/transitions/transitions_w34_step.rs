//! What an export of transitions may answer from a held cut, and which fault a caller learns where it may not.
//!
//! `verification/verus/w34_c02_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why an export has no answer.
pub enum Fault {
    InvalidHistory,
    OutsideArchive,
    TooLarge,
}

/// How a plan to continue from a prior tip ended.
pub enum Planned<T> {
    Changes(T),
    Collected,
    OverBudget,
    /// The prior tip is the head, was invalidated, or belongs to another history.
    NoSuffix,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a reader learns from an owner.
pub open spec fn known<T, E>(read: Result<T, E>) -> Result<T, Fault> {
    match read {
        Ok(held) => Ok(held),
        Err(_) => Err(Fault::InvalidHistory),
    }
}

/// The page of a read at the cut that was asked for.
pub open spec fn page_at<T>(at_cut: bool, page: Option<T>) -> Result<T, Fault> {
    if at_cut && page is Some { Ok(page->Some_0) } else { Err(Fault::InvalidHistory) }
}

/// The turns of a plan.
pub open spec fn suffix<T>(planned: Planned<T>) -> Result<T, Fault> {
    match planned {
        Planned::Changes(turns) => Ok(turns),
        Planned::Collected => Err(Fault::OutsideArchive),
        Planned::OverBudget => Err(Fault::TooLarge),
        Planned::NoSuffix => Err(Fault::InvalidHistory),
    }
}

}

/// An owner that cannot answer proves nothing of its history, so no reader learns more than that it is invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == known(read)))]
pub(super) fn owned<T, E>(read: Result<T, E>) -> Result<T, Fault> {
    match read {
        Ok(held) => Ok(held),
        Err(_) => Err(Fault::InvalidHistory),
    }
}

/// The guard of the owner, where the cut it guards is the cut of the snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    same_cut ==> out == Ok::<Option<G>, Fault>(guard),
    !same_cut ==> out == Err::<Option<G>, Fault>(Fault::InvalidHistory),
))]
pub(super) fn guarded<G>(same_cut: bool, guard: Option<G>) -> Result<Option<G>, Fault> {
    if same_cut { Ok(guard) } else { Err(Fault::InvalidHistory) }
}

/// The stamp of a position. A position that is no longer retained has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stamp matches Some(held) ==> out == Ok::<T, Fault>(held),
    stamp is None ==> out == Err::<T, Fault>(Fault::OutsideArchive),
))]
pub(super) fn stamped<T>(stamp: Option<T>) -> Result<T, Fault> {
    match stamp {
        Some(held) => Ok(held),
        None => Err(Fault::OutsideArchive),
    }
}

/// The page that a read answered, where the read was admitted at the cut that was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == page_at(at_cut, page)))]
pub(super) fn answered<T>(at_cut: bool, page: Option<T>) -> Result<T, Fault> {
    match page {
        Some(held) => if at_cut { Ok(held) } else { Err(Fault::InvalidHistory) },
        None => Err(Fault::InvalidHistory),
    }
}

/// Only changes are an exact contiguous suffix. No other end of a plan stands in for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == suffix(planned)))]
pub(super) fn exact_suffix<T>(planned: Planned<T>) -> Result<T, Fault> {
    match planned {
        Planned::Changes(turns) => Ok(turns),
        Planned::Collected => Err(Fault::OutsideArchive),
        Planned::OverBudget => Err(Fault::TooLarge),
        Planned::NoSuffix => Err(Fault::InvalidHistory),
    }
}
