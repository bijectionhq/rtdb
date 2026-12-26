//! What refuses an order on the suspension register, and which epoch the next writer has.
//!
//! `verification/verus/w28_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refused {
    Replaced,
    Suspended,
    Running,
    HeadMoved,
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A retired writer hears that it was replaced, whether or not the database is suspended.
pub open spec fn admission(same: bool, suspended: bool) -> Result<(), Refused> {
    if !same {
        Err(Refused::Replaced)
    } else if suspended {
        Err(Refused::Suspended)
    } else {
        Ok(())
    }
}

pub open spec fn following(epoch: u64) -> Result<u64, Refused> {
    if epoch < u64::MAX { Ok((epoch + 1) as u64) } else { Err(Refused::Exhausted) }
}

}

/// Whether the caller is the writer that the register names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admission(same, false)))]
pub(crate) fn require_same(same: bool) -> Result<(), Refused> {
    if same { Ok(()) } else { Err(Refused::Replaced) }
}

/// Whether writes are taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admission(true, suspended)))]
pub(crate) fn require_serving(suspended: bool) -> Result<(), Refused> {
    if suspended { Err(Refused::Suspended) } else { Ok(()) }
}

/// Whether a writer may write. That it was replaced is judged first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admission(same, suspended)))]
pub(crate) fn admitted(same: bool, suspended: bool) -> Result<(), Refused> {
    match require_same(same) {
        Ok(()) => require_serving(suspended),
        Err(refused) => Err(refused),
    }
}

/// The epoch after `epoch`. The last one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == following(epoch)))]
pub(crate) fn next_epoch(epoch: u64) -> Result<u64, Refused> {
    if epoch < u64::MAX { Ok(epoch + 1) } else { Err(Refused::Exhausted) }
}

/// The writer of a new epoch, where its host can name one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match writer { Some(named) => Ok(named), None => Err(Refused::Exhausted) },
))]
pub(crate) fn issued<W>(writer: Option<W>) -> Result<W, Refused> {
    match writer {
        Some(named) => Ok(named),
        None => Err(Refused::Exhausted),
    }
}

/// Whether the head is still the one that the order to resume was made on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same { Ok::<(), Refused>(()) } else { Err(Refused::HeadMoved) },
))]
pub(crate) fn require_head(same: bool) -> Result<(), Refused> {
    if same { Ok(()) } else { Err(Refused::HeadMoved) }
}

/// The fence that a resume lifts. A database that runs has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match fence { Some(held) => Ok(held), None => Err(Refused::Running) },
))]
pub(crate) fn require_held<S>(fence: Option<S>) -> Result<S, Refused> {
    match fence {
        Some(held) => Ok(held),
        None => Err(Refused::Running),
    }
}

/// Whether the order names the suspension that stands. Another one still holds the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same { Ok::<(), Refused>(()) } else { Err(Refused::Suspended) },
))]
pub(crate) fn require_key(same: bool) -> Result<(), Refused> {
    if same { Ok(()) } else { Err(Refused::Suspended) }
}

/// The receipt of a resume, for the one order that it answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if same { Some(receipt) } else { None }))]
pub(crate) fn replayed<R>(same: bool, receipt: R) -> Option<R> {
    if same { Some(receipt) } else { None }
}

/// Whether an image may state a suspension: only a durable one can.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (suspended ==> durable)))]
pub(crate) fn may_state(suspended: bool, durable: bool) -> bool {
    !suspended || durable
}

/// Whether what an image states holds, given the judgement of its evidence. A register that only serves needs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> evidence != Some(false)))]
pub(crate) fn is_borne_out(evidence: Option<bool>) -> bool {
    match evidence {
        Some(holds) => holds,
        None => true,
    }
}
