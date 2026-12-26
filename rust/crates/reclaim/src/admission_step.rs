//! Bind a permission to its database, retaining the exact unadmitted kernel decision.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::kernel_step::{Disposal, OwedFacts, OwedStep, owed_step};
#[cfg(verus_keep_ghost)]
use crate::kernel_step::owed_of;

pub(crate) enum Pending { Record, Wait }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn unread<D, H, S>(database: D, step: Disposal<H, S>) -> Result<D, Disposal<H, S>> {
    if step is RecordUnread { Ok(database) } else { Err(step) }
}

pub(crate) open spec fn mark<D>(database: D, step: OwedStep) -> Result<D, Pending> {
    match step {
        OwedStep::Close => Ok(database),
        OwedStep::Record => Err(Pending::Record),
        OwedStep::Wait => Err(Pending::Wait),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*step) is RecordUnread,
))]
pub(crate) fn unread_required<H, S>(step: &Disposal<H, S>) -> bool {
    matches!(step, Disposal::RecordUnread)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if step is RecordUnread { None } else { Some(step) },
))]
pub(crate) fn outstanding<H, S>(step: Disposal<H, S>) -> Option<Disposal<H, S>> {
    if unread_required(&step) { None } else { Some(step) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unread(database, step),
))]
pub(crate) fn admit_unread<D, H, S>(database: D, step: Disposal<H, S>) -> Result<D, Disposal<H, S>> {
    match outstanding(step) {
        Some(other) => Err(other),
        None => Ok(database),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> step is Close,
))]
pub(crate) fn can_close(step: OwedStep) -> bool {
    matches!(step, OwedStep::Close)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> step is Record,
))]
pub(crate) fn needs_record(step: OwedStep) -> bool {
    matches!(step, OwedStep::Record)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(step is Close),
    ensures out == if step is Record { Pending::Record } else { Pending::Wait },
))]
pub(crate) fn pending(step: OwedStep) -> Pending {
    if needs_record(step) { Pending::Record } else { Pending::Wait }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mark(database, step),
))]
pub(crate) fn admit_close<D>(database: D, step: OwedStep) -> Result<D, Pending> {
    if can_close(step) { Ok(database) } else { Err(pending(step)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mark(database, owed_of(*facts)),
))]
pub(crate) fn judge<D>(database: D, facts: &OwedFacts) -> Result<D, Pending> {
    admit_close(database, owed_step(facts))
}
