//! Which edits of one index a transaction can hold.
//!
//! A transaction keeps one edit for each index, the last one. That is right for an index that is declared or dropped: the
//! last one of these decides what stands. A preparation leaves the installed index as it is, so one that took the place of a
//! drop would keep an index that the transaction dropped, and one that a drop replaced would lose the stage. The Verus area
//! `index_edit` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Edit {
    Install,
    Prepare,
    Drop,
}

/// Whether `next` can take the place of `held`, the edit of the same index that the transaction holds so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held is None || (held->0 is Prepare <==> next is Prepare)),
))]
pub(super) fn replaces(held: Option<Edit>, next: Edit) -> bool {
    match held {
        None => true,
        Some(Edit::Prepare) => match next {
            Edit::Prepare => true,
            Edit::Install | Edit::Drop => false,
        },
        Some(Edit::Install | Edit::Drop) => match next {
            Edit::Prepare => false,
            Edit::Install | Edit::Drop => true,
        },
    }
}
