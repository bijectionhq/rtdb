//! What a role edit asks for, from the shape of its parsed statement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a statement of a membership script does to a member.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleChange { Add, Remove }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if targeted { None } else if grant { Some(RoleChange::Add) } else { Some(RoleChange::Remove) },
))]
pub(super) fn role_edit(grant: bool, targeted: bool) -> Option<RoleChange> {
    if targeted { None } else if grant { Some(RoleChange::Add) } else { Some(RoleChange::Remove) }
}
