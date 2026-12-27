//! What a role edit asks for, from the shape of its parsed statement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a statement of a membership script does to a member.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RoleChange { Add, Remove }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if targeted { None } else if grant { Some(RoleChange::Add) } else { Some(RoleChange::Remove) },
))]
pub(super) fn role_edit(grant: bool, targeted: bool) -> Option<RoleChange> {
    if targeted { None } else if grant { Some(RoleChange::Add) } else { Some(RoleChange::Remove) }
}
