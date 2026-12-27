//! A pending page reveals its origin, end and restores under one scope.

use crate::pending_w43_step::{ancestor, flags};
use vstd::prelude::*;

verus! {

proof fn restricted_page(position: u64, birth: u64, ended: bool, local: bool, inherited: bool)
    ensures
        !ancestor(false, position, birth),
        flags(false, ended, local, inherited) == (false, false),
{
}

/// At the birth cut a restore from either history is visible, independently of the end marker.
proof fn restored_birth(birth: u64, ended: bool, local: bool, inherited: bool)
    requires birth > 0, local || inherited,
    ensures
        ancestor(true, birth, birth),
        !ancestor(true, 0, birth),
        flags(true, ended, local, inherited) == (ended, true),
{
}

}
