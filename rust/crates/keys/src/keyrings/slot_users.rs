//! The slots that use an entry of the key cache.
//!
//! A slot counts from its creation to its drop. An entry stays while a slot uses it or it holds a lease, so a caller that
//! leaves in the middle of a read of a key takes its entry with it. The Verus area `given_back` proves the count.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    users < usize::MAX ==> out == users + 1,
    users == usize::MAX ==> out == users,
))]
pub(super) fn entered(users: usize) -> usize { if users < usize::MAX { users + 1 } else { users } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    users > 0 ==> out == users - 1,
    users == 0 ==> out == 0,
))]
pub(super) fn left(users: usize) -> usize { if users > 0 { users - 1 } else { 0 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (users > 0 || leased)))]
pub(super) fn is_kept(users: usize, leased: bool) -> bool { users > 0 || leased }
