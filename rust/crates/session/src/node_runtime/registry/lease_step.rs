//! When a handle that nobody presents ends.
//!
//! `verification/verus/handle_lease` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a live handle ends: it was idle for its limit, and no request uses it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> users == 0 && idle_for_its_limit))]
pub(super) fn lapses(users: usize, idle_for_its_limit: bool) -> bool { users == 0 && idle_for_its_limit }

/// The users of a handle after a request presented it. A request that `acquires` it is one of them until it releases it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !acquires ==> out == users,
    acquires && users < usize::MAX ==> out == users + 1,
    acquires ==> 0 < out,
))]
pub(super) fn presented(users: usize, acquires: bool) -> usize { if acquires { users.saturating_add(1) } else { users } }

/// The users of a handle after a release. `None` if there was none, and then the release changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    users == 0 ==> out is None,
    0 < users ==> out == Some((users - 1) as usize),
))]
pub(super) fn released(users: usize) -> Option<usize> { users.checked_sub(1) }
