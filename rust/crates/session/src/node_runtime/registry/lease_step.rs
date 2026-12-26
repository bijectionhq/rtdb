//! When a handle that nobody presents ends.
//!
//! `verification/verus/handle_lease` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The reservation covers both the identity and the registry entry, including its expiry notice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == key_bytes + 256,
    out is None <==> key_bytes + 256 > usize::MAX,
))]
pub(super) fn reservation_bytes(key_bytes: usize) -> Option<usize> {
    key_bytes.checked_add(256)
}

/// Live handles and their expiry notices each keep their full limit.
/// A clock reversal counts as no idle time, and elapsed microseconds saturate at the signed timestamp ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> limit_ns == 0 || (limit_ns <= i64::MAX * 1_000 && limit_ns <= (now - since) * 1_000),
))]
pub(super) fn idle_limit_reached(since: i64, now: i64, limit_ns: u128) -> bool {
    if now <= since { return limit_ns == 0; }
    let delta = now as i128 - since as i128;
    let micros = if delta > i64::MAX as i128 { i64::MAX as u128 } else { delta as u128 };
    micros * 1_000 >= limit_ns
}

/// Whether a live handle ends: it was idle for its limit, and no request uses it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> users == 0 && idle_for_its_limit))]
pub(super) fn lapses(users: usize, idle_for_its_limit: bool) -> bool { users == 0 && idle_for_its_limit }

/// Lookups, claims and sweeps use the same test, including when a zero limit meets an active user.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> users == 0 && (limit_ns == 0 || (limit_ns <= i64::MAX * 1_000 && limit_ns <= (now - since) * 1_000)),
))]
pub(super) fn expires(users: usize, since: i64, now: i64, limit_ns: u128) -> bool {
    lapses(users, idle_limit_reached(since, now, limit_ns))
}

/// The users of a handle after a request presented it. A request that `acquires` it is one of them until it releases it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !acquires ==> out == users,
    acquires && users < usize::MAX ==> out == users + 1,
    acquires && users == usize::MAX ==> out == usize::MAX,
    acquires ==> 0 < out,
))]
pub(super) fn presented(users: usize, acquires: bool) -> usize { if acquires { users.saturating_add(1) } else { users } }

/// The users of a handle after a release. `None` if there was none, and then the release changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    users == 0 ==> out is None,
    0 < users ==> out == Some((users - 1) as usize),
))]
pub(super) fn released(users: usize) -> Option<usize> { users.checked_sub(1) }
