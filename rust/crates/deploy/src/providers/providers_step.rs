//! Which handles a process opens over its storage domain, and when it next looks at its certificate.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The longest time between two looks at a certificate, in microseconds. The wall clock can be set in between.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LOOK_MICROS: i64 = 60_000_000;

pub(super) enum ClientTrust<T, P> {
    Inline(T),
    File(P),
}

/// An explicit ingress CA, even an empty one, must be parsed on its own merits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        inline is None ==> out == ClientTrust::File(deployment),
        inline matches Some(value) ==> out == ClientTrust::Inline(value),
))]
pub(super) fn client_trust<T, P>(inline: Option<T>, deployment: P) -> ClientTrust<T, P> {
    match inline {
        Some(pem) => ClientTrust::Inline(pem),
        None => ClientTrust::File(deployment),
    }
}

/// Who opens a storage domain.
#[derive(Clone, Copy)]
pub enum Role {
    Node,
    /// A compaction worker or a read follower.
    Reader,
}

/// Why a process that serves both pools of a local cell does not start.
#[derive(Clone, Copy)]
pub enum LocalPair {
    Stands,
    /// One of the two identities is of the wrong pool.
    WrongPool,
    /// The identities are of different cells.
    TwoCells,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The `i64` nearest to `at`.
pub open spec fn near(at: int) -> int {
    if at > i64::MAX { i64::MAX as int } else { at }
}

pub open spec fn earlier(a: int, b: int) -> int {
    if a <= b { a } else { b }
}

}

/// Whether the identities of a local process are a control and a data identity of one cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> control && data && same_cell,
        out is WrongPool <==> !(control && data),
))]
pub(super) fn local_pair(control: bool, data: bool, same_cell: bool) -> LocalPair {
    if !control || !data {
        LocalPair::WrongPool
    } else if same_cell {
        LocalPair::Stands
    } else {
        LocalPair::TwoCells
    }
}

/// The lead of a hand-off in whole microseconds, at most what an `u64` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        micros <= u64::MAX ==> out == micros,
        micros > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn lead_micros(micros: u128) -> u64 {
    if micros <= u64::MAX as u128 { micros as u64 } else { u64::MAX }
}

/// `micros` after `now`, or the last instant there is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires micros >= 0,
    ensures out == near(now + micros), out >= now,
))]
pub(super) fn after(now: i64, micros: i64) -> i64 {
    if now <= i64::MAX - micros { now + micros } else { i64::MAX }
}

/// When a certificate is looked at again: once its standing changes, and no later than one look after `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == earlier(near(now + LOOK_MICROS), next as int),
        next >= now ==> out >= now,
))]
pub(super) fn next_look(now: i64, next: i64) -> i64 {
    let look = after(now, LOOK_MICROS);
    if look <= next { look } else { next }
}

/// Whether the objects and the keys of a storage domain come with the handles that delete them. Only a node disposes of a
/// database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> role is Node,
))]
pub(super) fn holds_retirement(role: Role) -> bool {
    match role {
        Role::Node => true,
        Role::Reader => false,
    }
}

/// Whether the history of the recovery region is opened beside the objects. A local deployment has no other region.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> role is Node && cloud,
))]
pub(super) fn reads_recovery(role: Role, cloud: bool) -> bool {
    holds_retirement(role) && cloud
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match change {
        None => out is None,
        Some(next) => out matches Some(at) && at == earlier(near(now + LOOK_MICROS), next as int),
    },
))]
pub(super) fn scheduled_look(now: i64, change: Option<i64>) -> Option<i64> {
    match change {
        Some(next) => Some(next_look(now, next)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if enabled { Some(provider) } else { None },
))]
pub(super) fn retirement_provider<T>(enabled: bool, provider: T) -> Option<T> {
    if enabled { Some(provider) } else { None }
}
