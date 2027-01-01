//! Operator target checks, edit replies and pool retirement admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn nonzero(id: u128) -> bool { id != 0 }

pub open spec fn canonical_node(id: u128, canonical: bool) -> bool {
    nonzero(id) && canonical
}

pub open spec fn edited<T>(result: Result<T, Option<T>>) -> (bool, Option<T>) {
    match result { Ok(value) => (true, Some(value)), Err(held) => (false, held) }
}

pub open spec fn revision_of(revision: Option<u64>) -> u64 {
    match revision { Some(value) => value, None => 0 }
}

pub open spec fn drain(mode: i32, empty: i32, begin: i32) -> Option<bool> {
    if mode == empty { Some(false) } else if mode == begin { Some(true) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nonzero(id)),
))]
pub fn database(id: u128) -> bool {
    id != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == canonical_node(id, canonical),
))]
pub fn node(id: u128, canonical: bool) -> bool {
    database(id) && canonical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edited(result),
))]
pub fn edit_reply<T>(result: Result<T, Option<T>>) -> (bool, Option<T>) {
    match result {
        Ok(value) => (true, Some(value)),
        Err(held) => (false, held),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == revision_of(revision),
))]
pub fn reply_revision(revision: Option<u64>) -> u64 {
    match revision { None => 0, Some(value) => value }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_writer_epoch),
))]
pub fn current_request(has_writer_epoch: bool) -> bool {
    !has_writer_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == drain(mode, empty, begin),
))]
pub fn begin_drain(mode: i32, empty: i32, begin: i32) -> Option<bool> {
    if mode == empty {
        Some(false)
    } else if mode == begin {
        Some(true)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const BEGIN_DRAIN: i32 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const RETIRE_IF_EMPTY: i32 = 2;

/// An explicit zero epoch still names a writer. Neither retirement operation is writer-scoped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> epoch is Some || (mode != 1 && mode != 2),
        epoch is None && mode == 1 ==> out == Some(drain_pool),
        epoch is None && mode == 2 ==> out == Some(retire_empty),
))]
pub fn retirement<T>(epoch: Option<u64>, mode: i32, drain_pool: T, retire_empty: T) -> Option<T> {
    if !current_request(epoch.is_some()) {
        return None;
    }
    match begin_drain(mode, RETIRE_IF_EMPTY, BEGIN_DRAIN) {
        Some(true) => Some(drain_pool),
        Some(false) => Some(retire_empty),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Some(reason) => reason, None => fallback },
))]
pub fn refusal<T>(decoded: Option<T>, fallback: T) -> T {
    match decoded { None => fallback, Some(reason) => reason }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FlushAccount<A> {
    Capability,
    WrongCount,
    One(A),
}

/// A capability takes precedence over any error in the count of configured accounts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Capability <==> capability,
        out is WrongCount <==> !capability && (first is None || another),
        first matches Some(account) ==> (!capability && !another ==> out == FlushAccount::One(account)),
))]
pub fn flush_account<A>(capability: bool, first: Option<A>, another: bool) -> FlushAccount<A> {
    if capability {
        return FlushAccount::Capability;
    }
    match first {
        Some(account) if !another => FlushAccount::One(account),
        Some(_) | None => FlushAccount::WrongCount,
    }
}

/// Missing is valid, but a present field whose decoder failed invalidates the reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    decoded is None ==> out == Some(None),
    decoded matches Some(value) ==> out == match value {
        Some(item) => Some(Some(item)),
        None => None,
    },
))]
pub fn optional_field<T>(decoded: Option<Option<T>>) -> Option<Option<T>> {
    match decoded {
        None => Some(None),
        Some(None) => None,
        Some(Some(item)) => Some(Some(item)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> created == serving))]
pub fn creation_scope(created: u128, serving: u128) -> bool {
    created == serving
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> tag < 1 || tag > 5,
    tag == 1 ==> out == Some(node),
    tag == 2 ==> out == Some(worker),
    tag == 3 ==> out == Some(control),
    tag == 4 ==> out == Some(follower),
    tag == 5 ==> out == Some(reader),
))]
pub fn member_role<T>(tag: i32, node: T, worker: T, control: T, follower: T, reader: T) -> Option<T> {
    match tag {
        1 => Some(node),
        2 => Some(worker),
        3 => Some(control),
        4 => Some(follower),
        5 => Some(reader),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> tag < 1 || tag > 4,
    tag == 1 ==> out == Some(current),
    tag == 2 ==> out == Some(draining),
    tag == 3 ==> out == Some(lapsed),
    tag == 4 ==> out == Some(ended),
))]
pub fn member_standing<T>(tag: i32, current: T, draining: T, lapsed: T, ended: T) -> Option<T> {
    match tag {
        1 => Some(current),
        2 => Some(draining),
        3 => Some(lapsed),
        4 => Some(ended),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    open_bit ==> out == opened,
    !open_bit ==> out == closed_state,
))]
pub fn account_state<T>(open_bit: bool, opened: T, closed_state: T) -> T {
    if open_bit { opened } else { closed_state }
}

/// A conflict may have no current record. A successful edit always has one.
/// Any record must name the account in the envelope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    current is None ==> out == (if moved { Some(Err(None)) } else { None }),
    current matches Some((same, record)) ==> (
        (!same ==> out is None)
        && (same && moved ==> out == Some(Err(Some(record))))
        && (same && !moved ==> out == Some(Ok(record)))
    ),
))]
pub fn account_edit<T>(moved: bool, current: Option<(bool, T)>) -> Option<Result<T, Option<T>>> {
    match current {
        Some((false, _)) => None,
        Some((true, record)) if moved => Some(Err(Some(record))),
        Some((true, record)) => Some(Ok(record)),
        None if moved => Some(Err(None)),
        None => None,
    }
}

/// A page is malformed even when a repeated account carries an identical record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Some <==> previous is None))]
pub fn first_account<T>(previous: Option<T>) -> Option<()> {
    match previous {
        Some(_) => None,
        None => Some(()),
    }
}

/// Only a system-time cut can be represented in a fork RPC.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    valid_time is Some ==> out is None,
    valid_time is None ==> out == Some(system_time),
))]
pub fn fork_time(system_time: Option<i64>, valid_time: Option<i64>) -> Option<Option<i64>> {
    match valid_time {
        None => Some(system_time),
        Some(_) => None,
    }
}

/// The first handler whose entire RPC path matches, or no handler when the method is unknown.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the route index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(at) => at < routes@.len() && routes@[at as int].0@ == path@
            && forall|i: int| 0 <= i < at ==> (#[trigger] routes@[i]).0@ != path@,
        None => forall|i: int| 0 <= i < routes@.len() ==> (#[trigger] routes@[i]).0@ != path@,
    },
))]
pub fn method_index<T>(routes: &[(&str, T)], path: &str) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= routes@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] routes@[i]).0@ != path@,
        decreases routes@.len() - at,
    ))]
    while at < routes.len() {
        if routes[at].0 == path { return Some(at); }
        at += 1;
    }
    None
}

pub(crate) enum MemberRole { Node, Worker, Control, Follower, AnalyticalReader }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 1 <==> role is Node,
    out == 2 <==> role is Worker,
    out == 3 <==> role is Control,
    out == 4 <==> role is Follower,
    out == 5 <==> role is AnalyticalReader,
))]
pub(crate) fn role_number(role: MemberRole) -> i32 {
    match role {
        MemberRole::Node => 1,
        MemberRole::Worker => 2,
        MemberRole::Control => 3,
        MemberRole::Follower => 4,
        MemberRole::AnalyticalReader => 5,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (root, proof, marker) {
        (Ok(r), Some(p), Some(m)) => Some((r, p, m)),
        _ => None,
    },
))]
pub(crate) fn restore_evidence<R, E, P, M>(root: Result<R, E>, proof: Option<P>, marker: Option<M>) -> Option<(R, P, M)> {
    match (root, proof, marker) {
        (Ok(r), Some(p), Some(m)) => Some((r, p, m)),
        (Err(_), _, _) | (Ok(_), None, _) | (Ok(_), Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decoded { Some(reply) => Ok(reply), None => Err(()) },
))]
pub(crate) fn unary_reply<T>(decoded: Option<T>) -> Result<T, ()> {
    match decoded {
        Some(reply) => Ok(reply),
        None => Err(()),
    }
}
