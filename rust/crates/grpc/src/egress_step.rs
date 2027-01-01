//! What a fenced answer says of its own end.
//!
//! `verification/verus/w23_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The stream said how it ended, or its body is there and has said so.
pub open spec fn finished(ended: bool, inner: Option<bool>) -> bool {
    ended || inner == Some(true)
}

}

/// Whether HTTP/2 may end the stream now. `inner` is what the answer's own body says, and none once that body was taken
/// from the stream. A taken body is not a finished one: the client still has to be told that rows are missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> finished(ended, inner)))]
pub(crate) fn ends_in_order(ended: bool, inner: Option<bool>) -> bool {
    match inner {
        Some(done) => ended || done,
        None => ended,
    }
}

/// A pending poll and an exhausted body both leave the idle clock stopped.
/// Any returned item, including an error, hands the next pull back to the client.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match ready {
        None => false,
        Some(item) => (*item) is Some,
    },
))]
pub(super) fn waits_for_client<T>(ready: Option<&Option<T>>) -> bool {
    matches!(ready, Some(Some(_)))
}

/// Which observation the watcher needs before it can drop a body.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unread {
    Polling,
    WithinLimit,
    Release,
}

/// A pending poll has no idle interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Polling <==> elapsed is None,
    out is WithinLimit <==> elapsed is Some && elapsed->0 < limit,
    out is Release <==> elapsed is Some && elapsed->0 >= limit,
))]
pub(super) fn unread(elapsed: Option<u128>, limit: u128) -> Unread {
    match elapsed {
        None => Unread::Polling,
        Some(ns) if ns < limit => Unread::WithinLimit,
        Some(_) => Unread::Release,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_idle_limit_includes_its_boundary_but_never_a_pending_poll() {
    assert_eq!(unread(None, 0), Unread::Polling);
    assert_eq!(unread(Some(29), 30), Unread::WithinLimit);
    assert_eq!(unread(Some(30), 30), Unread::Release);
    assert_eq!(unread(Some(31), 30), Unread::Release);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_returned_item_restarts_the_idle_clock() {
    assert!(!waits_for_client::<u8>(None));
    assert!(!waits_for_client::<u8>(Some(&None)));
    assert!(waits_for_client(Some(&Some(Ok::<_, ()>(1)))));
    assert!(waits_for_client(Some(&Some(Err::<(), _>(1)))));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> elapsed is Some && elapsed->0 >= limit,
))]
pub(super) fn release_due(elapsed: Option<u128>, limit: u128) -> bool {
    matches!(unread(elapsed, limit), Unread::Release)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if released { grace } else { interval },
))]
pub(super) fn next_wait<T>(released: bool, interval: T, grace: T) -> T {
    if released { grace } else { interval }
}
