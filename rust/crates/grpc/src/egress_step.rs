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

/// Which observation the watcher needs before it can drop a body.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unread {
    Polling,
    CheckEgress,
    Release,
}

/// A pending poll has no idle interval. At the limit the body goes even if the grant is live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Polling <==> elapsed is None,
    out is CheckEgress <==> elapsed is Some && elapsed->0 < limit,
    out is Release <==> elapsed is Some && elapsed->0 >= limit,
))]
pub(super) fn unread(elapsed: Option<u128>, limit: u128) -> Unread {
    match elapsed {
        None => Unread::Polling,
        Some(ns) if ns < limit => Unread::CheckEgress,
        Some(_) => Unread::Release,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_idle_limit_includes_its_boundary_but_never_a_pending_poll() {
    assert_eq!(unread(None, 0), Unread::Polling);
    assert_eq!(unread(Some(29), 30), Unread::CheckEgress);
    assert_eq!(unread(Some(30), 30), Unread::Release);
    assert_eq!(unread(Some(31), 30), Unread::Release);
}
