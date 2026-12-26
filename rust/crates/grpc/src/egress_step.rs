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
