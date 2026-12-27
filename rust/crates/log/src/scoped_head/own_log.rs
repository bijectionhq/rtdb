//! Which heads the register takes for the log that a node keeps for itself.
//!
//! The served log holds the claims that the node served. It imports no parked image, no restore and no annex.
//!
//! Another node of the pool ends the log once its node has ended. Until then it has no end, and after that it has no birth.
//! `verification/verus/own_log` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the next head opens.
#[derive(Clone, Copy)]
pub enum Opens {
    /// The empty image of a birth.
    Empty,
    Segment,
    /// A terminal end without a memo.
    End,
    /// A parked image or another end.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn admitted(gone: bool, bare: bool, held: Option<bool>, opens: Opens) -> bool {
    bare && match (opens, held) {
        (Opens::Empty, None) => !gone,
        (Opens::Segment, Some(own)) => own,
        (Opens::End, Some(own)) => own && gone,
        _ => false,
    }
}

}

/// Whether the register takes a head of a node's own log. `gone`: the node has ended and another one settles its log.
/// `bare`: the write brings no annex and no recovery. `held`: a head stands, and it is of the same database and keeps no cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(gone, bare, held, opens)))]
pub fn admits(gone: bool, bare: bool, held: Option<bool>, opens: Opens) -> bool {
    if !bare {
        return false;
    }
    match (opens, held) {
        (Opens::Empty, None) => !gone,
        (Opens::Segment, Some(own)) => own,
        (Opens::End, Some(own)) => own && gone,
        _ => false,
    }
}

/// Whether a database is a node's own log, and then whether that node has ended. `here`: the log of this node, which runs.
/// `ended`: the log of a node that this one settles.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        here ==> out == Some(false),
        !here && ended ==> out == Some(true),
        !here && !ended ==> out is None,
))]
pub fn whose(here: bool, ended: bool) -> Option<bool> {
    if here {
        Some(false)
    } else if ended {
        Some(true)
    } else {
        None
    }
}
