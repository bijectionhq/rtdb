//! What the handle of a node's own logs may do.
//!
//! `verification/verus/node_reach` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Act {
    Birth,
    /// Records that a log was never born, so that none is born later.
    RetireUnborn,
    /// The next segment of a log that goes on.
    Roll,
    /// Any other seal. The log has no writer after it.
    Close,
}

pub(super) enum Reach {
    Allowed,
    /// The log is not one of the two of this node.
    OtherLog,
    /// A running node only bears and rolls its logs, and an ended one bears none.
    WrongLife,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn in_life(ended: bool, act: Act) -> bool {
    match act {
        Act::Birth => !ended,
        Act::Roll => true,
        Act::RetireUnborn | Act::Close => ended,
    }
}

}

/// `own` says that the log is one of the two of this node, and `ended` that the node has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Allowed <==> own && in_life(ended, act),
        out is OtherLog <==> !own,
))]
pub(super) fn reach(own: bool, ended: bool, act: Act) -> Reach {
    if !own { return Reach::OtherLog; }
    let fits = match act {
        Act::Birth => !ended,
        Act::Roll => true,
        Act::RetireUnborn | Act::Close => ended,
    };
    if fits { Reach::Allowed } else { Reach::WrongLife }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (served || probe)))]
pub(super) fn own_log(served: bool, probe: bool) -> bool {
    served || probe
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Roll <==> hot,
    out is Close <==> !hot,
))]
pub(super) fn seal_act(hot: bool) -> Act {
    if hot { Act::Roll } else { Act::Close }
}
