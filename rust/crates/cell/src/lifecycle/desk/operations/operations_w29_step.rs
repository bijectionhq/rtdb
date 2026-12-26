//! What a lifecycle desk makes of an answer about a move, and of the register of an attach.
//!
//! `verification/verus/w29_c13_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the register of an attach stands when its last write is due.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Register { Attaching, Attached, Ended, Other }

/// What the last write of an attach may do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Closing {
    /// Record the end over what was read.
    Record,
    /// Another run recorded this very end.
    Recorded,
    /// The fork ended first.
    Over,
    /// The register holds another attach.
    Another,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An attach is written once, over its own open register, and a finished one counts only for the pool that it names.
pub(crate) open spec fn closed_as(register: Register, same: bool, placed: bool) -> Closing {
    if register is Ended {
        Closing::Over
    } else if register is Attaching && same {
        Closing::Record
    } else if register is Attached && same && placed {
        Closing::Recorded
    } else {
        Closing::Another
    }
}

}

/// Whether an answer confirms the move that was asked for. One that names another database or pool confirms nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && same_pool)))]
pub(crate) fn confirms_move(same_database: bool, same_pool: bool) -> bool {
    same_database && same_pool
}

/// `same` compares the binding, and `placed` the pool that a recorded end names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed_as(register, same, placed)))]
pub(crate) fn closing(register: Register, same: bool, placed: bool) -> Closing {
    match register {
        Register::Attaching => if same { Closing::Record } else { Closing::Another },
        Register::Attached => if same && placed { Closing::Recorded } else { Closing::Another },
        Register::Ended => Closing::Over,
        Register::Other => Closing::Another,
    }
}
