//! How each use of a staged file opens it.
//!
//! `verification/verus/w28_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Use {
    /// A file that nobody made before. Its maker also reads it back.
    New,
    /// A file whose former content goes, if it had any.
    Replaced,
    /// A finished file.
    Finished,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn read(wanted: Use) -> bool { !(wanted is Replaced) }

pub(super) open spec fn written(wanted: Use) -> bool { !(wanted is Finished) }

/// A file that is there refuses the call.
pub(super) open spec fn alone(wanted: Use) -> bool { wanted is New }

/// The call takes a file that is there and makes one that is not.
pub(super) open spec fn made(wanted: Use) -> bool { wanted is Replaced }

pub(super) open spec fn emptied(wanted: Use) -> bool { wanted is Replaced }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read(wanted)))]
pub(super) fn reads(wanted: Use) -> bool {
    match wanted {
        Use::New | Use::Finished => true,
        Use::Replaced => false,
    }
}

/// A finished file is never written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == written(wanted)))]
pub(super) fn writes(wanted: Use) -> bool {
    match wanted {
        Use::New | Use::Replaced => true,
        Use::Finished => false,
    }
}

/// Whether a file that is already there refuses the call.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alone(wanted)))]
pub(super) fn must_be_absent(wanted: Use) -> bool {
    match wanted {
        Use::New => true,
        Use::Replaced | Use::Finished => false,
    }
}

/// Whether the call makes the file where it is absent, and takes one that is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == made(wanted)))]
pub(super) fn may_be_absent(wanted: Use) -> bool {
    match wanted {
        Use::Replaced => true,
        Use::New | Use::Finished => false,
    }
}

/// Whether the content that is there goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == emptied(wanted)))]
pub(super) fn empties(wanted: Use) -> bool {
    match wanted {
        Use::Replaced => true,
        Use::New | Use::Finished => false,
    }
}
