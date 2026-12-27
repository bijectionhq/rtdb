//! What the opening, the erases and the upkeep of an embedded database pass over, and what stops them.
//!
//! `verification/verus/w33_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an opening does with its site.
pub(super) enum Opening {
    Open,
    Create,
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn admitted(asked: usize, limit: usize) -> bool { asked <= limit }

/// A database that is there is opened, whatever the host asked for where there is none.
pub(super) open spec fn opened(present: bool, may_create: bool) -> Opening {
    if present { Opening::Open } else if may_create { Opening::Create } else { Opening::Absent }
}

/// `busy` is `None` where the checkpoint ran, and otherwise says whether an answer that is still being delivered held it back.
pub(super) open spec fn stops(busy: Option<bool>) -> bool { busy == Some(false) }

}

/// Whether a host may ask for checkpoint images of `asked` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted(asked, limit)))]
pub(super) fn image_admitted(asked: usize, limit: usize) -> bool {
    asked <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opened(present, may_create)))]
pub(super) fn opening(present: bool, may_create: bool) -> Opening {
    if present {
        Opening::Open
    } else if may_create {
        Opening::Create
    } else {
        Opening::Absent
    }
}

/// Whether an error says that another handle has the database. `marker` is `None` for an error that holds no other one, and
/// otherwise says whether the one it holds is that mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marker == Some(true)))]
pub(super) fn is_in_use(marker: Option<bool>) -> bool {
    matches!(marker, Some(true))
}

/// Whether the physical part of an erase is still owed. `pending` is an error where the database has no answer for the erase,
/// and such an erase asks for no work here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (pending is Ok && pending->Ok_0)))]
pub(super) fn still_owed<E>(pending: Result<bool, E>) -> bool {
    matches!(pending, Ok(true))
}

/// Whether the end of a due checkpoint stops the call that ran it first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stops(busy)))]
pub(super) fn stops_the_call(busy: Option<bool>) -> bool {
    matches!(busy, Some(false))
}

/// Whether data whose time is over may be removed. `withheld` says that the host's clock jumped and nobody confirmed it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !withheld))]
pub(super) fn ends_lives(withheld: bool) -> bool {
    !withheld
}

/// Whether a call opens the database again in place first. `stopped` is `None` where the last such opening failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stopped != Some(false)))]
pub(super) fn reopens(stopped: Option<bool>) -> bool {
    !matches!(stopped, Some(false))
}
