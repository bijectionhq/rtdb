//! Database administration call routing, configured authority and message size.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The calls that `rtdb.admin.v1.Admin` serves on the pool listener.
#[derive(Clone, Copy)]
pub(crate) enum Call { AdvanceRetentionFloor, Assignment, Create, Delete, Fork, Restore, Suspend, Resume }

/// Which path a request names. At most one holds, because the paths differ.
#[derive(Clone, Copy)]
pub(crate) struct Paths {
    pub(crate) floor: bool,
    pub(crate) assignment: bool,
    pub(crate) create: bool,
    pub(crate) delete: bool,
    pub(crate) fork: bool,
    pub(crate) restore: bool,
    pub(crate) suspend: bool,
    pub(crate) resume: bool,
}

/// An account can bear a capability, but that account then acts only through the grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if capability is None { proved } else { None }),
        out is Some <==> capability is None && proved is Some,
))]
pub(super) fn configured_account<C, A>(capability: Option<C>, proved: Option<A>) -> Option<A> {
    match capability {
        Some(_) => None,
        None => proved,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn named(path: Paths) -> Option<Call> {
    if path.floor { Some(Call::AdvanceRetentionFloor) }
    else if path.assignment { Some(Call::Assignment) }
    else if path.create { Some(Call::Create) }
    else if path.delete { Some(Call::Delete) }
    else if path.fork { Some(Call::Fork) }
    else if path.restore { Some(Call::Restore) }
    else if path.suspend { Some(Call::Suspend) }
    else if path.resume { Some(Call::Resume) }
    else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named(path),
))]
pub(crate) fn call_named(path: Paths) -> Option<Call> {
    if path.floor {
        Some(Call::AdvanceRetentionFloor)
    } else if path.assignment {
        Some(Call::Assignment)
    } else if path.create {
        Some(Call::Create)
    } else if path.delete {
        Some(Call::Delete)
    } else if path.fork {
        Some(Call::Fork)
    } else if path.restore {
        Some(Call::Restore)
    } else if path.suspend {
        Some(Call::Suspend)
    } else if path.resume {
        Some(Call::Resume)
    } else {
        None
    }
}

/// One mebibyte, for a request and for its answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1024 * 1024,
))]
pub(crate) const fn message_limit() -> usize {
    1_048_576
}
