//! Independent reachability of a waiting replacement and a missing chain of seals.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reason { Wait, Loss }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Mark { Waiting, Unfollowed, Both }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn waiting(mark: Option<Mark>) -> bool {
    mark == Some(Mark::Waiting) || mark == Some(Mark::Both)
}

pub open spec fn missing(mark: Option<Mark>) -> bool {
    mark == Some(Mark::Unfollowed) || mark == Some(Mark::Both)
}

pub open spec fn known(mark: Option<Mark>, reason: Reason) -> bool {
    match reason { Reason::Wait => waiting(mark), Reason::Loss => missing(mark) }
}

pub open spec fn joined(mark: Option<Mark>, reason: Reason) -> Mark {
    match reason {
        Reason::Wait => if missing(mark) { Mark::Both } else { Mark::Waiting },
        Reason::Loss => if waiting(mark) { Mark::Both } else { Mark::Unfollowed },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == waiting(mark),
))]
pub fn holds(mark: Option<Mark>) -> bool {
    match mark {
        Some(Mark::Waiting) | Some(Mark::Both) => true,
        None | Some(Mark::Unfollowed) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing(mark),
))]
pub fn lost(mark: Option<Mark>) -> bool {
    match mark {
        Some(Mark::Unfollowed) | Some(Mark::Both) => true,
        None | Some(Mark::Waiting) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == known(mark, reason),
))]
pub fn visited(mark: Option<Mark>, reason: Reason) -> bool {
    match reason {
        Reason::Wait => holds(mark),
        Reason::Loss => lost(mark),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(None, reason),
))]
pub fn initial(reason: Reason) -> Mark {
    match reason {
        Reason::Wait => Mark::Waiting,
        Reason::Loss => Mark::Unfollowed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(mark, Reason::Wait),
))]
pub fn with_wait(mark: Option<Mark>) -> Mark {
    if lost(mark) { Mark::Both } else { initial(Reason::Wait) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(mark, Reason::Loss),
))]
pub fn with_loss(mark: Option<Mark>) -> Mark {
    if holds(mark) { Mark::Both } else { initial(Reason::Loss) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(previous, reason),
        waiting(Some(out)) == (waiting(previous) || reason is Wait),
        missing(Some(out)) == (missing(previous) || reason is Loss),
))]
pub fn mark_for(previous: Option<Mark>, reason: Reason) -> Mark {
    match reason {
        Reason::Wait => with_wait(previous),
        Reason::Loss => with_loss(previous),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known(previous, reason) { None } else { Some(joined(previous, reason)) },
))]
pub fn advance(previous: Option<Mark>, reason: Reason) -> Option<Mark> {
    if visited(previous, reason) { return None; }
    Some(mark_for(previous, reason))
}

/// A return visit emits the original only after the stack has exhausted its replacements.
/// The first discovery descends once, including when a link leads back into the open chain.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Visit { Descend, Emit, Skip }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Emit <==> followed,
    out is Descend <==> !followed && fresh,
    out is Skip <==> !followed && !fresh,
))]
pub fn visit(followed: bool, fresh: bool) -> Visit {
    if followed { Visit::Emit } else if fresh { Visit::Descend } else { Visit::Skip }
}

/// A root may start only after every pending descendant and emission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        pending is Some ==> out == (pending, false),
        pending is None && root is None ==> out == (None, false),
        root matches Some(key) ==> pending is None ==> out == (Some((key, false)), true),
))]
pub fn next_entry<T>(pending: Option<(T, bool)>, root: Option<T>) -> (Option<(T, bool)>, bool) {
    match pending {
        Some(entry) => (Some(entry), false),
        None => match root {
            Some(key) => (Some((key, false)), true),
            None => (None, false),
        },
    }
}
