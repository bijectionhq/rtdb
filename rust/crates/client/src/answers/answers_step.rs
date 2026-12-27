//! What a reply of the hosted database settles, once its parts are read.
//!
//! `verification/verus/w37_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a gRPC status without details says.
#[derive(Clone, Copy)]
pub(super) enum Ending {
    Unauthenticated,
    Denied,
    Invalid,
    Unimplemented,
    Exhausted,
    Faulty,
    /// Nothing that a caller could rely on.
    Unavailable,
}

/// The cut that a read asked for.
#[derive(Clone, Copy)]
pub(super) enum Asked {
    Head,
    Exact(u64),
    AtLeast(u64),
}

/// How far a refusal goes. `T` is what the submission was refused for.
pub(super) enum Ruling<T> {
    /// The log holds the refusal.
    Recorded(T),
    /// Only this send was refused.
    Unrecorded(T),
    /// It names the cut of a judgement that it doesn't give.
    Unreadable,
    /// It judges nothing of the submission.
    Unjudged,
}

/// What a refusal that no record holds came to.
#[derive(Clone, Copy)]
pub(super) enum Said {
    /// The key is decided, and the database no longer says how.
    Forgotten,
    /// A decision. `of_key` says that it holds for every send of the request.
    Decided { of_key: bool },
    Failed,
}

/// What a caller learns from a refusal that judges nothing.
#[derive(Clone, Copy)]
pub(super) enum Fate {
    Forgotten,
    Unknown,
    NotApplied,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The numbers are those of gRPC.
pub(super) open spec fn ending_of(code: i32) -> Ending {
    if code == 16 { Ending::Unauthenticated }
    else if code == 7 { Ending::Denied }
    else if code == 3 || code == 11 { Ending::Invalid }
    else if code == 12 { Ending::Unimplemented }
    else if code == 8 { Ending::Exhausted }
    else if code == 13 || code == 15 { Ending::Faulty }
    else { Ending::Unavailable }
}

pub(super) open spec fn answers_at(asked: Asked, at: u64) -> bool {
    match asked {
        Asked::Head => true,
        Asked::Exact(version) => at == version,
        Asked::AtLeast(version) => version <= at,
    }
}

pub(super) open spec fn ruled<T>(judged: Option<T>, recorded: bool) -> Ruling<T> {
    match judged {
        Some(judged) => if recorded { Ruling::Recorded(judged) } else { Ruling::Unrecorded(judged) },
        None => if recorded { Ruling::Unreadable } else { Ruling::Unjudged },
    }
}

/// A doubted key is settled only by what speaks of the key itself.
pub(super) open spec fn settled(said: Said, doubted: bool) -> bool {
    match said {
        Said::Forgotten => true,
        Said::Decided { of_key } => of_key || !doubted,
        Said::Failed => !doubted,
    }
}

pub(super) open spec fn fated(lost: bool, may_have_applied: bool) -> Fate {
    if lost { Fate::Forgotten } else if may_have_applied { Fate::Unknown } else { Fate::NotApplied }
}

}

/// What the number of a gRPC status says. A number that is not known says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ending_of(code)))]
pub(super) fn ending(code: i32) -> Ending {
    match code {
        16 => Ending::Unauthenticated,
        7 => Ending::Denied,
        3 | 11 => Ending::Invalid,
        12 => Ending::Unimplemented,
        8 => Ending::Exhausted,
        13 | 15 => Ending::Faulty,
        _ => Ending::Unavailable,
    }
}

/// Whether a page at `at` answers what was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answers_at(asked, at)))]
pub(super) fn fits(asked: Asked, at: u64) -> bool {
    match asked {
        Asked::Head => true,
        Asked::Exact(version) => at == version,
        Asked::AtLeast(version) => at >= version,
    }
}

/// Whether a page is the only one of its read, with one answer for each ask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (complete && answers == asks)))]
pub(super) fn is_whole(complete: bool, answers: usize, asks: usize) -> bool {
    complete && answers == asks
}

/// The sealed answer that a caller keeps. One that nobody asked to record is dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if asked { sealed } else { None::<T> }))]
pub(super) fn observed<T>(asked: bool, sealed: Option<T>) -> Option<T> {
    if asked { sealed } else { None }
}

/// How far a refusal goes: `judged` is what it says of the submission, and `recorded` that it names its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ruled(judged, recorded)))]
pub(super) fn ruling<T>(judged: Option<T>, recorded: bool) -> Ruling<T> {
    match judged {
        Some(judged) => if recorded { Ruling::Recorded(judged) } else { Ruling::Unrecorded(judged) },
        None => if recorded { Ruling::Unreadable } else { Ruling::Unjudged },
    }
}

/// Whether an unrecorded refusal is told as it is. `doubted` says that the server cannot rule out an earlier send.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled(said, doubted)))]
pub(super) fn stands(said: Said, doubted: bool) -> bool {
    match said {
        Said::Forgotten => true,
        Said::Decided { of_key } => !doubted || of_key,
        Said::Failed => !doubted,
    }
}

/// What a refusal that judges nothing leaves of the submission. `lost` says that the key has no answer any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fated(lost, may_have_applied)))]
pub(super) fn fate(lost: bool, may_have_applied: bool) -> Fate {
    if lost {
        Fate::Forgotten
    } else if may_have_applied {
        Fate::Unknown
    } else {
        Fate::NotApplied
    }
}
