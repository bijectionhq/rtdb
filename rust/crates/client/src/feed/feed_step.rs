//! What each reply of the change service is to a feed that follows one interest from a cursor.
//!
//! `verification/verus/w37_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reply<P, R, F> {
    Registered { id: u64, after: u64 },
    Page(P),
    Restored(R),
    /// The server ends the feed or its interest, and may leave out why.
    Ended(Option<F>),
    AuthorityEnded(Option<F>),
    /// It answers what the feed never asks for.
    Unasked,
    /// It says nothing about the interest.
    Quiet,
}

/// What another feed at the same cursor makes good.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Loss {
    Page,
    Feed,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Act<P, R, F> {
    Register,
    Read(P),
    Restore(R),
    End(Option<F>),
    Break(Loss),
    Fail,
    Wait,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Registration {
    Foreign,
    /// A page went by before it, and nothing says what that page held for the interest.
    Late,
    Stands,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shown {
    Rebuild,
    Nothing,
    Page,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn registered_as(id: u64, after: u64, own: u64, cursor: u64) -> Registration {
    if id != own { Registration::Foreign }
    else if after == cursor { Registration::Stands }
    else { Registration::Late }
}

pub(super) open spec fn acted<P, R, F>(reply: Reply<P, R, F>, own: u64, cursor: u64, registered: bool) -> Act<P, R, F> {
    match reply {
        Reply::Registered { id, after } => match registered_as(id, after, own, cursor) {
            Registration::Stands => Act::Register,
            Registration::Late => Act::Break(Loss::Page),
            Registration::Foreign => Act::Fail,
        },
        Reply::Page(page) => if registered { Act::Read(page) } else { Act::Wait },
        Reply::Restored(restored) => Act::Restore(restored),
        Reply::Ended(refusal) => Act::End(refusal),
        Reply::AuthorityEnded(refusal) => if registered { Act::Break(Loss::Feed) } else { Act::End(refusal) },
        Reply::Unasked => Act::Fail,
        Reply::Quiet => Act::Wait,
    }
}

/// A page that leaves something out is never shown, whether or not it moves the cursor.
pub(super) open spec fn shown_as(whole: bool, advances: bool) -> Shown {
    if whole && advances { Shown::Page }
    else if whole { Shown::Nothing }
    else { Shown::Rebuild }
}

}

/// Whether a feed goes on for the one who asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!registered || !same)))]
pub(super) fn serves(registered: bool, same: bool) -> bool {
    registered && same
}

/// What a registration is to the interest `own` at the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == registered_as(id, after, own, cursor)))]
pub(super) fn registration(id: u64, after: u64, own: u64, cursor: u64) -> Registration {
    if id != own {
        return Registration::Foreign;
    }
    if after != cursor {
        return Registration::Late;
    }
    Registration::Stands
}

/// What a feed does with a reply. Pages count from the registration on. An authority that lapsed while the feed was open only
/// needs a new chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == acted(reply, own, cursor, registered)))]
pub(super) fn act<P, R, F>(reply: Reply<P, R, F>, own: u64, cursor: u64, registered: bool) -> Act<P, R, F> {
    match reply {
        Reply::Registered { id, after } => match registration(id, after, own, cursor) {
            Registration::Foreign => Act::Fail,
            Registration::Late => Act::Break(Loss::Page),
            Registration::Stands => Act::Register,
        },
        Reply::Page(page) => if !registered { Act::Wait } else { Act::Read(page) },
        Reply::Restored(restored) => Act::Restore(restored),
        Reply::Ended(refusal) => Act::End(refusal),
        Reply::AuthorityEnded(refusal) => if !registered { Act::End(refusal) } else { Act::Break(Loss::Feed) },
        Reply::Unasked => Act::Fail,
        Reply::Quiet => Act::Wait,
    }
}

/// Whether another feed at the same cursor can go on after a refusal. A read that an erase overtook can be opened again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!overtaken && !repeatable)))]
pub(super) fn goes_on(overtaken: bool, repeatable: bool) -> bool {
    overtaken || repeatable
}

/// What the caller gets of an admitted page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown_as(whole, advances)))]
pub(super) fn shown(whole: bool, advances: bool) -> Shown {
    if !whole {
        return Shown::Rebuild;
    }
    if advances { Shown::Page } else { Shown::Nothing }
}

/// What was asked for under the interest that an event names, or None where the feed asked for no such interest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> interest == own,
        out matches Some(told) ==> told == value,
))]
pub(super) fn asked<T>(interest: u64, own: u64, value: T) -> Option<T> {
    if interest == own { Some(value) } else { None }
}
