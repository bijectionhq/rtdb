//! Which reply to a keyed submission ends the race and which cause survives both copies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Reply {
    Decision(bool),
    Forgotten,
    Unknown,
    NotApplied,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn priority(reply: Reply) -> int {
    match reply {
        Reply::Decision(true) => 4,
        Reply::Forgotten => 3,
        Reply::Unknown => 2,
        Reply::Decision(false) => 1,
        Reply::NotApplied => 0,
    }
}

pub(super) open spec fn settled(reply: Reply) -> bool {
    reply == Reply::Decision(true)
}

pub(super) open spec fn later_wins(early: Reply, late: Reply) -> bool {
    priority(late) > priority(early) || early == Reply::NotApplied
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> settled(reply),
))]
pub(super) fn settles(reply: Reply) -> bool {
    match reply {
        Reply::Decision(decided) => decided,
        Reply::Forgotten | Reply::Unknown | Reply::NotApplied => false,
    }
}

/// A settled first answer has already ended the race.
/// Keep the first cause on a tie, except when both sends were unapplied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !settled(early),
    ensures out <==> later_wins(early, late),
))]
pub(super) fn take_late(early: Reply, late: Reply) -> bool {
    match late {
        Reply::Decision(true) => true,
        Reply::Forgotten => !matches!(early, Reply::Forgotten),
        Reply::Unknown => matches!(early, Reply::Decision(_) | Reply::NotApplied),
        Reply::Decision(false) | Reply::NotApplied => matches!(early, Reply::NotApplied),
    }
}
