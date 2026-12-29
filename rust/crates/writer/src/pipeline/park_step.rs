//! What a park concludes from the positions and the epochs that it reads, and from the answer of the log.
//!
//! `verification/verus/w21_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn lower(one: u64, other: u64) -> u64 {
    if one <= other { one } else { other }
}

}

/// How the log answered a park.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reply {
    Parked,
    /// Nothing says whether the log is at rest.
    Unknown,
    /// The log is as it was. `ends` says that it belongs to another writer or to none.
    Refused { ends: bool },
}

/// Whether the writer goes on after a park.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rest {
    Stays,
    Leaves,
}

/// A writer goes on only where the log told it that nothing changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Stays <==> reply == (Reply::Refused { ends: false })))]
pub(super) fn rest(reply: Reply) -> Rest {
    match reply {
        Reply::Refused { ends: false } => Rest::Stays,
        Reply::Parked | Reply::Unknown | Reply::Refused { ends: true } => Rest::Leaves,
    }
}

/// The last masking record that the root of a park holds. The log can name one above the end that the root is cut at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower(masking, end),
))]
pub(super) fn masked_through(masking: u64, end: u64) -> u64 {
    if masking > end { end } else { masking }
}

/// Whether the root of a park stands at another position than the database was opened at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> through != opened,
))]
pub(super) fn root_moved(through: u64, opened: u64) -> bool {
    through != opened
}

/// Whether a frame of `epoch` is of the tenure that began at `won`. A roll within the tenure raises the epoch of its frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> won <= epoch))]
pub(super) fn of_tenure(epoch: u64, won: u64) -> bool {
    epoch >= won
}

#[test]
fn a_writer_goes_on_only_after_a_refusal_that_changed_nothing() {
    assert_eq!(rest(Reply::Refused { ends: false }), Rest::Stays);
    for reply in [Reply::Parked, Reply::Unknown, Reply::Refused { ends: true }] { assert_eq!(rest(reply), Rest::Leaves); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(closed || requested != held),
))]
pub(super) fn holds_tenure(closed: bool, held: u64, requested: u64) -> bool {
    !closed && held == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(last != through || !own),
))]
pub(super) fn packet_at_end(last: u64, through: u64, own: bool) -> bool {
    last == through && own
}
