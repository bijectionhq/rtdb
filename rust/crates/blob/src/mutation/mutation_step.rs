//! What a send and a later read-back settle of one conditional write.
//!
//! `verification/verus/register_answer` mounts this file and `rust/crates/blob` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImmutableSettlement { Won, Conflict, Unsettled }

/// An immutable name belongs to its content, so any object with the same content is the published one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unsettled <==> !present,
    out is Conflict <==> present && !same,
    out is Won <==> present && same,
))]
pub fn settle_immutable(present: bool, same: bool) -> ImmutableSettlement {
    match (present, same) {
        (false, _) => ImmutableSettlement::Unsettled,
        (true, false) => ImmutableSettlement::Conflict,
        (true, true) => ImmutableSettlement::Won,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TaggedSettlement { Landed, Lost, Resend, Superseded }

/// Only the write's own record shows that it landed. A create is lost for good only to a record that nothing can
/// replace or delete, and may be sent again only while no delete can have hidden it. A replacement may be sent again
/// only while its predecessor stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if present && own {
        TaggedSettlement::Landed
    } else if create && present && !replaceable && !deletable {
        TaggedSettlement::Lost
    } else if (create && !present && !deletable) || (!create && present && predecessor) {
        TaggedSettlement::Resend
    } else {
        TaggedSettlement::Superseded
    },
))]
pub fn settle_tagged_mutation(
    create: bool, replaceable: bool, deletable: bool, present: bool, own: bool, predecessor: bool,
) -> TaggedSettlement {
    if present && own { return TaggedSettlement::Landed; }
    match (create, present) {
        (true, true) if !replaceable && !deletable => TaggedSettlement::Lost,
        (true, false) if !deletable => TaggedSettlement::Resend,
        (false, true) if predecessor => TaggedSettlement::Resend,
        _ => TaggedSettlement::Superseded,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Sent { Committed, Refused, Unknown }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Attempt { Committed, Refused, Settle }

/// The doubt that a send leaves, and what its caller may conclude. `prior` says that an earlier send has no answer.
/// A refusal speaks for its own send alone, so it decides the write only where no earlier send is in doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (prior || result is Unknown),
    out.1 is Committed <==> result is Committed,
    out.1 is Refused <==> result is Refused && !prior,
))]
pub(super) fn after_send(prior: bool, result: Sent) -> (bool, Attempt) {
    match result {
        Sent::Committed => (prior, Attempt::Committed),
        Sent::Refused if !prior => (false, Attempt::Refused),
        Sent::Refused => (true, Attempt::Settle),
        Sent::Unknown => (true, Attempt::Settle),
    }
}
