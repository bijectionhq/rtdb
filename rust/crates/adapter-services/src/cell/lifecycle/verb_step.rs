//! Access required for lifecycle orders and suspension reads.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_trust::access::AccessVerb;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Verb {
    Drop,
    Restore,
    Suspend,
    ReadSuspension,
    Resume,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match verb {
        Verb::Drop => AccessVerb::Drop,
        Verb::Restore => AccessVerb::Restore,
        Verb::Suspend => AccessVerb::Suspend,
        Verb::ReadSuspension => AccessVerb::ReadSuspension,
        Verb::Resume => AccessVerb::Resume,
    },
))]
pub(super) fn needed(verb: Verb) -> AccessVerb {
    match verb {
        Verb::Drop => AccessVerb::Drop,
        Verb::Restore => AccessVerb::Restore,
        Verb::Suspend => AccessVerb::Suspend,
        Verb::ReadSuspension => AccessVerb::ReadSuspension,
        Verb::Resume => AccessVerb::Resume,
    }
}
