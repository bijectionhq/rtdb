//! Access required for lifecycle orders and suspension reads.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_trust::access::AccessVerb;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Drop,
    Restore,
    Suspend,
    Resume,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match verb {
        Verb::Drop => AccessVerb::Drop,
        Verb::Restore => AccessVerb::Restore,
        Verb::Suspend => AccessVerb::Suspend,
        Verb::Resume => AccessVerb::Resume,
    },
))]
pub(super) fn needed(verb: Verb) -> AccessVerb {
    match verb {
        Verb::Drop => AccessVerb::Drop,
        Verb::Restore => AccessVerb::Restore,
        Verb::Suspend => AccessVerb::Suspend,
        Verb::Resume => AccessVerb::Resume,
    }
}
