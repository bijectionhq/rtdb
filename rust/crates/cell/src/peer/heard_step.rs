//! What a node may believe of a request that it brought to one Control process after another.
//!
//! A Control process that did not answer can have acted. The refusal of the next one speaks only for itself, so it is told with
//! the doubt that the first one left. The Verus area `control_heard` proves the steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What came back from one Control process.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reply {
    /// It did what was asked, or says what it knows.
    Answered,
    Refused,
    /// It refused, and says that no attempt under the key took effect.
    RefusedUnrecorded,
    /// Nothing, or nothing that can be read.
    Silent,
}

/// What the node makes of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Heard {
    /// The caller gets the answer as it is.
    Settled,
    /// The caller gets the refusal. `doubted` says that an earlier process can have done what this one refuses.
    Refused { doubted: bool },
    /// Another process is asked.
    AskNext,
}

/// Whether a process that was asked before stayed silent, so that the request may have been carried out.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Doubt(pub bool);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Doubt {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0 == (Doubt(self.0 || reply is Silent)),
            out.1 is AskNext <==> reply is Silent,
            out.1 is Refused <==> reply is Refused || (reply is RefusedUnrecorded && self.0),
            out.1 is Refused ==> out.1 == (Heard::Refused { doubted: self.0 }),
    ))]
    pub(super) fn hears(self, reply: Reply) -> (Self, Heard) {
        let heard = match reply {
            Reply::Answered => Heard::Settled,
            Reply::Refused => Heard::Refused { doubted: self.0 },
            // It speaks for every attempt that was recorded. One that is still under way is not.
            Reply::RefusedUnrecorded => if self.0 { Heard::Refused { doubted: true } } else { Heard::Settled },
            Reply::Silent => return (Self(true), Heard::AskNext),
        };
        (self, heard)
    }
}
