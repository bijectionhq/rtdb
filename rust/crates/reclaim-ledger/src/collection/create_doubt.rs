//! How often a register is created whose creates nobody answers. Verus area `create_doubt`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The creates that one edit sends before it answers that its outcome is unknown.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub(super) const CREATES: u32 = 3;

/// The creates of one edit that were not answered, and that the register did not show since. Each can still land, for as long as
/// the register is absent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub(super) struct CreateDoubt {
    open: u32,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Next {
    /// The edit is decided on what the read showed, and may send again.
    Decide,
    /// The edit ends here, and its outcome is unknown.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

impl CreateDoubt {
    pub(super) closed spec fn sends_open(self) -> nat { self.open as nat }

    /// How many creates can still land after a read that did or did not show a register.
    pub(super) open spec fn after(self, present: bool, unanswered: bool) -> nat {
        if present { 0 } else if unanswered { self.sends_open() + 1 } else { self.sends_open() }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CreateDoubt {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sends_open() == 0))]
    pub(super) fn none() -> Self {
        Self { open: 0 }
    }

    /// Takes a read of the register. `unanswered`: the send before it was a create without an answer.
    /// A create lands only where no register is, so a register that is there ends every one of them.
    /// Premise: nobody deletes a root register while a create of it can still land.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Decide <==> old(self).after(present, unanswered) < CREATES,
        out is Decide ==> final(self).sends_open() == old(self).after(present, unanswered),
        out is Unknown ==> final(self).sends_open() == CREATES,
    ))]
    pub(super) fn read(&mut self, present: bool, unanswered: bool) -> Next {
        if present {
            self.open = 0;
        } else if self.open >= CREATES || (unanswered && self.open == CREATES - 1) {
            self.open = CREATES;
            return Next::Unknown;
        } else if unanswered {
            self.open += 1;
        }
        Next::Decide
    }

    /// Whether a create of this edit can still land, so that no refusal may answer for the edit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.sends_open() > 0)))]
    pub(super) fn is_open(&self) -> bool {
        self.open > 0
    }

    /// A failed read cannot settle either the last unanswered write or a still possible earlier create.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (awaiting || self.sends_open() > 0)))]
    pub(super) fn unknown_on_read_error(&self, awaiting: bool) -> bool {
        self.is_open() || awaiting
    }
}
