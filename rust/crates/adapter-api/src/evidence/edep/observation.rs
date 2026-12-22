//! What a caller may conclude from the custody dependency beside an answer.
//!
//! A page whose reader finds no version waits for no erase, so a page that says nothing and a page whose server found
//! nothing must not read the same. The server names the position up to which it looked, and a client refuses a page
//! without a dependency.
//!
//! `verification/verus/erase_evidence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The custody dependency as an answer sends it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Sent {
    /// The answer has no dependency field.
    Nothing,
    /// The field is there and names no form.
    Unnamed,
    /// The newest custody version that the server observed.
    Version(u64),
    /// The server looked up to this position and observed no version.
    NoneThrough(u64),
}

/// Why an answer's dependency is refused.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Flaw {
    NotSent,
    Unnamed,
    /// The server looked only below the answer's cut.
    LookedShort,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The server says what it observed for every position that the answer at `cut` covers.
pub open spec fn covers(sent: Sent, cut: u64) -> bool {
    match sent {
        Sent::Nothing | Sent::Unnamed => false,
        Sent::Version(_) => true,
        Sent::NoneThrough(looked) => cut <= looked,
    }
}

}

/// The version that the answer at `cut` rests on. `None` is the server's word that it observed none up to the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok == covers(sent, cut),
        out matches Ok(Some(version)) ==> sent == Sent::Version(version),
        out matches Ok(None) ==> (sent matches Sent::NoneThrough(looked) && cut <= looked),
))]
pub fn observed(sent: Sent, cut: u64) -> Result<Option<u64>, Flaw> {
    match sent {
        Sent::Nothing => Err(Flaw::NotSent),
        Sent::Unnamed => Err(Flaw::Unnamed),
        Sent::Version(version) => Ok(Some(version)),
        Sent::NoneThrough(looked) => if cut <= looked { Ok(None) } else { Err(Flaw::LookedShort) },
    }
}
