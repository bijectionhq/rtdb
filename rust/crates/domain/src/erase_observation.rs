//! What a caller may conclude from the erase dependency beside an answer.
//!
//! It is the newest version of the sequencer that orders the erases of a database family, as the server observed it.
//!
//! A page whose reader finds no version waits for no erase, so a page that says nothing and a page whose server found
//! nothing must not read the same. The server names the position up to which it looked, and a client refuses a page
//! without a dependency. A page that names no cut would take a look at nothing for a whole one, so only the page of a
//! family's subjects, which spans databases, may name none.
//!
//! `verification/verus/erase_evidence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The erase dependency as an answer sends it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Sent {
    /// The answer has no dependency field.
    Nothing,
    /// The field is there and names no form.
    Unnamed,
    /// The newest sequencer version that the server observed.
    Version(u64),
    /// The server looked up to this position and observed no version.
    NoneThrough(u64),
}

/// Why an answer's dependency is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Flaw {
    NotSent,
    Unnamed,
    /// The server looked only below the answer's cut.
    LookedShort,
    /// The answer names no cut, and its kind has one.
    NoCut,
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

/// The position up to which the server had to look, where the answer names `cut`. An answer that `spans` databases has no
/// cut of its own: its server admitted each part at that part's cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok == (cut is Some || spans),
        out matches Ok(through) ==> through == (if cut is Some { cut->Some_0 } else { 0u64 }),
))]
pub fn looked_to(cut: Option<u64>, spans: bool) -> Result<u64, Flaw> {
    match cut {
        Some(cut) => Ok(cut),
        None => if spans { Ok(0) } else { Err(Flaw::NoCut) },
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

/// Every footprint must repeat the page's actual observation, including the exact end of a negative observation.
/// Two missing observations do not constitute an agreement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page == footprint && (page is Version || page is NoneThrough)),
))]
pub fn agrees(page: Sent, footprint: Sent) -> bool {
    match (page, footprint) {
        (Sent::Version(a), Sent::Version(b)) | (Sent::NoneThrough(a), Sent::NoneThrough(b)) => a == b,
        _ => false,
    }
}
