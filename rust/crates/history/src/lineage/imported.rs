//! An imported birth has one predecessor. Its source database is that
//! predecessor, its point is unfiltered and its root is always present.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Imported {
    digest: [u8; 32],
    child: [u8; 16],
    lost: [u8; 16],
    version: u64,
    time: i64,
}

pub(super) enum Invalid {
    Cut,
    SelfFork,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Imported {
    pub closed spec fn identity(&self) -> (Seq<u8>, Seq<u8>, Seq<u8>, u64, i64) {
        (self.digest@, self.child@, self.lost@, self.version, self.time)
    }
}
}

/// Validate the independent wire fields before discarding the repeated source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) == (digest@ != [0u8; 32usize]@ && !filtered && source@ == lost@ &&
        version > 0 && child@ != lost@),
    (out == Err(Invalid::Cut)) ==
        (digest@ == [0u8; 32usize]@ || filtered || source@ != lost@ || version == 0),
    (out == Err(Invalid::SelfFork)) ==
        (digest@ != [0u8; 32usize]@ && !filtered && source@ == lost@ &&
         version > 0 && child@ == lost@),
    out matches Ok(cut) ==> cut.identity() == (digest@, child@, lost@, version, time),
))]
pub(super) fn checked(
    digest: [u8; 32], child: [u8; 16], lost: [u8; 16], source: [u8; 16], version: u64, time: i64, filtered: bool,
) -> Result<Imported, Invalid> {
    let empty = [0; 32];
    let missing = digest == empty;
    let same = source == lost;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(empty@ =~= [0u8; 32usize]@);
        if missing { assert(digest@ =~= empty@); }
        if same { assert(source@ =~= lost@); }
    }
    if missing || filtered || !same || version == 0 { return Err(Invalid::Cut); }
    if child == lost {
        #[cfg(verus_keep_ghost)]
        proof! { assert(child@ =~= lost@); }
        return Err(Invalid::SelfFork);
    }
    Ok(Imported { digest, child, lost, version, time })
}

impl Imported {
    /// The fields sufficient to reconstruct every public view of the birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.identity() == (out.0@, out.1@, out.2@, out.3, out.4),
    ))]
    pub(super) fn fields(self) -> ([u8; 32], [u8; 16], [u8; 16], u64, i64) {
        (self.digest, self.child, self.lost, self.version, self.time)
    }

    /// Only the first Home frame can carry this imported predecessor.
    /// The stored version is unsigned but its placement offset is signed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if position == 1 && home && ordinal == 0 && offset as int == self.identity().3 as int {
            Some(self)
        } else { None },
    ))]
    pub(super) fn placed(self, position: u64, home: bool, offset: i64, ordinal: u32) -> Option<Self> {
        if position != 1 || !home || ordinal != 0 { return None; }
        if crate::frame_header::alignment(0, self.version) != Some(offset) { return None; }
        Some(self)
    }

    /// Replay and restore must agree with the entire selected cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.identity() == (digest@, child@, lost@, version, time)),
    ))]
    pub fn agrees(&self, digest: [u8; 32], child: [u8; 16], lost: [u8; 16], version: u64, time: i64) -> bool {
        let matched = self.digest == digest && self.child == child && self.lost == lost
            && self.version == version && self.time == time;
        #[cfg(verus_keep_ghost)]
        proof! {
            if matched {
                assert(self.digest@ =~= digest@);
                assert(self.child@ =~= child@);
                assert(self.lost@ =~= lost@);
            }
        }
        matched
    }
}
