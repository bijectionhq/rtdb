//! Which rows of a table with a tag column a filter admits.
//!
//! A caller that reads by labels sees a row only by a label that the row carries and the caller holds. A row without a
//! label, or with an empty one, is seen by the callers alone that read everything.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
// lean-link: label_projection
pub enum Reader { Public, Everything, ByLabel }

/// How a reader sees one table.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
// lean-link: label_projection
pub enum ScopeReach { Whole, Hidden, ByLabel }

/// What becomes of a request to read by some labels only.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Narrowing {
    Granted,
    /// It names no label, or an empty one.
    Unnamed,
    /// It names a label that the reader does not hold.
    Outside,
    /// The reader holds no label at all.
    Public,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `named` says that the row carries a label that is not empty, and `held` that the reader holds that label.
pub open spec fn sees(reader: Reader, governed: bool, named: bool, held: bool) -> bool {
    !governed || reader is Everything || (reader is ByLabel && named && held)
}

// lean-link: label_projection = RTDB.Read.Visibility.scopeFor
pub open spec fn reach_spec(reader: Reader, governed: bool) -> ScopeReach {
    if governed {
        match reader {
            Reader::Public => ScopeReach::Hidden,
            Reader::ByLabel => ScopeReach::ByLabel,
            Reader::Everything => ScopeReach::Whole,
        }
    } else {
        ScopeReach::Whole
    }
}

// lean-link: label_projection = RTDB.Read.Visibility.allowsLabel
pub open spec fn admits_spec(reach: ScopeReach, named: bool, held: bool) -> bool {
    match reach {
        ScopeReach::Whole => true,
        ScopeReach::Hidden => false,
        ScopeReach::ByLabel => held && named,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == reach_spec(reader, governed),
    forall|named: bool, held: bool| #[trigger] admits_spec(out, named, held) == sees(reader, governed, named, held),
))]
pub fn reach(reader: Reader, governed: bool) -> ScopeReach {
    let out = match (reader, governed) {
        (_, false) | (Reader::Everything, true) => ScopeReach::Whole,
        (Reader::Public, true) => ScopeReach::Hidden,
        (Reader::ByLabel, true) => ScopeReach::ByLabel,
    };
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits_spec(reach, named, held)))]
pub fn admits(reach: ScopeReach, named: bool, held: bool) -> bool {
    match reach {
        ScopeReach::Whole => true,
        ScopeReach::Hidden => false,
        ScopeReach::ByLabel => named && held,
    }
}

/// Whether a reader may read by the labels of a request and nothing else. `named` says that the request names labels and
/// no empty one, and `held` that the reader holds each. Nobody gains a row by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Granted <==> named && sees(reader, true, true, held),
    out is Unnamed <==> !named,
    out is Outside <==> named && reader is ByLabel && !held,
    out is Public <==> named && reader is Public,
))]
pub fn narrowed(reader: Reader, named: bool, held: bool) -> Narrowing {
    if !named { return Narrowing::Unnamed; }
    match reader {
        Reader::Everything => Narrowing::Granted,
        Reader::ByLabel => if held { Narrowing::Granted } else { Narrowing::Outside },
        Reader::Public => Narrowing::Public,
    }
}
