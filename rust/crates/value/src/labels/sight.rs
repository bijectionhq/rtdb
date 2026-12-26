//! Who sees a row of a governed table.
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
pub enum Sight { Whole, Hidden, ByLabel }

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
pub open spec fn sight_spec(reader: Reader, governed: bool) -> Sight {
    if governed {
        match reader {
            Reader::Public => Sight::Hidden,
            Reader::ByLabel => Sight::ByLabel,
            Reader::Everything => Sight::Whole,
        }
    } else {
        Sight::Whole
    }
}

// lean-link: label_projection = RTDB.Read.Visibility.allowsLabel
pub open spec fn admits_spec(sight: Sight, named: bool, held: bool) -> bool {
    match sight {
        Sight::Whole => true,
        Sight::Hidden => false,
        Sight::ByLabel => held && named,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == sight_spec(reader, governed),
    forall|named: bool, held: bool| #[trigger] admits_spec(out, named, held) == sees(reader, governed, named, held),
))]
pub fn sight(reader: Reader, governed: bool) -> Sight {
    let out = match (reader, governed) {
        (_, false) | (Reader::Everything, true) => Sight::Whole,
        (Reader::Public, true) => Sight::Hidden,
        (Reader::ByLabel, true) => Sight::ByLabel,
    };
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits_spec(sight, named, held)))]
pub fn admits(sight: Sight, named: bool, held: bool) -> bool {
    match sight {
        Sight::Whole => true,
        Sight::Hidden => false,
        Sight::ByLabel => named && held,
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
