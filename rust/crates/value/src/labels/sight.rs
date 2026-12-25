//! Who sees a row of a governed table.
//!
//! A caller that reads by labels sees a row only by a label that the row carries and the caller holds. A row without a
//! label, or with an empty one, is seen by the callers alone that read everything.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Reader { Public, Everything, ByLabel }

/// How a reader sees one table.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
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

pub open spec fn shows(sight: Sight, named: bool, held: bool) -> bool {
    sight is Whole || (sight is ByLabel && named && held)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|named: bool, held: bool| #[trigger] shows(out, named, held) == sees(reader, governed, named, held),
))]
pub fn sight(reader: Reader, governed: bool) -> Sight {
    let out = match (reader, governed) {
        (_, false) | (Reader::Everything, true) => Sight::Whole,
        (Reader::Public, true) => Sight::Hidden,
        (Reader::ByLabel, true) => Sight::ByLabel,
    };
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shows(sight, named, held)))]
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
))]
pub fn narrowed(reader: Reader, named: bool, held: bool) -> Narrowing {
    if !named { return Narrowing::Unnamed; }
    match reader {
        Reader::Everything => Narrowing::Granted,
        Reader::ByLabel => if held { Narrowing::Granted } else { Narrowing::Outside },
        Reader::Public => Narrowing::Public,
    }
}
