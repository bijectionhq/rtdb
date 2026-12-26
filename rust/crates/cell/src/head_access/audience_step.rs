//! Whose word a read of footprints, censuses and floors waits for.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who reads. A member carries what the audience of the database answered.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reader {
    Member(bool),
    CensusClient,
    Unreleased,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn admitted(reader: Reader) -> bool {
    match reader {
        Reader::Member(admitted) => admitted,
        Reader::CensusClient => true,
        Reader::Unreleased => true,
    }
}
}

/// The answer of the audience, where the reader depends on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    reader matches Reader::Member(admitted) ==> out == Some(admitted),
    !(reader is Member) ==> out is None,
))]
pub(crate) fn verdict(reader: Reader) -> Option<bool> {
    match reader {
        Reader::Member(admitted) => Some(admitted),
        Reader::CensusClient | Reader::Unreleased => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(reader),
))]
pub(crate) fn admits(reader: Reader) -> bool {
    match verdict(reader) {
        Some(admitted) => admitted,
        None => true,
    }
}
