//! Whether the samples that a head holds of one start are those that its retained edits left there.
//!
//! The blocks at or below the floor carry samples whose edits are gone, except the edits of the floor itself. So at most one
//! sample of a start may be unsealed there, and its end is owed to a later edit. The Verus area `owed_end` mounts this file.

#![allow(unexpected_cfgs)]

use super::slot_end::SlotEnd;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the edits of the floor say of one sample in a settled block.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Settled {
    /// It is a sample of the floor, and `written` where an edit of the floor put just this one.
    AtFloor { written: bool },
    /// It is older, and `displaced` where an edit of the floor reaches its start.
    Older { displaced: bool },
}

/// Why a settled sample is not what the edits left.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Unsettled {
    NotWritten,
    NotSealed,
}

/// The end that is owed for a start after one more settled sample of it, which ends at `end`. `owed` is the end of the
/// unsealed sample before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match sample {
        Settled::AtFloor { written } => {
            &&& out is Ok <==> written && !(end is Sealed)
            &&& out matches Ok(next) ==> next == Some(end)
        },
        Settled::Older { displaced } => {
            &&& out is Ok <==> end is Sealed || (!displaced && owed is None)
            &&& out matches Ok(next) ==> next == if end is Sealed { owed } else { Some(end) }
        },
    },
))]
pub fn settled(owed: Option<SlotEnd>, sample: Settled, end: SlotEnd) -> Result<Option<SlotEnd>, Unsettled> {
    match sample {
        Settled::AtFloor { written } => if written && !end.is_sealed() { Ok(Some(end)) } else { Err(Unsettled::NotWritten) },
        Settled::Older { displaced } => {
            if end.is_sealed() { return Ok(owed); }
            if displaced || owed.is_some() { Err(Unsettled::NotSealed) } else { Ok(Some(end)) }
        }
    }
}

/// The end that is owed for a start after an edit at `at` that reaches it. `None` where the sample there ends elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (owed matches Some(end) ==> end == SlotEnd::At(at)),
))]
pub fn ends_with(owed: Option<SlotEnd>, at: rtdb_storage_encoding::coord::Version) -> bool {
    match owed { Some(end) => end.is_at(at), None => true }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Version;

    #[test]
    fn one_unsealed_sample_of_a_start_stands_in_the_settled_blocks() {
        let (older, displaced) = (Settled::Older { displaced: false }, Settled::Older { displaced: true });
        let ends = [SlotEnd::Live, SlotEnd::At(Version(9))];
        for end in ends {
            assert_eq!(settled(None, older, end), Ok(Some(end)));
            assert_eq!(settled(None, displaced, end), Err(Unsettled::NotSealed));
            assert_eq!(settled(Some(SlotEnd::Live), older, end), Err(Unsettled::NotSealed));
            assert_eq!(settled(None, Settled::AtFloor { written: true }, end), Ok(Some(end)));
            assert_eq!(settled(None, Settled::AtFloor { written: false }, end), Err(Unsettled::NotWritten));
            assert_eq!(settled(Some(end), displaced, SlotEnd::Sealed), Ok(Some(end)));
        }
        assert_eq!(settled(None, Settled::AtFloor { written: true }, SlotEnd::Sealed), Err(Unsettled::NotWritten));
        assert!(ends_with(None, Version(9)) && ends_with(Some(ends[1]), Version(9)));
        assert!(!ends_with(Some(ends[1]), Version(8)) && !ends_with(Some(SlotEnd::Live), Version(9)));
    }
}
