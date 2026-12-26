//! What a birth recorded of its index rows. The Verus area is `section_fields`.

#![allow(unexpected_cfgs)]

use rtdb_value::proto_field::FieldError;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::sections::fields::one;
use crate::sections::fields::{read_one, write_one};

/// What a birth recorded of its index rows. `None` where it recorded nothing: a database that took every row with its entries,
/// or a filtered birth of a build that left the entries out.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IndexRows(pub(crate) Option<bool>);

/// An explicit entry wins. Silence is evidence of completeness only at an unfiltered birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recorded == Some(true) || (recorded == None && !filtered)),
))]
// lean-link: inherited_index = RTDB.Recovery.InheritedIndex.complete
pub(super) fn entries_complete(recorded: Option<bool>, filtered: bool) -> bool {
    match recorded {
        Some(whole) => whole,
        None => !filtered,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IndexRows {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0 is Some)))]
    pub(crate) fn is_known(self) -> bool { self.0.is_some() }

    /// What a fork that takes over every row and entry of a parent records. It is no filtered birth itself, so it has to say
    /// that its parent lacks entries.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == if parent_whole { None } else { Some(false) }))]
    pub(crate) fn inherited(parent_whole: bool) -> Self {
        if parent_whole { Self(None) } else { Self(Some(false)) }
    }

    /// The section's bytes, none where no birth recorded anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.0 is Some,
        out matches Some(bytes) ==> bytes@ == one(self.0->Some_0),
    ))]
    pub(crate) fn payload(&self) -> Option<Vec<u8>> {
        match self.0 { Some(whole) => Some(write_one(whole)), None => None }
    }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> (section.0 matches Some(whole) && one(whole) == bytes@),
        out is Err ==> forall|whole: bool| (#[trigger] one(whole)) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let whole = read_one(bytes)?;
        Ok(Self(Some(whole)))
    }
}
