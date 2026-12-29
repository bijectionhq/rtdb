#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A record's place in its Logkeeper segment, as RTDB's foundation records carry it: physical. It is the number
/// Logkeeper's own `Lsn` carries, typed here for the crates below the log. A stream's map turns it into a [`rtdb_value::database::Version`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Lsn(pub u64);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default log position.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Lsn {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0))]
    fn default() -> Self { Self(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Lsn {
    /// The position after this one, none past the last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 < u64::MAX { Some(Lsn((self.0 + 1) as u64)) } else { None },
    ))]
    pub fn next(self) -> Option<Self> {
        if self.0 == u64::MAX { return None; }
        Some(Self(self.0 + 1))
    }

    /// The position before this one, none before the first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 > 0 { Some(Lsn((self.0 - 1) as u64)) } else { None },
    ))]
    pub fn previous(self) -> Option<Self> {
        if self.0 == 0 { return None; }
        Some(Self(self.0 - 1))
    }
}

/// The head version installed by a database writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WriterEpoch(pub u64);
