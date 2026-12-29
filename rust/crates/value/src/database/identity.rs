#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The identity of a database on the history line. Identities are ordered as their bytes.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(transparent))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DatabaseId(pub [u8; 16]);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default database identity.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for DatabaseId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|i: int| 0 <= i < 16 ==> #[trigger] out.0@[i] == 0,
    ))]
    fn default() -> Self { Self([0; 16]) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Whether both name one database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    pub fn same(self, other: Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0 =~= other.0); } }
        same
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Admits the exact 16-byte database identity from a protocol message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(id) ==> id.0@ == bytes@,
    ))]
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        Some(Self(crate::record_field::fixed(bytes)?))
    }
}

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "Pos"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Version(pub u64);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default version.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Version {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0))]
    fn default() -> Self { Self(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Version {
    /// The version after this one, none past the last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 < u64::MAX { Some(Version((self.0 + 1) as u64)) } else { None },
    ))]
    pub fn next(self) -> Option<Self> {
        if self.0 == u64::MAX { return None; }
        Some(Self(self.0 + 1))
    }

    /// The version before this one, none before the first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 > 0 { Some(Version((self.0 - 1) as u64)) } else { None },
    ))]
    pub fn previous(self) -> Option<Self> {
        if self.0 == 0 { return None; }
        Some(Self(self.0 - 1))
    }

    /// The version after this one, and the last one for itself: a bound to compare with, never a version to give out.
    /// A version that has a transaction id is not the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 < u64::MAX { self.0 + 1 } else { u64::MAX as int },
    ))]
    pub fn next_or_last(self) -> Self {
        if self.0 == u64::MAX { self } else { Self(self.0 + 1) }
    }

    /// The version that ends what lies below this one, and 0 for itself. No commit has version 0.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == if self.0 > 0 { self.0 - 1 } else { 0 }))]
    pub fn previous_or_first(self) -> Self {
        Self(self.0.saturating_sub(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_name_the_zero_database_before_the_first_commit() {
        assert_eq!(DatabaseId::default().0, [0; 16]);
        assert_eq!(Version::default(), Version(0));
        assert_eq!(Version::default().next(), Some(Version(1)));
    }
}
